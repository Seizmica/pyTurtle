"""Minimal Spark job runner: read -> SQL -> write.

A job script declares its own SQL and calls :func:`main`. Everything
environment-specific comes from the ``.env`` file, so the same script runs
unchanged against dev, uat, preprod, and prod.

Optionally writes a ``manifest.json`` into each partition directory the run
produced, listing every shard with its URI, size, and row count, plus the
watermark range the run covers.

All filesystem access goes through the JVM Hadoop API, which handles ``s3a://``
and plain local paths alike — so there is one code path, not two.
"""

import argparse
import json
import logging
import math
import os
import re
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import contextmanager
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any, Iterator

from util import config
from util.config import ConfigError, Settings

if TYPE_CHECKING:  # pragma: no cover - typing only
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("etl")

MANIFEST_NAME = "manifest.json"
_LOOKBACK_PARTITIONS = 32
# Leading URI scheme: "file:/", "file:///", "s3a://", or a Windows "C:/".
_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:/+")


#: Output formats a job may declare. ``delta`` exists for incremental
#: ``mode="merge"`` loads; ``parquet`` and ``csv`` are the plain formats.
OUTPUT_FORMATS = ("parquet", "csv", "delta")


class Output:
    """One destination for the result.

    A job may declare several. The common case is a parquet copy for
    downstream jobs plus a csv copy for a hand-off, each with its own path,
    options, and partitioning.

    Written out rather than declared with ``@dataclass``: this branch targets
    Python 3.6, where ``dataclasses`` is not in the standard library. The
    mutable defaults are built per instance, which is what default_factory did.
    """

    def __init__(
        self,
        path: "str",
        format: "str" = "parquet",
        # append | overwrite | merge (merge is delta-only, upsert on merge_keys)
        mode: "str" = "overwrite",
        partition_by: "list" = None,
        merge_keys: "list" = None,
        # Writer options: `compression` for parquet, `header`/`sep` for csv.
        options: "dict" = None,
        # Write a manifest.json into each partition directory this run produced.
        manifest: "bool" = False,
        # Coalesce the result to this many partitions before writing, so each
        # partition directory gets at most this many files instead of one per
        # shuffle partition. None leaves the result's partitioning as it is.
        coalesce: "int | None" = None,
        # Size files to about this many MB instead: the coalesce count and a
        # per-file row cap are worked out each run from bytes per row on disk.
        # Mutually exclusive with coalesce.
        target_file_mb: "float | None" = None,
    ) -> "None":
        self.path = path
        self.format = format
        self.mode = mode
        self.partition_by = list(partition_by) if partition_by else []
        self.merge_keys = list(merge_keys) if merge_keys else []
        self.options = dict(options) if options else {}
        self.manifest = manifest
        self.coalesce = coalesce
        self.target_file_mb = target_file_mb

    def __repr__(self) -> "str":
        return (
            "Output(path={!r}, format={!r}, mode={!r}, coalesce={!r}, target_file_mb={!r})"
        ).format(self.path, self.format, self.mode, self.coalesce, self.target_file_mb)

    def validate(self, job_name: "str") -> "None":
        if self.format not in OUTPUT_FORMATS:
            raise ConfigError(
                f"{job_name}: output format must be one of {', '.join(OUTPUT_FORMATS)}, "
                f"got {self.format!r}"
            )
        if self.mode not in ("append", "overwrite", "merge"):
            raise ConfigError(f"{job_name}: mode must be append, overwrite, or merge")
        if self.mode == "merge":
            if self.format != "delta":
                raise ConfigError(f"{job_name}: mode 'merge' requires format 'delta'")
            if not self.merge_keys:
                raise ConfigError(f"{job_name}: mode 'merge' requires merge_keys")
        if not self.path:
            raise ConfigError(f"{job_name}: every output needs a path")
        if self.coalesce is not None:
            # bool is an int subclass; coalesce=True would silently mean 1.
            if isinstance(self.coalesce, bool) or not isinstance(self.coalesce, int):
                raise ConfigError(
                    f"{job_name}: coalesce must be a whole number, got {self.coalesce!r}"
                )
            if self.coalesce < 1:
                raise ConfigError(f"{job_name}: coalesce must be at least 1, got {self.coalesce}")
            if self.mode == "merge":
                # A merge's files are sized by Delta's own rewrite, not by the
                # source's partitioning, so the setting would do nothing.
                raise ConfigError(f"{job_name}: coalesce does not apply to mode 'merge'")
        if self.target_file_mb is not None:
            target = self.target_file_mb
            if isinstance(target, bool) or not isinstance(target, (int, float)):
                raise ConfigError(f"{job_name}: target_file_mb must be a number, got {target!r}")
            if target <= 0:
                raise ConfigError(f"{job_name}: target_file_mb must be positive, got {target}")
            if self.coalesce is not None:
                raise ConfigError(
                    f"{job_name}: set coalesce or target_file_mb, not both - "
                    "target_file_mb works out the coalesce count itself"
                )
            if self.mode == "merge":
                raise ConfigError(f"{job_name}: target_file_mb does not apply to mode 'merge'")
            if "maxRecordsPerFile" in self.options:
                raise ConfigError(
                    f"{job_name}: target_file_mb sets maxRecordsPerFile itself; "
                    "remove it from options"
                )


class Job:
    """One data feed. Declared at the top of its own script."""

    def __init__(
        self,
        name: "str",
        sql: "str",
        # View name -> source. A bare string is a path. A dict is either a file
        # source ({"path", "format", "options"}) or a Hive table ({"table"}).
        inputs: "dict" = None,
        # One or more destinations. Several formats of the same result are
        # written from one cached DataFrame, so the SQL runs once.
        outputs: "list" = None,
        input_format: "str" = "parquet",
    ) -> "None":
        self.name = name
        self.sql = sql
        self.inputs = dict(inputs) if inputs else {}
        self.outputs = list(outputs) if outputs else []
        self.input_format = input_format

    def __repr__(self) -> "str":
        return "Job(name={!r}, inputs={}, outputs={})".format(
            self.name, sorted(self.inputs), len(self.outputs)
        )

    def validate(self) -> "None":
        """Fail before Spark starts, not halfway through a write."""
        if not self.inputs:
            raise ConfigError(f"{self.name}: at least one input is required")
        if not self.outputs:
            raise ConfigError(f"{self.name}: at least one output is required")

        for output in self.outputs:
            output.validate(self.name)

        paths = [o.path for o in self.outputs]
        duplicates = {p for p in paths if paths.count(p) > 1}
        if duplicates:
            raise ConfigError(
                f"{self.name}: outputs must have distinct paths, {sorted(duplicates)} repeated"
            )

        for view, source in self.inputs.items():
            spec = _spec(source)
            has_path, has_table = "path" in spec, "table" in spec
            if has_path == has_table:
                raise ConfigError(
                    f"{self.name}: input '{view}' needs exactly one of 'path' or 'table', "
                    f"got {sorted(spec) or 'nothing'}"
                )
            if has_table and ("format" in spec or "options" in spec):
                raise ConfigError(
                    f"{self.name}: input '{view}' is a table, so 'format' and 'options' "
                    "do not apply - the metastore describes it"
                )
            if "latest" in spec:
                _validate_latest(f"{self.name}: input '{view}'", spec)

    def reads_hive(self) -> "bool":
        """Whether any input is a metastore table, so the session needs Hive."""
        return any("table" in _spec(source) for source in self.inputs.values())

    def uses_delta(self) -> "bool":
        return any(o.format == "delta" for o in self.outputs) or any(
            _spec(s).get("format") == "delta" for s in self.inputs.values()
        )


# --------------------------------------------------------------------------
# Spark
# --------------------------------------------------------------------------


def build_spark(job: "Job", settings: "Settings") -> "SparkSession":
    """Build a session from ``.env``: SPARK_MASTER and any SPARK_CONF.* keys."""
    import pyspark
    from pyspark.sql import SparkSession

    app_name = f"{job.name}-{settings.environment}"
    master = settings.get("SPARK_MASTER")

    # Logged before the attempt, because a session that fails to build takes its
    # versions down with it — and a client that does not match the cluster is
    # exactly the kind of failure that surfaces here. The client version is the
    # library's own; spark.version below is what the cluster actually runs.
    log.info(
        "building session app=%s pyspark=%s python=%s master=%s hive=%s delta=%s",
        app_name,
        pyspark.__version__,
        sys.version.split()[0],
        master or "from spark-submit",
        job.reads_hive(),
        job.uses_delta(),
    )

    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)

    conf = settings.prefixed("SPARK_CONF.")
    if "spark.driver.extraJavaOptions" in conf:
        # Accepted into the conf and then ignored: the driver JVM is already
        # running by the time this executes — the ApplicationMaster's under
        # --deploy-mode cluster — so its flags were fixed at launch. Warn
        # rather than drop it silently, because the symptom otherwise shows up
        # far from the cause, as a -D that simply never took effect.
        log.warning(
            "SPARK_CONF.spark.driver.extraJavaOptions has no effect on an already-started "
            "driver JVM; pass it at submission instead (--driver-java-options, "
            "via SPARK_SUBMIT_ARGS for submit.sh)"
        )

    if job.uses_delta():
        conf.setdefault("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        conf.setdefault(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    for key, value in conf.items():
        builder = builder.config(key, value)

    if job.reads_hive():
        # The metastore itself is configured by the cluster's hive-site.xml, or
        # by SPARK_CONF.hive.metastore.uris in the .env file.
        builder = builder.enableHiveSupport()

    spark = builder.getOrCreate()
    context = spark.sparkContext
    log.info(
        "session ready spark=%s master=%s user=%s app=%s",
        spark.version,
        context.master,
        context.sparkUser(),
        context.applicationId,
    )
    return spark


def _spec(source: "Any") -> "dict[str, Any]":
    """Normalize an input entry: a bare string is a path."""
    return source if isinstance(source, dict) else {"path": source}


def _fmt(source: "Any", job: "Job") -> "str":
    """Read format for a *file* source. Meaningless for a table."""
    spec = _spec(source)
    if "table" in spec:
        return "hive"
    return spec.get("format", job.input_format)


def load_source(
    spark: "SparkSession", job: "Job", settings: "Settings", source: "Any", **params: "object"
) -> "tuple[DataFrame, str]":
    """Load one input. Returns the DataFrame and a loggable description.

    Two kinds of source:

    * ``{"table": "db.name"}`` — read through the metastore with
      ``spark.table``. Partition pruning still happens: the job's SQL filters
      are pushed down through the temp view into the table scan.
    * ``{"path": ...}`` or a bare string — read files with the DataFrameReader.
      Any scheme Hadoop understands works, ``hdfs://`` included.
    """
    spec = _spec(source)

    if "table" in spec:
        table = settings.resolve(spec["table"], **params)
        log.info("reading table %s", table)
        return spark.table(table), f"table {table}"

    path = settings.resolve(spec["path"], **params)
    if "latest" in spec:
        path = latest_folder(spark, path, spec["latest"], params.get("run_date"))
    reader = spark.read.format(_fmt(source, job))
    for key, value in (spec.get("options") or {}).items():
        # Option values carry the same ${TOKEN}s a path does — `basePath` is a
        # path in its own right — so they get the same resolution. Non-string
        # values are left alone, since only a string can hold a token.
        if isinstance(value, str):
            value = settings.resolve(value, **params)
        reader = reader.option(key, value)
    # Logged before the load, so a failing read (UNABLE_TO_INFER_SCHEMA,
    # PATH_NOT_FOUND) still shows which path it was given.
    log.info("reading %s from %s", _fmt(source, job), path)
    return reader.load(path), path


# --------------------------------------------------------------------------
# Latest dated folder
# --------------------------------------------------------------------------

# Written last by Spark/Hadoop writers; a folder without it is still being written.
SUCCESS_MARKER = "_SUCCESS"


def _validate_latest(where: "str", spec: "dict[str, Any]") -> "None":
    if "path" not in spec:
        raise ConfigError(f"{where}: 'latest' needs a 'path' to list folders under")
    pattern = spec["latest"]
    try:
        groups = re.compile(pattern).groups
    except (TypeError, re.error):
        groups = None
    if groups != 1:
        raise ConfigError(
            f"{where}: 'latest' must be a regex with exactly one group capturing the "
            f"yyyyMMdd date, e.g. r'^snapshot_(\\d{{8}})$', got {pattern!r}"
        )


def pick_latest(names: "list[str]", pattern: "Any", run_date: "str | None" = None) -> "str | None":
    """The newest name matching ``pattern`` whose date is on or before ``run_date``.

    ``pattern`` is a regex (string or compiled) whose one group captures a
    yyyyMMdd date. Names that do not match, or whose digits are not a real
    date, are ignored. yyyyMMdd strings sort in date order, so comparing them as
    text is enough. Capping at the run date keeps reruns reproducible: rerunning
    an old date reads the folder it read the first time.
    """
    shape = re.compile(pattern)
    cap = run_date.replace("-", "") if run_date else None
    eligible = []
    for name in names:
        found = shape.match(name)
        if not found:
            continue
        stamp = found.group(1)
        try:
            datetime.strptime(stamp, "%Y%m%d")
        except ValueError:
            continue
        if len(stamp) == 8 and (cap is None or stamp <= cap):
            eligible.append((stamp, name))
    return max(eligible)[1] if eligible else None


def _complete_folders(spark: "SparkSession", directory: "str") -> "list[str]":
    """Names of the folders under ``directory`` that hold a ``_SUCCESS`` marker.

    Without the marker check, a folder still being written would be the newest
    name and the job would read it half-done. Names starting with ``_`` or ``.``
    are temporary or hidden writes and are skipped too.
    """
    jvm, fs, jpath = _fs(spark, directory)
    if not fs.exists(jpath):
        return []
    names = []
    for child in _child_paths(jvm, fs, jpath):
        name = str(child.getName())
        if _is_hidden(name):
            continue
        # Only a folder can hold name/_SUCCESS, so this is the folder test too.
        if fs.exists(jvm.org.apache.hadoop.fs.Path(child, SUCCESS_MARKER)):
            names.append(name)
        elif fs.isDirectory(child):
            log.info("skipping %s/%s - no %s yet", directory.rstrip("/"), name, SUCCESS_MARKER)
    return names


def latest_folder(
    spark: "SparkSession", directory: "str", pattern: "Any", run_date: "str | None"
) -> "str":
    """The full path of the newest complete dated folder under ``directory``."""
    names = _complete_folders(spark, directory)
    name = pick_latest(names, pattern, run_date)
    if name is None:
        bound = f" on or before {run_date}" if run_date else ""
        raise FileNotFoundError(
            f"no complete folder (with {SUCCESS_MARKER}) matching "
            f"{getattr(pattern, 'pattern', pattern)!r}{bound} under {directory} "
            f"({len(names)} complete folder(s) there)"
        )
    path = f"{directory.rstrip('/')}/{name}/"
    log.info("latest folder under %s -> %s", directory, name)
    return path


def read_inputs(
    spark: "SparkSession", job: "Job", settings: "Settings", **params: "object"
) -> "dict[str, int]":
    """Register every input as a temp view named by its key. Returns row counts."""
    counts: dict[str, int] = {}
    for view, source in job.inputs.items():
        df, described = load_source(spark, job, settings, source, **params)
        df.createOrReplaceTempView(view)
        counts[view] = df.count()
        log.info("read %-16s %-9s rows=%-9s %s", view, _fmt(source, job), counts[view], described)
    return counts


# --------------------------------------------------------------------------
# Write
# --------------------------------------------------------------------------


def write(
    df: "DataFrame", output: "Output", output_path: "str", sizing: "Sizing | None" = None
) -> "None":
    """Write one output per its format and mode. ``merge`` upserts into Delta.

    ``sizing``, from :func:`plan_sizing`, replaces ``output.coalesce`` with a
    count worked out from ``target_file_mb`` and caps the rows in each file.
    """
    if output.mode == "merge":
        _merge(df, output, output_path)
        return

    partitions = sizing.partitions if sizing else output.coalesce
    if partitions:
        # Narrow, no shuffle: tasks are merged, not rows redistributed. Safe for
        # the upstream SQL because run() caches the result first, so only the
        # write stage runs on the reduced parallelism.
        df = df.coalesce(partitions)
    writer = df.write.format(output.format).mode(output.mode)
    if output.partition_by:
        writer = writer.partitionBy(*output.partition_by)
    for key, value in output.options.items():
        writer = writer.option(key, value)
    if sizing and sizing.max_records:
        # coalesce merges partitions without balancing them, so one can still
        # hold more than a file's worth; this splits it rather than overfill.
        writer = writer.option("maxRecordsPerFile", str(sizing.max_records))
    writer.save(output_path)


def _merge(df: "DataFrame", output: "Output", output_path: "str") -> "None":
    """Upsert on ``merge_keys``; create the table on first run."""
    from delta.tables import DeltaTable

    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, output_path):
        writer = df.write.format("delta").mode("overwrite")
        if output.partition_by:
            writer = writer.partitionBy(*output.partition_by)
        writer.save(output_path)
        return

    condition = " AND ".join(f"t.{k} = s.{k}" for k in output.merge_keys)
    (
        DeltaTable.forPath(spark, output_path)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


# --------------------------------------------------------------------------
# Hadoop filesystem helpers (work for s3a://, hdfs://, and local paths alike)
# --------------------------------------------------------------------------


def _fs(spark: "SparkSession", path: "str"):  # noqa: ANN202 - JVM handles
    jvm = spark._jvm
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    return jvm, jpath.getFileSystem(spark._jsc.hadoopConfiguration()), jpath


def _is_hidden(name: "str") -> "bool":
    """Spark side-cars: ``_SUCCESS``, ``_delta_log/``, ``.crc``."""
    return any(part.startswith((".", "_")) for part in name.split("/") if part)


def _list_files(spark: "SparkSession", directory: "str") -> "list[tuple[str, str, int]]":
    """``(relative, uri, size_bytes)`` for each data file, sorted."""
    _, fs, jpath = _fs(spark, directory)
    if not fs.exists(jpath):
        return []
    root = str(fs.makeQualified(jpath)).rstrip("/")
    out = []
    files = fs.listFiles(jpath, True)
    while files.hasNext():
        status = files.next()
        uri = str(status.getPath())
        relative = uri[len(root) :].lstrip("/") if uri.startswith(root) else uri
        if _is_hidden(relative) or relative == MANIFEST_NAME:
            continue
        out.append((relative, uri, int(status.getLen())))
    return sorted(out)


def _read_text(spark: "SparkSession", path: "str") -> "str | None":
    jvm, fs, jpath = _fs(spark, path)
    if not fs.exists(jpath):
        return None
    stream = fs.open(jpath)
    try:
        return str(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
    finally:
        stream.close()


def _delete(spark: "SparkSession", path: "str") -> "None":
    """Remove ``path`` recursively, if it exists."""
    _, fs, jpath = _fs(spark, path)
    if fs.exists(jpath) and not fs.delete(jpath, True):
        raise OSError(f"could not delete {path}")


def _write_text(spark: "SparkSession", path: "str", text: "str") -> "None":
    _, fs, jpath = _fs(spark, path)
    stream = fs.create(jpath, True)  # overwrite
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def _child_paths(jvm: "Any", fs: "Any", jpath: "Any") -> "list[Any]":
    """The entries directly under ``jpath``, as public ``Path`` objects.

    Never call methods on what ``listStatus`` returns: on HDFS (Hadoop 3) those
    are non-public FileStatus subclasses such as HdfsNamedFileStatus, and py4j
    cannot call even their inherited public methods - it fails with "Method
    getPath([]) does not exist". ``FileUtil.stat2Paths`` does the unwrapping on
    the Java side and hands back plain Paths.
    """
    return list(jvm.org.apache.hadoop.fs.FileUtil.stat2Paths(fs.listStatus(jpath)))


def _subdirs(spark: "SparkSession", directory: "str") -> "list[str]":
    jvm, fs, jpath = _fs(spark, directory)
    if not fs.exists(jpath):
        return []
    return sorted(
        f"{directory.rstrip('/')}/{child.getName()}"
        for child in _child_paths(jvm, fs, jpath)
        if not _is_hidden(str(child.getName())) and fs.isDirectory(child)
    )


# --------------------------------------------------------------------------
# Manifest
# --------------------------------------------------------------------------


def previous_checkpoint(
    spark: "SparkSession", output: "Output", output_path: "str", settings: "Settings"
) -> "int | None":
    """Highest ``checkpoint_to`` in an existing partition's manifest.

    Call this BEFORE the write: an overwrite replaces the very partitions the
    previous watermark would be read from. Best-effort — unreadable history
    means "no previous run", never a failed job.
    """
    override = settings.get("CHECKPOINT_FROM")
    if override:
        return int(override)

    best: int | None = None
    try:
        dirs = _subdirs(spark, output_path) if output.partition_by else [output_path]
        for directory in sorted(dirs, reverse=True)[:_LOOKBACK_PARTITIONS]:
            raw = _read_text(spark, f"{directory.rstrip('/')}/{MANIFEST_NAME}")
            if not raw:
                continue
            value = json.loads(raw).get("checkpoint_to")
            if isinstance(value, int) and (best is None or value > best):
                best = value
    except Exception as exc:  # noqa: BLE001 - history is optional, the run is not
        log.warning("could not read previous checkpoint: %s", exc)
    return best


def write_manifests(
    spark: "SparkSession",
    df: "DataFrame",
    output: "Output",
    output_path: "str",
    checkpoint_from: "int | None",
    checkpoint_to: "int",
    settings: "Settings",
    run_date: "str | None",
) -> "list[str]":
    """Write ``manifest.json`` into each partition directory this run produced."""
    app_version = settings.get("APP_VERSION", "0.0.0")

    if output.partition_by:
        rows = df.select(*output.partition_by).distinct().collect()
        targets = [
            (
                f"{output_path.rstrip('/')}/"
                + "/".join(f"{c}={row[c]}" for c in output.partition_by),
                str(row[output.partition_by[0]]),
            )
            for row in rows
        ]
    else:
        targets = [(output_path.rstrip("/"), run_date)]

    written = []
    for directory, partition_value in targets:
        files = _list_files(spark, directory)
        if not files:
            log.warning("no files under %s - skipping its manifest", directory)
            continue

        counts = _row_counts(spark, output, output_path, [uri for _, uri, _ in files])
        shards = [
            {
                "index": index,
                "uri": uri,
                "size_bytes": size,
                "row_count": counts.get(_key(uri), 0),
            }
            for index, (_, uri, size) in enumerate(files)
        ]
        document = {
            "run_date": partition_value if output.partition_by else run_date,
            "checkpoint_from": checkpoint_from,
            "checkpoint_to": checkpoint_to,
            "row_count": sum(s["row_count"] for s in shards),
            "app_version": app_version,
            "shards": shards,
        }
        target = f"{directory.rstrip('/')}/{MANIFEST_NAME}"
        _write_text(spark, target, json.dumps(document, indent=2) + "\n")
        written.append(target)
        log.info("manifest %s (%d shards, %d rows)", target, len(shards), document["row_count"])
    return written


def _row_counts(
    spark: "SparkSession", output: "Output", output_path: "str", uris: "list[str]"
) -> "dict[str, int]":
    """Exact rows per file, from one re-read of what was just written.

    Non-Delta formats are read as an explicit file list rather than as a
    directory, so a manifest.json left by an earlier run is never parsed as
    data.

    The write options are replayed on the reader. That matters for csv: reading
    a ``header=true`` file without the option counts the header line as a data
    row, inflating every shard by one. Parquet ignores the options it does not
    recognise (``compression`` is write-only), so this is safe for both.
    """
    from pyspark.sql.functions import input_file_name

    reader = spark.read.format(output.format)
    for key, value in output.options.items():
        reader = reader.option(key, value)

    df = reader.load(output_path) if output.format == "delta" else reader.load(uris)
    rows = df.groupBy(input_file_name().alias("_f")).count().collect()
    return {_key(row["_f"]): int(row["count"]) for row in rows}


def _key(uri: "str") -> "str":
    """Scheme-insensitive key so a listing URI matches ``input_file_name()``.

    Hadoop's ``makeQualified`` reports ``file:/tmp/part-0.parquet`` where
    ``input_file_name()`` reports ``file:///tmp/part-0.parquet``; both reduce to
    the same key, as does ``s3a://bucket/k/part-0.parquet``.
    """
    return _SCHEME.sub("", uri.replace("\\", "/")).strip("/").lower()


# --------------------------------------------------------------------------
# File sizing
# --------------------------------------------------------------------------

# Aim below the target: bytes per row is an estimate, and files vary.
SIZING_FILL = 0.9
# Rows written to measure bytes per row when no earlier output exists.
SIZING_SAMPLE_ROWS = 10000
# Where that sample goes: under the output, hidden from readers by the "_".
SIZING_DIR = "_sizing"


class Sizing:
    """How one output's files are sized for this run."""

    def __init__(
        self,
        partitions: "int",
        max_records: "int | None",
        bytes_per_row: "float",
        source: "str",
    ) -> "None":
        self.partitions = partitions
        self.max_records = max_records
        self.bytes_per_row = bytes_per_row
        self.source = source

    def __repr__(self) -> "str":
        return "Sizing(partitions={}, max_records={}, bytes_per_row={:.1f}, source={!r})".format(
            self.partitions, self.max_records, self.bytes_per_row, self.source
        )

    def as_dict(self) -> "dict[str, Any]":
        return {
            "coalesce": self.partitions,
            "max_records_per_file": self.max_records,
            "bytes_per_row": round(self.bytes_per_row, 1),
            "estimated_from": self.source,
        }


def size_files(rows: "int", bytes_per_row: "float", target_file_mb: "float") -> "tuple[int, int]":
    """``(coalesce count, rows per file)`` that keep files under the target.

    Both aim at SIZING_FILL of the target, so an estimate a little low still
    lands under it.
    """
    target = target_file_mb * 2**20 * SIZING_FILL
    partitions = max(1, int(math.ceil(rows * bytes_per_row / target)))
    max_records = max(1, int(target // bytes_per_row))
    return partitions, max_records


def plan_sizing(
    spark: "SparkSession",
    df: "DataFrame",
    output: "Output",
    output_path: "str",
    rows: "int",
    allow_sample: "bool" = True,
) -> "Sizing | None":
    """Work out how to write ``output`` so its files come out near ``target_file_mb``.

    Bytes per row on disk comes from, in order: the newest earlier partition's
    manifest.json; that partition's parquet files (rows from the footers, so no
    scan); or, failing both, a sample of SIZING_SAMPLE_ROWS rows written under
    the output and deleted again. ``allow_sample=False`` (a dry run) skips the
    last, since it writes.

    Call BEFORE the write, like previous_checkpoint: an overwrite deletes the
    history the estimate is read from. Best effort — anything that goes wrong
    is logged and the output is written unsized, never failed.
    """
    if not output.target_file_mb:
        return None
    if rows == 0:
        return Sizing(1, None, 0.0, "empty result")

    try:
        estimate = _bytes_per_row_from_history(spark, output, output_path)
        if estimate is None and allow_sample:
            estimate = _bytes_per_row_from_sample(spark, df, output, output_path)
    except Exception as exc:  # noqa: BLE001 - sizing is an optimization, the write is not
        log.warning("could not size %s - writing it unsized: %s", output_path, exc)
        return None
    if estimate is None:
        return None

    bytes_per_row, source = estimate
    partitions, max_records = size_files(rows, bytes_per_row, output.target_file_mb)
    log.info(
        "sizing %s: rows=%d bytes/row=%.1f (from %s) target=%sMB -> coalesce=%d "
        "maxRecordsPerFile=%d",
        output_path,
        rows,
        bytes_per_row,
        source,
        output.target_file_mb,
        partitions,
        max_records,
    )
    return Sizing(partitions, max_records, bytes_per_row, source)


def _bytes_per_row_from_history(
    spark: "SparkSession", output: "Output", output_path: "str"
) -> "tuple[float, str] | None":
    """Bytes per row in the newest earlier partition that can tell us."""
    dirs = _subdirs(spark, output_path) if output.partition_by else [output_path]
    for directory in sorted(dirs, reverse=True)[:_LOOKBACK_PARTITIONS]:
        raw = _read_text(spark, f"{directory.rstrip('/')}/{MANIFEST_NAME}")
        if raw:
            shards = json.loads(raw).get("shards") or []
            size = sum(int(shard.get("size_bytes") or 0) for shard in shards)
            count = sum(int(shard.get("row_count") or 0) for shard in shards)
            if size and count:
                return size / count, f"manifest in {directory}"

        if output.format == "csv":
            continue  # counting csv rows means reading every byte of it
        files = _list_files(spark, directory)
        if not files:
            continue
        # Delta's data files are parquet too; its log is hidden from the listing.
        count = spark.read.parquet(*[uri for _, uri, _ in files]).count()
        if count:
            return sum(size for _, _, size in files) / count, f"files in {directory}"
    return None


def _bytes_per_row_from_sample(
    spark: "SparkSession", df: "DataFrame", output: "Output", output_path: "str"
) -> "tuple[float, str] | None":
    """Write a sample the way the output will be written, and measure it.

    One file, so per-file overhead is counted once over a small sample — which
    overstates bytes per row slightly, the safe direction.
    """
    target = "{}/{}".format(output_path.rstrip("/"), SIZING_DIR)
    sample = df.limit(SIZING_SAMPLE_ROWS)
    if output.partition_by:
        # Partition values live in directory names, not in the files.
        sample = sample.drop(*output.partition_by)
    count = sample.count()
    if not count:
        return None

    fmt = "parquet" if output.format == "delta" else output.format
    writer = sample.coalesce(1).write.format(fmt).mode("overwrite")
    for key, value in output.options.items():
        writer = writer.option(key, value)
    try:
        writer.save(target)
        total = sum(size for _, _, size in _list_files(spark, target))
    finally:
        _delete(spark, target)
    if not total:
        return None
    return total / count, f"a sample of {count} rows"


def _layout(output: "Output", sizing: "Sizing | None") -> "str":
    """The file-layout part of a 'wrote ...' log line."""
    if sizing:
        return ", target_file_mb={} -> coalesce={}".format(output.target_file_mb, sizing.partitions)
    if output.target_file_mb:
        return ", target_file_mb={} (unsized)".format(output.target_file_mb)
    if output.coalesce:
        return f", coalesce={output.coalesce}"
    return ""


# --------------------------------------------------------------------------
# Failure reporting
# --------------------------------------------------------------------------

# Exit codes by stage. Under ``--deploy-mode cluster`` the traceback goes to a
# container log that may be unreachable, while the exit code always comes back
# to the submitter as "User application exited with N" — so the stage that
# failed is encoded there. 10-16 are deliberately skipped: those are the YARN
# ApplicationMaster's own codes, and reusing them would be ambiguous.
EXIT_CONFIG = 2
EXIT_SESSION = 20
EXIT_READ = 21
EXIT_TRANSFORM = 22
EXIT_WRITE = 23
EXIT_UNKNOWN = 30


class StageFailure(RuntimeError):
    """A failure tagged with the stage it happened in and that stage's code."""

    def __init__(self, stage: "str", code: "int", cause: "BaseException") -> "None":
        super().__init__(f"{stage} failed: {type(cause).__name__}: {cause}")
        self.stage = stage
        self.code = code
        self.cause = cause


@contextmanager
def _stage(name: "str", code: "int") -> "Iterator[None]":
    """Tag whatever fails inside with the stage it failed in."""
    try:
        yield
    except (ConfigError, StageFailure):
        raise  # already carries its own message and exit code
    except Exception as exc:
        raise StageFailure(name, code, exc) from exc


def write_failure_report(
    settings: "Settings",
    job: "Job",
    exc: "BaseException",
    spark: "SparkSession | None" = None,
) -> "str | None":
    """Put the traceback where it can be read without container logs.

    Writes to ``FAILURE_REPORT_DIR`` when that key is set, and returns the path
    written or ``None``. Best-effort throughout: a failed report must never
    replace the failure it is reporting.

    Two ways in, because the most interesting failures happen before there is a
    session to write through: the JVM filesystem when one exists, otherwise the
    ``hdfs`` client the container has on its PATH.
    """
    directory = settings.get("FAILURE_REPORT_DIR")
    if not directory:
        return None

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    target = f"{directory.rstrip('/')}/{job.name}-{stamp}.log"
    body = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    header = (
        f"job={job.name} environment={settings.environment} "
        f"application={os.environ.get('SPARK_APPLICATION_ID', 'unknown')}\n\n"
    )

    try:
        if spark is not None:
            _write_text(spark, target, header + body)
            return target

        with tempfile.NamedTemporaryFile(
            "w", suffix=".log", delete=False, encoding="utf-8"
        ) as handle:
            handle.write(header + body)
            local = handle.name
        subprocess.run(
            ["hdfs", "dfs", "-put", "-f", local, target],
            check=True,
            # capture_output= is 3.7+; these two are what it sets.
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=120,
        )
        return target
    except Exception as report_exc:  # noqa: BLE001 - reporting must not mask the failure
        log.warning("could not write the failure report to %s: %s", target, report_exc)
        return None


# --------------------------------------------------------------------------
# Run
# --------------------------------------------------------------------------


def run(
    job: "Job",
    settings: "Settings",
    run_date: "str",
    dry_run: "bool" = False,
    spark: "SparkSession | None" = None,
) -> "dict[str, Any]":
    """Execute one job end to end. Returns a small metrics dict."""
    job.validate()
    started = time.perf_counter()
    owns_session = spark is None
    params = {"run_date": run_date, **settings.values}
    # Every output path is resolved up front, so a bad template fails before
    # any of them is written rather than leaving one format behind.
    paths = [settings.resolve(output.path, **params) for output in job.outputs]

    log.info(
        "start %s env=%s run_date=%s dry_run=%s", job.name, settings.environment, run_date, dry_run
    )
    metrics: dict[str, Any] = {"job": job.name, "environment": settings.environment}

    try:
        with _stage("session", EXIT_SESSION):
            spark = spark or build_spark(job, settings)
        with _stage("read inputs", EXIT_READ):
            metrics["input_rows"] = read_inputs(spark, job, settings, **params)

        with _stage("transform", EXIT_TRANSFORM):
            result = spark.sql(settings.resolve(job.sql, **params))
            # Cached because every extra output re-reads it; the SQL runs once
            # no matter how many formats are written.
            result.cache()
            metrics["output_rows"] = result.count()
        metrics["targets"] = paths
        log.info("transform rows=%s -> %d output(s)", metrics["output_rows"], len(paths))

        if dry_run:
            for output, path in zip(job.outputs, paths):
                # History only: measuring a sample would write.
                sizing = plan_sizing(
                    spark, result, output, path, metrics["output_rows"], allow_sample=False
                )
                log.info(
                    "would write %s as %s (mode=%s%s)",
                    path,
                    output.format,
                    output.mode,
                    _layout(output, sizing),
                )
                if output.target_file_mb and sizing is None:
                    log.info("  no earlier output to size from; a real run measures a sample")
            result.explain(mode="formatted")
            return metrics

        checkpoint_to = int(
            datetime.now(timezone.utc).strftime(settings.get("CHECKPOINT_FORMAT", "%Y%m%d%H%M%S"))
        )
        manifests: list[str] = []

        for output, path in zip(job.outputs, paths):
            with _stage(f"write {path}", EXIT_WRITE):
                # Resolved before this output's write: an overwrite can delete
                # the partitions its previous watermark would be read from.
                checkpoint_from = (
                    previous_checkpoint(spark, output, path, settings) if output.manifest else None
                )

                # Also before the write, for the same reason: the estimate is
                # read from the partitions an overwrite would delete.
                sizing = plan_sizing(spark, result, output, path, metrics["output_rows"])
                write(result, output, path, sizing)
                log.info(
                    "wrote %s (%s, mode=%s%s)",
                    path,
                    output.format,
                    output.mode,
                    _layout(output, sizing),
                )
                if sizing:
                    metrics.setdefault("sizing", {})[path] = sizing.as_dict()

                if output.manifest:
                    manifests += write_manifests(
                        spark,
                        result,
                        output,
                        path,
                        checkpoint_from,
                        checkpoint_to,
                        settings,
                        run_date,
                    )

        if manifests:
            metrics["manifests"] = manifests
        metrics["seconds"] = round(time.perf_counter() - started, 2)
        log.info("done %s in %ss", job.name, metrics["seconds"])
        return metrics
    except Exception as exc:
        # Written from here rather than from main() because this is where the
        # session is in scope, and the session is the more reliable of the two
        # ways the report can reach a readable path.
        reported = write_failure_report(settings, job, exc, spark)
        if reported:
            log.error("failure report written to %s", reported)
        raise
    finally:
        if spark is not None and owns_session:
            spark.stop()


RUN_DATE_FORMAT = "%Y-%m-%d"


def resolve_run_date(value: "str | None") -> "str":
    """``--run-date`` as ``yyyy-MM-dd``, or today's calendar date when omitted.

    "Today" is the driver's local clock — under ``--deploy-mode cluster`` that
    is the cluster node's timezone, not the submitting machine's.
    """
    if not value:
        today = date.today().strftime(RUN_DATE_FORMAT)
        log.info("no --run-date given - using today's date %s", today)
        return today
    try:
        # Normalized, so 2026-6-8 becomes 2026-06-08 and partitions stay uniform.
        return datetime.strptime(value, RUN_DATE_FORMAT).date().strftime(RUN_DATE_FORMAT)
    except ValueError as exc:
        raise ConfigError(f"--run-date must be yyyy-MM-dd, got {value!r}") from exc


def main(job: "Job", argv: "list[str] | None" = None) -> "int":
    """CLI entry point for a job script."""
    parser = argparse.ArgumentParser(prog=job.name, description=f"Run the {job.name} feed.")
    parser.add_argument("--env", choices=config.ENVIRONMENTS, help="Defaults to $APP_ENV")
    parser.add_argument(
        "--run-date", metavar="YYYY-MM-DD", help="Defaults to today's date on the driver"
    )
    parser.add_argument("--dry-run", action="store_true", help="Plan only, write nothing")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    try:
        run_date = resolve_run_date(args.run_date)
        settings = config.load(args.env)
        run(job, settings, run_date, args.dry_run)
    except ConfigError as exc:
        log.error("%s", exc)
        return EXIT_CONFIG
    except StageFailure as exc:
        # log.exception keeps the traceback in the container log for whoever can
        # read it; the return code carries the stage to whoever cannot.
        log.exception("%s", exc)
        log.error("%s stage failed - exiting %d", exc.stage, exc.code)
        return exc.code
    except Exception:
        log.exception("unhandled failure")
        return EXIT_UNKNOWN
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit("Run a job script instead, e.g. python -m jobs.customer --env dev --run-date ...")
