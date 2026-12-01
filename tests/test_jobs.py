"""Tests for job declarations and their validation. No Spark required.

`util.runner` imports pyspark only inside functions, so a Job can be declared
and validated without a JVM.
"""

import re
import types

import pytest

from jobs.customer import CUSTOMER
from jobs.orders import ORDERS
from util.config import ConfigError, Settings
from util.runner import Job, Output

ALL_JOBS = [CUSTOMER, ORDERS]


def _job(**overrides):
    base = {
        "name": "t",
        "sql": "SELECT 1",
        "inputs": {"src": "${RAW_ROOT}/src/"},
        "outputs": [Output(path="${CURATED_ROOT}/t/")],
    }
    return Job(**{**base, **overrides})


def _out(**overrides):
    return [Output(**{"path": "${CURATED_ROOT}/t/", **overrides})]


@pytest.mark.parametrize("job", ALL_JOBS, ids=lambda j: j.name)
def test_shipped_jobs_are_valid(job):
    job.validate()


@pytest.mark.parametrize("job", ALL_JOBS, ids=lambda j: j.name)
def test_shipped_jobs_resolve_against_every_environment(job):
    """A path or SQL token that no .env file defines must not reach production."""
    for environment in ("dev", "uat", "preprod", "prod"):
        import util.config as config

        settings = config.load(environment)
        params = {"run_date": "2026-06-28", **settings.values}

        for output in job.outputs:
            settings.resolve(output.path, **params)
        settings.resolve(job.sql, **params)
        for source in job.inputs.values():
            spec = source if isinstance(source, dict) else {"path": source}
            # Whichever kind it is, its template must resolve in this environment
            # — a table name carries ${HIVE_DB} just as a path carries ${RAW_ROOT}.
            settings.resolve(spec.get("path") or spec["table"], **params)


def test_merge_requires_delta():
    with pytest.raises(ConfigError, match="requires format 'delta'"):
        _job(outputs=_out(mode="merge", format="parquet", merge_keys=["id"])).validate()


def test_merge_requires_keys():
    with pytest.raises(ConfigError, match="requires merge_keys"):
        _job(outputs=_out(mode="merge", format="delta")).validate()


@pytest.mark.parametrize("value", [None, 1, 8])
def test_coalesce_accepts_a_positive_count_or_none(value):
    _job(outputs=_out(coalesce=value)).validate()


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (0, "at least 1"),
        (-2, "at least 1"),
        (True, "whole number"),
        (2.5, "whole number"),
        ("4", "whole number"),
    ],
)
def test_coalesce_rejects_anything_else(value, message):
    with pytest.raises(ConfigError, match=message):
        _job(outputs=_out(coalesce=value)).validate()


def test_coalesce_does_not_apply_to_merge():
    with pytest.raises(ConfigError, match="coalesce does not apply"):
        _job(outputs=_out(mode="merge", format="delta", merge_keys=["id"], coalesce=2)).validate()


@pytest.mark.parametrize("value", [None, 50, 0.5, 128.0])
def test_target_file_mb_accepts_a_positive_number_or_none(value):
    _job(outputs=_out(target_file_mb=value)).validate()


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"target_file_mb": 0}, "must be positive"),
        ({"target_file_mb": -5}, "must be positive"),
        ({"target_file_mb": True}, "must be a number"),
        ({"target_file_mb": "50"}, "must be a number"),
        ({"target_file_mb": 50, "coalesce": 4}, "not both"),
        (
            {"target_file_mb": 50, "options": {"maxRecordsPerFile": "1000"}},
            "sets maxRecordsPerFile itself",
        ),
        (
            {"target_file_mb": 50, "mode": "merge", "format": "delta", "merge_keys": ["id"]},
            "does not apply to mode 'merge'",
        ),
    ],
)
def test_target_file_mb_rejects_anything_else(overrides, message):
    with pytest.raises(ConfigError, match=message):
        _job(outputs=_out(**overrides)).validate()


MB = 2**20


def test_size_files_splits_the_output_into_files_under_the_target():
    from util.runner import SIZING_FILL, size_files

    # 10M rows at 100 bytes is ~954 MB; at 128 MB x 0.9 that is 9 files.
    partitions, max_records = size_files(10_000_000, 100.0, 128)

    assert partitions == 9
    assert max_records == int(128 * MB * SIZING_FILL // 100)
    # A full file stays under the target.
    assert max_records * 100.0 <= 128 * MB


def test_size_files_never_asks_for_zero_of_anything():
    from util.runner import size_files

    assert size_files(1, 10.0, 128) == (1, int(128 * MB * 0.9 // 10))
    # A single row wider than the target still gets a file of its own.
    assert size_files(5, 500 * MB, 128) == (22, 1)


def test_unknown_mode_is_rejected():
    with pytest.raises(ConfigError, match="mode must be"):
        _job(outputs=_out(mode="upsert")).validate()


def test_inputs_are_required():
    with pytest.raises(ConfigError, match="at least one input"):
        _job(inputs={}).validate()


# --- outputs: parquet, csv, or both --------------------------------------


@pytest.mark.parametrize("fmt", ["parquet", "csv", "delta"])
def test_supported_output_formats(fmt):
    _job(outputs=_out(format=fmt)).validate()


def test_unsupported_output_format_is_rejected():
    with pytest.raises(ConfigError, match="output format must be one of"):
        _job(outputs=_out(format="avro")).validate()


def test_a_job_can_write_parquet_and_csv_together():
    job = _job(
        outputs=[
            Output(path="${CURATED_ROOT}/t/", format="parquet"),
            Output(path="${EXPORT_ROOT}/t/", format="csv", options={"header": "true"}),
        ]
    )
    job.validate()
    assert [o.format for o in job.outputs] == ["parquet", "csv"]


def test_each_output_carries_its_own_path_and_options():
    job = _job(
        outputs=[
            Output(path="/curated/t/", format="parquet", options={"compression": "snappy"}),
            Output(path="/export/t/", format="csv", options={"header": "true", "sep": "|"}),
        ]
    )
    parquet, csv = job.outputs
    assert parquet.path != csv.path
    assert csv.options["sep"] == "|"
    assert "sep" not in parquet.options


def test_outputs_must_have_distinct_paths():
    """Two formats writing to one path would have the second clobber the first."""
    with pytest.raises(ConfigError, match="distinct paths"):
        _job(
            outputs=[
                Output(path="${CURATED_ROOT}/t/", format="parquet"),
                Output(path="${CURATED_ROOT}/t/", format="csv"),
            ]
        ).validate()


def test_at_least_one_output_is_required():
    with pytest.raises(ConfigError, match="at least one output"):
        _job(outputs=[]).validate()


def test_an_output_needs_a_path():
    with pytest.raises(ConfigError, match="needs a path"):
        _job(outputs=_out(path="")).validate()


# --- mixed sources: HDFS files and Hive tables ---------------------------


def test_a_table_input_is_accepted():
    _job(inputs={"customers": {"table": "analytics.customers"}}).validate()


def test_files_and_tables_can_be_mixed_in_one_job():
    job = _job(
        inputs={
            "customers": {"table": "${HIVE_DB}.customers"},
            "orders": "hdfs://nn/raw/orders/",
        }
    )
    job.validate()
    assert job.reads_hive() is True


def test_a_file_only_job_does_not_request_hive():
    assert _job(inputs={"orders": "hdfs://nn/raw/orders/"}).reads_hive() is False


def test_a_source_needs_exactly_one_of_path_or_table():
    with pytest.raises(ConfigError, match="exactly one of 'path' or 'table'"):
        _job(inputs={"x": {"path": "/a", "table": "db.t"}}).validate()

    with pytest.raises(ConfigError, match="exactly one of 'path' or 'table'"):
        _job(inputs={"x": {"format": "parquet"}}).validate()


def test_format_and_options_are_rejected_on_a_table():
    """The metastore describes a table; a read format would be silently ignored."""
    with pytest.raises(ConfigError, match="'format' and 'options' do not apply"):
        _job(inputs={"x": {"table": "db.t", "format": "parquet"}}).validate()


# Inputs a job declares but its SQL does not read. Each one is still loaded and
# counted on every run, so this list should stay short and each entry should say
# why it is kept.
UNUSED_INPUTS = set()


def test_sql_references_only_declared_views():
    """Every input a job declares must be read by its SQL."""
    for job in ALL_JOBS:
        sql = job.sql.lower()
        for view in job.inputs:
            if (job.name, view) in UNUSED_INPUTS:
                continue
            assert view.lower() in sql, f"{job.name}: input '{view}' unused in SQL"


def test_unused_input_exceptions_are_still_needed():
    """An exception that no longer applies must be removed, not left to rot."""
    jobs = {job.name: job for job in ALL_JOBS}
    for name, view in UNUSED_INPUTS:
        assert view in jobs[name].inputs, f"{name}: '{view}' is no longer declared"
        assert view.lower() not in jobs[name].sql.lower(), f"{name}: '{view}' is now used"


def test_run_date_reaches_the_sql():
    settings = Settings(environment="dev", values={})
    rendered = settings.resolve(CUSTOMER.sql, run_date="2026-06-28")

    assert "2026-06-28" in rendered
    assert "${run_date}" not in rendered


# --- reader options ------------------------------------------------------


class _FakeReader:
    """Records what load_source asks of the DataFrameReader."""

    def __init__(self):
        self.format_name = None
        self.options = {}
        self.loaded = None

    def format(self, name):
        self.format_name = name
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def load(self, path):
        self.loaded = path
        return object()


class _FakeSpark:
    def __init__(self):
        self.read = _FakeReader()


def test_input_option_values_resolve_tokens():
    """A glob at the partition level needs basePath, and basePath is a path.

    Passed through verbatim it would reach Spark as a literal "${RAW_ROOT}/..."
    directory, so option values get the same resolution the path does.
    """
    from util.runner import load_source

    settings = Settings(environment="dev", values={"RAW_ROOT": "hdfs://nn/raw"})
    source = {
        "path": "${RAW_ROOT}/i_customers/business_date=*/",
        "format": "parquet",
        "options": {"basePath": "${RAW_ROOT}/i_customers/"},
    }
    job = _job(inputs={"customers": source})
    spark = _FakeSpark()

    _df, described = load_source(spark, job, settings, source, run_date="2026-10-07")

    assert spark.read.options["basePath"] == "hdfs://nn/raw/i_customers/"
    assert described == "hdfs://nn/raw/i_customers/business_date=*/"
    assert spark.read.format_name == "parquet"


def test_non_string_option_values_pass_through_untouched():
    from util.runner import load_source

    settings = Settings(environment="dev", values={"RAW_ROOT": "hdfs://nn/raw"})
    source = {"path": "${RAW_ROOT}/x/", "options": {"mergeSchema": True, "maxRecords": 10}}
    spark = _FakeSpark()

    load_source(spark, _job(inputs={"x": source}), settings, source)

    assert spark.read.options == {"mergeSchema": True, "maxRecords": 10}


# --- latest dated folder -------------------------------------------------

SNAPSHOT = re.compile(r"^snapshot_(\d{8})$")
SNAPSHOTS = [
    "snapshot_20261030",
    "snapshot_20261106",
    "snapshot_20261102",
    "snapshot_20261201",  # after the run date used below
    "snapshot_20261341",  # 8 digits, but not a date
    "snapshot_latest",
    "other_20261120",
]


def test_pick_latest_takes_the_newest_on_or_before_the_run_date():
    from util.runner import pick_latest

    assert pick_latest(SNAPSHOTS, SNAPSHOT, "2026-11-30") == "snapshot_20261106"
    # The run date itself counts.
    assert pick_latest(SNAPSHOTS, SNAPSHOT, "2026-11-06") == "snapshot_20261106"
    assert pick_latest(SNAPSHOTS, SNAPSHOT, "2026-11-05") == "snapshot_20261102"


def test_pick_latest_accepts_a_pattern_string_and_no_run_date():
    from util.runner import pick_latest

    assert pick_latest(SNAPSHOTS, r"^snapshot_(\d{8})$") == "snapshot_20261201"


def test_pick_latest_returns_none_when_nothing_qualifies():
    from util.runner import pick_latest

    assert pick_latest(SNAPSHOTS, SNAPSHOT, "2026-01-01") is None
    assert pick_latest([], SNAPSHOT, "2026-11-30") is None


@pytest.mark.parametrize(
    "spec",
    [
        {"table": "db.t", "latest": SNAPSHOT},
        {"path": "/raw/c/", "latest": r"^snapshot_\d{8}$"},  # no group
        {"path": "/raw/c/", "latest": r"^(s)_(\d{8})$"},  # two groups
        {"path": "/raw/c/", "latest": "snapshot_("},  # not a regex
        {"path": "/raw/c/", "latest": 8},
    ],
)
def test_latest_is_validated(spec):
    with pytest.raises(ConfigError, match="'latest'"):
        _job(inputs={"customers": spec}).validate()


class _HadoopPath:
    """Just enough of org.apache.hadoop.fs.Path: Path(str) and Path(parent, child)."""

    def __init__(self, parent, child=None):
        # Hadoop normalizes away a trailing slash.
        self.uri = parent.rstrip("/") if child is None else "{}/{}".format(parent.uri, child)

    def getName(self):
        return self.uri.rsplit("/", 1)[-1]

    def getFileSystem(self, conf):
        return _HadoopFs.current


class _Status:
    """Like HDFS's non-public FileStatus subclasses: py4j cannot call methods on them."""

    def __init__(self, uri, directory):
        self.uri, self.directory = uri, directory

    def getPath(self):
        raise RuntimeError("Method getPath([]) does not exist")

    def isDirectory(self):
        raise RuntimeError("Method isDirectory([]) does not exist")


def _stat2paths(statuses):
    """FileUtil.stat2Paths: unwraps the statuses on the Java side."""
    return [_HadoopPath(status.uri) for status in statuses]


class _HadoopFs:
    current = None

    def __init__(self, dirs, files):
        self.dirs, self.files = set(dirs), set(files)

    def exists(self, path):
        return path.uri in self.dirs or path.uri in self.files

    def isDirectory(self, path):
        return path.uri in self.dirs

    def listStatus(self, path):
        prefix = path.uri + "/"
        children = [u for u in self.dirs | self.files if u.startswith(prefix)]
        return [_Status(u, u in self.dirs) for u in sorted(children) if "/" not in u[len(prefix) :]]


class _JvmSpark(_FakeSpark):
    """_FakeSpark plus a fake JVM whose Hadoop filesystem is ``fs``."""

    def __init__(self, fs):
        super().__init__()
        _HadoopFs.current = fs
        file_util = types.SimpleNamespace(stat2Paths=_stat2paths)
        hadoop = types.SimpleNamespace(
            fs=types.SimpleNamespace(Path=_HadoopPath, FileUtil=file_util)
        )
        apache = types.SimpleNamespace(hadoop=hadoop)
        self._jvm = types.SimpleNamespace(org=types.SimpleNamespace(apache=apache))
        self._jsc = types.SimpleNamespace(hadoopConfiguration=lambda: None)


ROOT = "hdfs://nn/raw/customers"


def _snapshot_fs():
    return _HadoopFs(
        dirs=[
            ROOT,
            ROOT + "/snapshot_20261030",
            ROOT + "/snapshot_20261106",
            ROOT + "/snapshot_20261130",  # still being written: no marker
            ROOT + "/snapshot_20261201",  # complete, but after the run date
            ROOT + "/_temporary",
        ],
        files=[
            ROOT + "/snapshot_20261030/_SUCCESS",
            ROOT + "/snapshot_20261106/_SUCCESS",
            ROOT + "/snapshot_20261130/part-00000.parquet",
            ROOT + "/snapshot_20261201/_SUCCESS",
            ROOT + "/_temporary/_SUCCESS",
            ROOT + "/readme_20261120",  # a file, not a folder
        ],
    )


def test_only_complete_folders_are_listed():
    from util.runner import _complete_folders

    names = _complete_folders(_JvmSpark(_snapshot_fs()), ROOT + "/")

    assert sorted(names) == ["snapshot_20261030", "snapshot_20261106", "snapshot_20261201"]


def test_load_source_reads_the_newest_complete_folder(monkeypatch):
    from util.runner import load_source

    settings = Settings(environment="dev", values={"RAW_ROOT": "hdfs://nn/raw"})
    source = {"path": "${RAW_ROOT}/customers/", "latest": SNAPSHOT, "format": "parquet"}
    spark = _JvmSpark(_snapshot_fs())

    _df, described = load_source(
        spark, _job(inputs={"customers": source}), settings, source, run_date="2026-11-30"
    )

    # 20261130 is newer but unfinished; 20261201 is after the run date.
    assert spark.read.loaded == ROOT + "/snapshot_20261106/"
    assert described == ROOT + "/snapshot_20261106/"


def test_no_qualifying_folder_is_a_clear_error():
    from util.runner import load_source

    settings = Settings(environment="dev", values={})
    source = {"path": ROOT + "/", "latest": SNAPSHOT}

    with pytest.raises(FileNotFoundError, match="on or before 2026-01-01 under hdfs://nn/raw/"):
        load_source(
            _JvmSpark(_snapshot_fs()),
            _job(inputs={"c": source}),
            settings,
            source,
            run_date="2026-01-01",
        )


def test_the_path_is_logged_before_the_read(caplog):
    """A read that fails inside load() must still have named its path."""
    from util.runner import load_source

    class _FailingReader(_FakeReader):
        def load(self, path):
            raise RuntimeError("UNABLE_TO_INFER_SCHEMA")

    spark = _FakeSpark()
    spark.read = _FailingReader()
    settings = Settings(environment="dev", values={"RAW_ROOT": "hdfs://nn/raw"})
    source = {"path": "${RAW_ROOT}/orders/", "format": "parquet"}

    with caplog.at_level("INFO", logger="etl"), pytest.raises(RuntimeError):
        load_source(spark, _job(inputs={"orders": source}), settings, source)

    assert "reading parquet from hdfs://nn/raw/orders/" in caplog.text


def test_subdirs_lists_folders_without_touching_file_statuses():
    from util.runner import _subdirs

    assert _subdirs(_JvmSpark(_snapshot_fs()), ROOT) == [
        ROOT + "/snapshot_20261030",
        ROOT + "/snapshot_20261106",
        ROOT + "/snapshot_20261130",
        ROOT + "/snapshot_20261201",
    ]
