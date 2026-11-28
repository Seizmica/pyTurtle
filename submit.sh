#!/usr/bin/env bash
# Submit one job to YARN in client mode.
#
#   ./submit.sh customer prod 2026-09-25
#   ./submit.sh customer dev  2026-09-25 --dry-run
#   ./submit.sh customer prod                 # run date = today, on this machine
#   ./submit.sh customer dev  --dry-run
#
# Client mode runs the driver HERE, on the submitting machine, with only the
# executors on the cluster. So this machine needs a Python PySpark can run on
# (DRIVER_PYTHON, checked below before anything is submitted), the driver's
# output lands in this terminal, and the job dies if this session does -- run it
# under the scheduler, nohup or screen, not an SSH session that may drop.
#
# Optional environment:
#   YARN_QUEUE  DRIVER_MEMORY  EXECUTOR_MEMORY  EXECUTOR_CORES  NUM_EXECUTORS
#   DRIVER_PYTHON        interpreter for the driver on this machine (default
#                        python3); must import the pyspark under SPARK_HOME
#   CLUSTER_PYTHON       interpreter for the executors, e.g. /usr/bin/python3.11;
#                        same minor version as DRIVER_PYTHON
#   SPARK_JARS           jar paths to ship, comma-separated (local or hdfs://)
#   JARS_DIR             a directory whose *.jar files are all shipped
#   SPARK_PACKAGES       resolve jars from Maven instead, e.g.
#                        io.delta:delta-spark_2.12:3.2.0 -- Ivy resolves them on
#                        this machine, which needs to reach a mirror
#   KEYTAB / PRINCIPAL   let the driver renew its own Kerberos tickets
#   SPARK_FILES          extra files for the executors, comma-separated
#                        (log4j2.properties, ...); each lands in the executor
#                        working directory under its basename. The driver reads
#                        its own config on this machine: hive-site.xml belongs
#                        in $SPARK_CONF_DIR, not here
#   DRIVER_JAVA_OPTIONS    -D flags for the driver JVM (do not pass
#                          --driver-java-options yourself; it is the same
#                          setting and would replace, not extend, this)
#   EXECUTOR_JAVA_OPTIONS  -D flags for the executor JVMs
#   VERBOSE              print the resolved spark-submit configuration
#   TRUSTSTORE           a cacerts file to trust on both sides (see below)
#   TRUSTSTORE_PASSWORD  only if it is not the JDK default
set -euo pipefail
cd "$(dirname "$0")"
REPO="$(pwd)"

JOB="${1:?usage: submit.sh <job> <env> [run-date] [extra job args]}"
ENV="${2:?usage: submit.sh <job> <env> [run-date] [extra job args]}"
shift 2

# The run date is optional. The third argument counts as one only when it looks
# like a date, so `submit.sh customer dev --dry-run` still works. Left out, the
# job defaults to today's date on this machine's clock.
RUN_DATE_ARGS=()
if [[ "${1:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  RUN_DATE_ARGS=(--run-date "$1")
  shift
fi

[ -f "jobs/${JOB}.py" ] || { echo "no such job: jobs/${JOB}.py" >&2; exit 2; }
[ -f ".env.${ENV}" ] || { echo "no such environment: .env.${ENV}" >&2; exit 2; }

command -v zip >/dev/null || { echo "zip is required to bundle util/ and jobs/" >&2; exit 2; }
SPARK_HOME="${SPARK_HOME:?set SPARK_HOME to the Spark client matching the cluster}"

# The driver runs on this machine, so its Python must be one PySpark supports
# (3.8+ for PySpark 3.5). Left unset, spark-submit launches whatever "python3"
# is -- on a gateway pinned to 3.6 that dies importing pyspark. Checking the
# import here, against this SPARK_HOME's own pyspark, fails before any YARN
# resources are requested and says why.
DRIVER_PY="${DRIVER_PYTHON:-python3}"
command -v "$DRIVER_PY" >/dev/null || { echo "DRIVER_PYTHON not found: $DRIVER_PY" >&2; exit 2; }
SPARK_PYTHONPATH="${SPARK_HOME}/python"
for PY4J in "${SPARK_HOME}"/python/lib/py4j-*.zip; do
  [ -f "$PY4J" ] && SPARK_PYTHONPATH="${SPARK_PYTHONPATH}:${PY4J}"
done
if ! PYTHONPATH="$SPARK_PYTHONPATH" "$DRIVER_PY" -c "import pyspark" >/dev/null 2>&1; then
  echo "DRIVER_PYTHON ($DRIVER_PY, $("$DRIVER_PY" -V 2>&1)) cannot import the pyspark" \
    "under $SPARK_HOME -- set DRIVER_PYTHON to a newer interpreter" >&2
  exit 2
fi

# The driver imports util/ and jobs/ from this archive, and the executors need
# it for anything the job ships to them. Both packages carry an __init__.py
# because zipimport cannot load PEP 420 namespace packages.
BUNDLE="$(mktemp -d)/etl.zip"
zip -qr "$BUNDLE" util jobs -x '*__pycache__*' '*.pyc'

# --files takes ONE comma-separated list; a second --files flag would replace
# this one rather than add to it. In client mode it reaches the executors only:
# each entry lands in their working directory under its basename.
FILES=""
EXTRA=()

_add_file() {
  if [ -z "$FILES" ]; then FILES="$1"; else FILES="${FILES},$1"; fi
}

if [ -n "${SPARK_FILES:-}" ]; then
  IFS=',' read -r -a FILE_ENTRIES <<< "$SPARK_FILES"
  for FILE in "${FILE_ENTRIES[@]}"; do
    [ -n "$FILE" ] || continue
    case "$FILE" in
      *://*) ;;  # hdfs://, s3a://, ... — resolved by the cluster, not here
      *) [ -f "$FILE" ] || { echo "file not found: $FILE" >&2; exit 2; } ;;
    esac
    _add_file "$FILE"
  done
fi

# JVM options, merged rather than layered. spark.driver.extraJavaOptions is a
# single string: --driver-java-options, a --conf for the same key, and this
# script's own truststore flag all write to it, and the last writer wins
# outright -- so combining them here is the only way none is silently dropped.
# Use DRIVER_JAVA_OPTIONS rather than passing --driver-java-options yourself.
DRIVER_OPTS="${DRIVER_JAVA_OPTIONS:-}"
EXECUTOR_OPTS="${EXECUTOR_JAVA_OPTIONS:-}"

_append_opt() {
  # $1 is the name of the variable to append to, $2 the flag.
  local current="${!1}"
  if [ -z "$current" ]; then
    printf -v "$1" '%s' "$2"
  else
    printf -v "$1" '%s %s' "$current" "$2"
  fi
}

if [ -n "${TRUSTSTORE:-}" ]; then
  [ -f "$TRUSTSTORE" ] || { echo "TRUSTSTORE not found: $TRUSTSTORE" >&2; exit 2; }
  _add_file "$TRUSTSTORE"
  STORE_DIR="$(cd "$(dirname "$TRUSTSTORE")" && pwd -P)"
  STORE_NAME="$(basename "$TRUSTSTORE")"
  PASSWORD_OPT=""
  if [ -n "${TRUSTSTORE_PASSWORD:-}" ]; then
    PASSWORD_OPT=" -Djavax.net.ssl.trustStorePassword=${TRUSTSTORE_PASSWORD}"
  fi
  # Both sides need it: the driver for metastore and object-store calls, the
  # executors for the reads and writes they do themselves. The driver reads the
  # file where it is, by absolute path; the executors get the shipped copy in
  # their working directory, by basename.
  _append_opt DRIVER_OPTS "-Djavax.net.ssl.trustStore=${STORE_DIR}/${STORE_NAME}${PASSWORD_OPT}"
  _append_opt EXECUTOR_OPTS "-Djavax.net.ssl.trustStore=${STORE_NAME}${PASSWORD_OPT}"
fi

[ -n "$FILES" ] && EXTRA+=(--files "$FILES")

# A SPARK_CONF.spark.*.extraJavaOptions key in the .env file is applied by
# build_spark through builder.config(), which beats anything passed here -- so
# set these in one place, not both.
[ -n "$DRIVER_OPTS" ] && EXTRA+=(--conf "spark.driver.extraJavaOptions=${DRIVER_OPTS}")
[ -n "$EXECUTOR_OPTS" ] && EXTRA+=(--conf "spark.executor.extraJavaOptions=${EXECUTOR_OPTS}")

# --jars, like --files, takes ONE comma-separated list. Local paths are uploaded
# on every submission; an hdfs:// path is localized by YARN without that
# re-upload, which is worth doing for jars that do not change between runs.
JARS=""
_add_jar() {
  if [ -z "$JARS" ]; then JARS="$1"; else JARS="${JARS},$1"; fi
}

if [ -n "${JARS_DIR:-}" ]; then
  [ -d "$JARS_DIR" ] || { echo "JARS_DIR is not a directory: $JARS_DIR" >&2; exit 2; }
  FOUND=0
  for JAR in "$JARS_DIR"/*.jar; do
    [ -f "$JAR" ] || continue
    _add_jar "$JAR"
    FOUND=1
  done
  [ "$FOUND" = 1 ] || { echo "no .jar files under $JARS_DIR" >&2; exit 2; }
fi

if [ -n "${SPARK_JARS:-}" ]; then
  # Split the caller's list so a typo fails here rather than as a
  # ClassNotFoundException once the job is already running.
  IFS=',' read -r -a JAR_ENTRIES <<< "$SPARK_JARS"
  for JAR in "${JAR_ENTRIES[@]}"; do
    [ -n "$JAR" ] || continue
    case "$JAR" in
      *://*) ;;  # hdfs://, s3a://, ... — resolved by the cluster, not here
      *) [ -f "$JAR" ] || { echo "jar not found: $JAR" >&2; exit 2; } ;;
    esac
    _add_jar "$JAR"
  done
fi

# --jars reaches the driver and the executors both, which is what Delta needs:
# build_spark sets spark.sql.extensions and the catalog, but the classes behind
# them have to be on the classpath.
[ -n "$JARS" ] && EXTRA+=(--jars "$JARS")

[ -n "${SPARK_PACKAGES:-}" ] && EXTRA+=(--packages "$SPARK_PACKAGES")

# The executors' interpreter. Unset, YARN launches whatever "python3" resolves
# to on the node, which on an older distribution can be 3.6. It must be the
# same minor version as DRIVER_PYTHON, or PySpark refuses to run the tasks.
[ -n "${CLUSTER_PYTHON:-}" ] && EXTRA+=(--conf "spark.executorEnv.PYSPARK_PYTHON=${CLUSTER_PYTHON}")

# Prints the fully resolved configuration to this terminal before submitting.
[ -n "${VERBOSE:-}" ] && EXTRA+=(--verbose)

if [ -n "${KEYTAB:-}" ]; then
  EXTRA+=(--keytab "$KEYTAB" --principal "${PRINCIPAL:?PRINCIPAL is required with KEYTAB}")
fi

# The driver is a child of this process, so plain environment variables reach it.
#
# ETL_CONFIG_ROOT points the config loader at this checkout: util/ is imported
# from the zip, where the default repo-relative lookup would look inside the
# archive and miss .env.<env>.
#
# SPARK_MASTER is overridden so .env.dev can keep local[*] for local runs:
# build_spark calls builder.master() unconditionally, which would replace the
# master spark-submit set and quietly run the whole job on this machine. The
# process environment beats a declared .env key, so exporting it is enough.
export PYSPARK_DRIVER_PYTHON="$DRIVER_PY"
export ETL_CONFIG_ROOT="$REPO"
export SPARK_MASTER="${SPARK_MASTER_URL:-yarn}"

exec "${SPARK_HOME}/bin/spark-submit" \
  --master "${SPARK_MASTER_URL:-yarn}" \
  --deploy-mode client \
  --name "${JOB}-${ENV}" \
  --queue "${YARN_QUEUE:-default}" \
  --py-files "$BUNDLE" \
  --driver-memory "${DRIVER_MEMORY:-2g}" \
  --executor-memory "${EXECUTOR_MEMORY:-4g}" \
  --executor-cores "${EXECUTOR_CORES:-2}" \
  --num-executors "${NUM_EXECUTORS:-4}" \
  ${EXTRA[@]+"${EXTRA[@]}"} \
  "jobs/${JOB}.py" \
  --env "$ENV" \
  ${RUN_DATE_ARGS[@]+"${RUN_DATE_ARGS[@]}"} "$@"
