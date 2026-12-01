#!/usr/bin/env bash
# Submit one job to YARN in client mode.
#
#   ./submit.sh customer prod 2026-09-25
#   ./submit.sh customer dev  2026-09-25 --dry-run
#   ./submit.sh customer prod                 # run date = today
#
# Optional environment: DRIVER_PYTHON, CLUSTER_PYTHON (same minor version),
# YARN_QUEUE, DRIVER_MEMORY, EXECUTOR_MEMORY, EXECUTOR_CORES, NUM_EXECUTORS,
# SPARK_MASTER_URL, and SPARK_SUBMIT_ARGS for any other spark-submit flags
# (--jars, --keytab, --conf ...), word-split as written. Output is also written
# to LOG_DIR/<job>-<env>-<timestamp>.log (LOG_DIR defaults to logs/).
set -euo pipefail
cd "$(dirname "$0")"

USAGE="usage: submit.sh <job> <env> [run-date] [extra job args]"
JOB="${1:?$USAGE}"
ENV="${2:?$USAGE}"
shift 2

# The third argument is a run date only if it looks like one, so
# `submit.sh customer dev --dry-run` still works.
RUN_DATE_ARGS=()
if [[ "${1:-}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  RUN_DATE_ARGS=(--run-date "$1")
  shift
fi

[ -f "jobs/${JOB}.py" ] || { echo "no such job: jobs/${JOB}.py" >&2; exit 2; }
[ -f ".env.${ENV}" ] || { echo "no such environment: .env.${ENV}" >&2; exit 2; }

# API key from Vault, when VAULT_SECRET_PATH is set (e.g. secret/data/etl/prod).
# Needs VAULT_ADDR and VAULT_TOKEN; VAULT_KEY_FIELD is the dotted path to the
# key in the JSON response (default data.passwod, i.e. {"data": {"passwod": ...}}). The
# token goes to curl on stdin, not argv, so `ps` never shows it. The key is
# exported, never printed: the driver runs as a child of this script and picks
# it up as API_KEY, which every .env file declares (empty) for that reason.
if [ -n "${VAULT_SECRET_PATH:-}" ]; then
  : "${VAULT_ADDR:?VAULT_ADDR is required with VAULT_SECRET_PATH}"
  : "${VAULT_TOKEN:?VAULT_TOKEN is required with VAULT_SECRET_PATH}"
  API_KEY="$(
    printf 'header = "X-Vault-Token: %s"\n' "$VAULT_TOKEN" \
      | curl -sS --fail --max-time 30 -K - "${VAULT_ADDR%/}/v1/${VAULT_SECRET_PATH}" \
      | "${DRIVER_PYTHON:-python3}" -c '
import json, sys
try:
    value = json.load(sys.stdin)
except ValueError:
    sys.exit("vault: the response is not JSON")
for part in sys.argv[1].split("."):
    value = value.get(part) if isinstance(value, dict) else None
if not isinstance(value, str) or not value:
    sys.exit("vault: no string at %r in the response" % sys.argv[1])
sys.stdout.write(value)
' "${VAULT_KEY_FIELD:-data.passwod}"
  )" || { echo "could not read the API key from Vault" >&2; exit 2; }
  export API_KEY
fi

# util/ and jobs/ ship as one zip for the driver and the executors.
BUNDLE="$(mktemp -d)/etl.zip"
zip -qr "$BUNDLE" util jobs -x '*__pycache__*' '*.pyc'

# Read by the driver, which runs here: its Python, where .env.<env> is (util/
# is imported from the zip, so the repo-relative lookup would miss), and a
# master that beats .env.dev's local[*].
export PYSPARK_DRIVER_PYTHON="${DRIVER_PYTHON:-python3}"
export ETL_CONFIG_ROOT="$(pwd)"
export SPARK_MASTER="${SPARK_MASTER_URL:-yarn}"

EXTRA=()
[ -n "${CLUSTER_PYTHON:-}" ] && EXTRA+=(--conf "spark.executorEnv.PYSPARK_PYTHON=${CLUSTER_PYTHON}")
# shellcheck disable=SC2206  # word-splitting SPARK_SUBMIT_ARGS is intended
[ -n "${SPARK_SUBMIT_ARGS:-}" ] && EXTRA+=(${SPARK_SUBMIT_ARGS})

# Everything spark-submit and the driver print goes to the terminal as before
# and to a log file too. tee runs beside the job, so exec still hands the job's
# exit code back to the caller.
LOG_DIR="${LOG_DIR:-logs}"
mkdir -p "$LOG_DIR"
LOG="${LOG_DIR}/${JOB}-${ENV}-$(date +%Y%m%d-%H%M%S).log"
echo "logging to $LOG" >&2
exec > >(tee -a "$LOG") 2>&1

exec "${SPARK_HOME:?set SPARK_HOME}/bin/spark-submit" \
  --master "$SPARK_MASTER" \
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
