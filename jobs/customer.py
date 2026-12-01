"""Customer data feed — daily aggregate of spend per customer.

    python -m jobs.customer --env dev --run-date 2026-06-28
    python -m jobs.customer --env prod --run-date 2026-06-28 --dry-run
    python -m jobs.customer --env dev        # run date defaults to today

The customer source lands as one folder per day, named with the date:

    ${RAW_ROOT}/customers/entry_snapshot_20261030/
    ${RAW_ROOT}/customers/entry_snapshot_20261129/

Each run reads the newest complete snapshot (one holding _SUCCESS) dated on or
before --run-date, so rerunning an old date reads the snapshot it read the
first time.

Owner: data-eng@company.com
"""

import re

from util.runner import Job, Output, main

# ${RUN_DATE-style tokens} are resolved from the .env file plus --run-date.
SQL = """
SELECT
    customer_id,
    '${run_date}'                AS run_date
FROM customers
"""

# The folder holding the daily snapshots, and how each one is named.
SNAPSHOT_ROOT = "${RAW_ROOT}/customers/"
SNAPSHOT_NAME = re.compile(r"^entry_snapshot_(\d{8})$")

CUSTOMER = Job(
    name="customer",
    sql=SQL,
    inputs={
        # Daily snapshot folders: the runner reads the newest complete folder
        # under SNAPSHOT_ROOT whose name matches SNAPSHOT_NAME.
        "customers": {"path": SNAPSHOT_ROOT, "latest": SNAPSHOT_NAME, "format": "parquet"},
    },
    outputs=[
        # Curated parquet for downstream jobs.
        Output(
            path="s3a://buscket/extract/customer/",
            format="parquet",
            mode="overwrite",
            partition_by=["run_date"],
            options={"compression": "snappy"},
            manifest=True,
            # At most 8 files per run_date directory instead of one per shuffle
            # partition. Tune to roughly output size / 128 MB.
            coalesce=8,
        ),
        # A csv copy for the business hand-off, on its own path. The SQL runs
        # once; the cached result is written twice.
        Output(
            path="${EXPORT_ROOT}/customer/",
            format="csv",
            mode="overwrite",
            partition_by=["run_date"],
            options={"header": "true", "compression": "gzip"},
            # The hand-off gets a single file per run_date.
            coalesce=1,
        ),
    ],
)


if __name__ == "__main__":
    raise SystemExit(main(CUSTOMER))
