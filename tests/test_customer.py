"""Tests for the customer feed (jobs/customer.py). No Spark required."""

import runpy

import pytest

from jobs.customer import CUSTOMER, SNAPSHOT_NAME
from util.config import Settings

RUN_DATE = "2026-06-28"


def test_customer_is_valid():
    CUSTOMER.validate()


def test_customer_reads_only_the_snapshot_folders():
    assert CUSTOMER.reads_hive() is False
    # The parent folder; the run swaps in the newest snapshot under it.
    assert CUSTOMER.inputs["customers"]["path"] == "${RAW_ROOT}/customers/"
    assert CUSTOMER.inputs["customers"]["format"] == "parquet"
    assert list(CUSTOMER.inputs) == ["customers"]


def test_customer_writes_parquet_and_csv_to_separate_paths():
    parquet, csv = CUSTOMER.outputs

    assert (parquet.format, csv.format) == ("parquet", "csv")
    assert parquet.path != csv.path
    assert csv.options["header"] == "true"
    # Only the curated copy carries a manifest; the hand-off does not need one.
    assert parquet.manifest is True
    assert csv.manifest is False
    assert parquet.partition_by == csv.partition_by == ["run_date"]


def test_customer_outputs_are_coalesced():
    parquet, csv = CUSTOMER.outputs

    assert parquet.coalesce == 8
    # The business hand-off is a single file per run_date.
    assert csv.coalesce == 1


def test_customer_outputs_overwrite_their_partition():
    assert [o.mode for o in CUSTOMER.outputs] == ["overwrite", "overwrite"]


def test_customer_output_compression():
    parquet, csv = CUSTOMER.outputs

    assert parquet.options["compression"] == "snappy"
    assert csv.options["compression"] == "gzip"


def test_customer_sql_renders_run_date():
    rendered = Settings(environment="dev", values={}).resolve(CUSTOMER.sql, run_date=RUN_DATE)

    assert f"'{RUN_DATE}'" in rendered
    assert "${" not in rendered


def test_customer_reads_the_latest_snapshot_folder():
    from util.runner import pick_latest

    spec = CUSTOMER.inputs["customers"]
    assert spec["latest"] is SNAPSHOT_NAME
    # The declared pattern picks the newest real snapshot date.
    names = [
        "entry_snapshot_20261030",
        "entry_snapshot_20261129",
        "entry_snapshot_20261201",  # after the run date
        "entry_snapshot_20261341",  # not a date
        "snapshot_20261130",  # missing the entry_ prefix
    ]
    assert pick_latest(names, spec["latest"], "2026-11-30") == "entry_snapshot_20261129"


@pytest.mark.filterwarnings("ignore::RuntimeWarning")  # runpy re-executes an imported module
def test_customer_script_entry_point_delegates_to_main(monkeypatch):
    calls = []

    def fake_main(job):
        calls.append(job)
        return 7

    monkeypatch.setattr("util.runner.main", fake_main)

    with pytest.raises(SystemExit) as exited:
        runpy.run_module("jobs.customer", run_name="__main__")

    assert exited.value.code == 7
    assert [job.name for job in calls] == ["customer"]
