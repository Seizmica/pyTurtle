"""How submit.sh submits a job: client mode, and the optional run date.

spark-submit, zip and the driver's python are replaced by stubs, so this needs
bash but no Spark.
"""

import os
import shutil
import stat
import subprocess

import pytest

from util.config import REPO_ROOT

pytestmark = pytest.mark.skipif(
    os.name == "nt" or shutil.which("bash") is None,
    reason="needs a POSIX bash; on Windows `bash` may resolve to WSL",
)

ENV_MARKER = "--- env"


def _stub(path, body):
    path.write_text("#!/usr/bin/env bash\n" + body + "\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


class _Submit:
    """Runs submit.sh against stubs and splits what spark-submit received."""

    def __init__(self, tmp_path):
        self.bin_dir = tmp_path / "bin"
        self.spark_home = tmp_path / "spark"
        (self.spark_home / "bin").mkdir(parents=True)
        self.bin_dir.mkdir()
        # Prints its argv, then the environment the driver would inherit.
        _stub(
            self.spark_home / "bin" / "spark-submit",
            'printf "%s\\n" "$@"\n'
            'echo "' + ENV_MARKER + '"\n'
            'echo "PYSPARK_DRIVER_PYTHON=$PYSPARK_DRIVER_PYTHON"\n'
            'echo "ETL_CONFIG_ROOT=$ETL_CONFIG_ROOT"\n'
            'echo "SPARK_MASTER=$SPARK_MASTER"',
        )
        _stub(self.bin_dir / "zip", "exit 0")
        # Stands in for an interpreter that can import pyspark.
        _stub(self.bin_dir / "driver-python", "exit 0")

    def raw(self, *args, **env):
        merged = dict(os.environ)
        merged.update(
            SPARK_HOME=str(self.spark_home),
            PATH="{}{}{}".format(self.bin_dir, os.pathsep, os.environ["PATH"]),
            DRIVER_PYTHON="driver-python",
        )
        merged.update(env)
        return subprocess.run(
            ["bash", str(REPO_ROOT / "submit.sh")] + list(args),
            env=merged,
            # capture_output= and text= are 3.7+; these are the 3.6 spellings.
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
        )

    def submitted(self, *args, **env):
        """Return (spark-submit argv, driver environment lines)."""
        result = self.raw(*args, **env)
        assert result.returncode == 0, result.stderr
        lines = result.stdout.splitlines()
        cut = lines.index(ENV_MARKER)
        return lines[:cut], lines[cut + 1 :]

    def __call__(self, *args, **env):
        """The arguments the job's argparse sees."""
        argv, _ = self.submitted(*args, **env)
        return argv[argv.index("jobs/customer.py") + 1 :]


@pytest.fixture
def submit(tmp_path):
    return _Submit(tmp_path)


def test_an_explicit_run_date_is_passed_through(submit):
    assert submit("customer", "dev", "2026-06-28") == ["--env", "dev", "--run-date", "2026-06-28"]


def test_the_run_date_can_be_left_out(submit):
    assert submit("customer", "dev") == ["--env", "dev"]


def test_extra_args_without_a_run_date_are_not_mistaken_for_one(submit):
    assert submit("customer", "dev", "--dry-run") == ["--env", "dev", "--dry-run"]


def test_a_run_date_and_extra_args_together(submit):
    assert submit("customer", "dev", "2026-06-28", "--dry-run") == [
        "--env",
        "dev",
        "--run-date",
        "2026-06-28",
        "--dry-run",
    ]


# --- client mode ---------------------------------------------------------


def test_jobs_are_submitted_in_client_mode(submit):
    argv, _ = submit.submitted("customer", "dev")

    assert argv[argv.index("--deploy-mode") + 1] == "client"
    # Cluster-mode settings would be ignored, or point the driver at a container.
    assert not [a for a in argv if "appMasterEnv" in a or "waitAppCompletion" in a]
    # .env is read by the driver on this machine, not shipped to the cluster.
    assert "--files" not in argv


def test_the_driver_gets_its_python_config_root_and_master(submit):
    _, env = submit.submitted("customer", "dev")

    assert "PYSPARK_DRIVER_PYTHON=driver-python" in env
    assert "ETL_CONFIG_ROOT={}".format(REPO_ROOT) in env
    # Beats .env.dev's local[*], which would otherwise run the job on this machine.
    assert "SPARK_MASTER=yarn" in env


def test_the_executors_get_cluster_python(submit):
    argv, _ = submit.submitted("customer", "dev", CLUSTER_PYTHON="/usr/bin/python3.11")

    assert "spark.executorEnv.PYSPARK_PYTHON=/usr/bin/python3.11" in argv


def test_a_driver_python_that_cannot_import_pyspark_is_refused(submit):
    _stub(submit.bin_dir / "old-python", 'echo "Python 3.6.8"; exit 1')

    result = submit.raw("customer", "dev", DRIVER_PYTHON="old-python")

    assert result.returncode == 2
    assert "cannot import the pyspark" in result.stderr
    assert "jobs/customer.py" not in result.stdout


def test_the_truststore_is_read_locally_by_the_driver_and_shipped_to_executors(submit, tmp_path):
    store = tmp_path / "certs" / "cacerts"
    store.parent.mkdir()
    store.write_bytes(b"")

    argv, _ = submit.submitted("customer", "dev", TRUSTSTORE=str(store))

    assert argv[argv.index("--files") + 1] == str(store)
    driver = [a for a in argv if a.startswith("spark.driver.extraJavaOptions=")]
    assert driver == [
        "spark.driver.extraJavaOptions=-Djavax.net.ssl.trustStore={}".format(
            os.path.realpath(str(store))
        )
    ]
    assert "spark.executor.extraJavaOptions=-Djavax.net.ssl.trustStore=cacerts" in argv
