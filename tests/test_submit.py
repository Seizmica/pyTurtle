"""How submit.sh submits a job: client mode, and the optional run date.

spark-submit, zip and the driver's python are replaced by stubs, so this needs
bash but no Spark.
"""

import os
import shutil
import stat
import subprocess
import sys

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
            'echo "SPARK_MASTER=$SPARK_MASTER"\n'
            'echo "API_KEY=${API_KEY-<unset>}"',
        )
        _stub(self.bin_dir / "zip", "exit 0")
        # Fake Vault: answers only when the token arrives on stdin, as curl's
        # -K config, and fails like `curl --fail` otherwise.
        _stub(
            self.bin_dir / "curl",
            'grep -q "X-Vault-Token: $EXPECT_TOKEN" || { echo "curl: (22) 403" >&2; exit 22; }\n'
            'echo "$*" > "' + str(tmp_path / "curl-args") + '"\n'
            'printf "%s" "$FAKE_VAULT_RESPONSE"',
        )
        self.curl_args = tmp_path / "curl-args"
        self.log_dir = tmp_path / "logs"

    def raw(self, *args, **env):
        merged = dict(os.environ)
        merged.update(
            SPARK_HOME=str(self.spark_home),
            PATH="{}{}{}".format(self.bin_dir, os.pathsep, os.environ["PATH"]),
            DRIVER_PYTHON="driver-python",
            LOG_DIR=str(self.log_dir),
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


def test_spark_submit_args_are_passed_before_the_job(submit):
    argv, _ = submit.submitted(
        "customer", "dev", SPARK_SUBMIT_ARGS="--jars /opt/delta.jar --conf spark.x=1"
    )

    job = argv.index("jobs/customer.py")
    assert argv[:job][-4:] == ["--jars", "/opt/delta.jar", "--conf", "spark.x=1"]


# --- API key from Vault --------------------------------------------------

RESPONSE = '{"data": {"passwod": "s3cret"}}'


def _vault(**env):
    base = {
        "DRIVER_PYTHON": sys.executable,
        "VAULT_ADDR": "https://vault.example:8200/",
        "VAULT_TOKEN": "tok-123",
        "EXPECT_TOKEN": "tok-123",
        "VAULT_SECRET_PATH": "secret/data/etl/prod",
        "FAKE_VAULT_RESPONSE": RESPONSE,
    }
    base.update(env)
    return base


def test_without_a_vault_path_no_key_is_fetched(submit):
    _, env = submit.submitted("customer", "dev")

    assert "API_KEY=<unset>" in env
    assert not submit.curl_args.exists()


def test_the_api_key_is_read_from_vault_and_exported_to_the_driver(submit):
    argv, env = submit.submitted("customer", "dev", **_vault())

    assert "API_KEY=s3cret" in env
    # Never on a command line, where `ps` would show it.
    assert not [a for a in argv if "s3cret" in a]
    curl_args = submit.curl_args.read_text(encoding="utf-8")
    assert "https://vault.example:8200/v1/secret/data/etl/prod" in curl_args
    assert "tok-123" not in curl_args


def test_the_key_field_can_be_chosen(submit):
    _, env = submit.submitted(
        "customer",
        "dev",
        **_vault(FAKE_VAULT_RESPONSE='{"data": {"token": "abc"}}', VAULT_KEY_FIELD="data.token"),
    )

    assert "API_KEY=abc" in env


@pytest.mark.parametrize(
    "env",
    [
        {"FAKE_VAULT_RESPONSE": '{"data": {}}'},
        {"FAKE_VAULT_RESPONSE": "<html>proxy error</html>"},
        {"EXPECT_TOKEN": "a-different-token"},
    ],
    ids=["missing-field", "not-json", "rejected"],
)
def test_a_failed_vault_read_stops_the_submit(submit, env):
    result = submit.raw("customer", "dev", **_vault(**env))

    assert result.returncode == 2
    assert "could not read the API key from Vault" in result.stderr
    assert "jobs/customer.py" not in result.stdout


def test_vault_settings_are_required_together(submit):
    result = submit.raw("customer", "dev", **_vault(VAULT_TOKEN=""))

    assert result.returncode != 0
    assert "VAULT_TOKEN is required" in result.stderr


# --- log file ------------------------------------------------------------


def test_output_is_also_written_to_a_log_file(submit):
    argv, _ = submit.submitted("customer", "dev", "2026-06-28")

    (log,) = submit.log_dir.glob("customer-dev-*.log")
    logged = log.read_text(encoding="utf-8").splitlines()
    # The log holds what the terminal got: here, the stub's argv.
    assert logged[: len(argv)] == argv


def test_the_job_exit_code_still_reaches_the_caller(submit):
    _stub(submit.spark_home / "bin" / "spark-submit", 'echo "failing"; exit 3')

    result = submit.raw("customer", "dev")

    assert result.returncode == 3
    (log,) = submit.log_dir.glob("customer-dev-*.log")
    assert "failing" in log.read_text(encoding="utf-8")
