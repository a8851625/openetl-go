"""Regression fixtures; these tests do not certify a real SQL backend."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("readiness", ROOT / "hack/container-readiness.py")
readiness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(readiness)


class ProbeClock:
    """Drive deadline transitions without depending on process scheduling."""
    def __init__(self):
        self.now = 0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class SQLReadinessTests(unittest.TestCase):
    def test_empty_and_wrong_database_results_do_not_admit_fixture(self):
        with tempfile.TemporaryDirectory() as folder:
            counter = Path(folder) / "count"
            script = ("from pathlib import Path; import sys; "
                      "p=Path(sys.argv[1]); n=int(p.read_text()) if p.exists() else 0; "
                      "p.write_text(str(n+1)); "
                      "print(['', 'other_database\\t1', 'openetl_backup\\t1'][min(n,2)])")
            readiness.wait_sql([sys.executable, "-c", script, str(counter)],
                               "openetl_backup\t1", 5, .01)
            self.assertEqual(counter.read_text(), "3")

    def test_authentication_failure_remains_visible(self):
        command = [sys.executable, "-c", "import sys; print('ERROR 1045: access denied', file=sys.stderr); sys.exit(7)"]
        # Obtain a real completed authentication failure, then deterministically
        # exhaust the remaining budget with an incomplete probe (the CI race).
        failure = subprocess.run(command, capture_output=True, text=True, timeout=10)
        self.assertEqual(failure.returncode, 7)
        for output in (None, b"ERROR 1045: access denied\n"):
            with self.subTest(timeout_stderr=output):
                clock = ProbeClock()

                def probe(*args, **kwargs):
                    if clock.now == 0:
                        clock.sleep(.1)
                        return failure
                    self.assertGreater(kwargs["timeout"], 0)
                    self.assertLessEqual(kwargs["timeout"], 1 - clock.now)
                    clock.sleep(kwargs["timeout"])
                    raise subprocess.TimeoutExpired(command, kwargs["timeout"], stderr=output)

                with mock.patch.object(readiness.time, "monotonic", clock.monotonic), \
                     mock.patch.object(readiness.time, "sleep", clock.sleep), \
                     mock.patch.object(readiness.subprocess, "run", side_effect=probe) as run:
                    with self.assertRaisesRegex(RuntimeError, "exit 7.*ERROR 1045") as raised:
                        readiness.wait_sql(command, "openetl_backup\t1", 1, .1)
                self.assertIn("SQL probe timed out", str(raised.exception))
                self.assertEqual(run.call_count, 2)

    def test_blocked_exec_is_bounded_and_retains_output(self):
        clock = ProbeClock()
        command = ["sql-probe"]

        def probe(*args, **kwargs):
            clock.sleep(kwargs["timeout"])
            raise subprocess.TimeoutExpired(command, kwargs["timeout"], output=b"connection refused\n")

        with mock.patch.object(readiness.time, "monotonic", clock.monotonic), \
             mock.patch.object(readiness.time, "sleep", clock.sleep), \
             mock.patch.object(readiness.subprocess, "run", side_effect=probe):
            with self.assertRaisesRegex(RuntimeError, "probe timed out.*connection refused"):
                readiness.wait_sql(command, "openetl_backup\t1", 1, .1)

    def test_real_blocked_process_is_bounded(self):
        started = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "probe timed out"):
            readiness.wait_sql([sys.executable, "-c", "import time; time.sleep(30)"],
                               "openetl_backup\t1", .3, .01)
        self.assertLess(time.monotonic() - started, 3)

    def test_no_probe_starts_after_deadline(self):
        with mock.patch.object(readiness.time, "monotonic", side_effect=[0, 1]), \
             mock.patch.object(readiness.subprocess, "run") as run:
            with self.assertRaisesRegex(RuntimeError, "no SQL probe completed"):
                readiness.wait_sql(["sql-probe"], "openetl_backup\t1", 1)
        run.assert_not_called()

    def test_later_valid_result_recovers_from_authentication_failure(self):
        clock = ProbeClock()
        command = ["sql-probe"]
        results = [subprocess.CompletedProcess(command, 7, "", "authentication rejected"),
                   subprocess.CompletedProcess(command, 0, "openetl_backup\t1\n", "")]
        with mock.patch.object(readiness.time, "monotonic", clock.monotonic), \
             mock.patch.object(readiness.time, "sleep", clock.sleep), \
             mock.patch.object(readiness.subprocess, "run", side_effect=results) as run:
            readiness.wait_sql(command, "openetl_backup\t1", 1, .1)
        self.assertEqual(run.call_count, 2)

    def test_drill_timeout_preserves_error_and_runs_cleanup(self):
        for backend in ("mysql", "postgres"):
            with self.subTest(backend=backend), tempfile.TemporaryDirectory() as folder:
                cli = Path(folder) / "fixture-cli"
                calls = Path(folder) / "calls"
                cli.write_text("#!/bin/sh\n"
                               'echo "$*" >> "$FIXTURE_CALLS"\n'
                               'case "$1" in\n'
                               'run) echo owned-fixture ;;\n'
                               'port) echo 127.0.0.1:12345 ;;\n'
                               'exec) echo "authentication rejected" >&2; exit 7 ;;\n'
                               'rm) echo "cleanup denied" >&2; exit 125 ;;\n'
                               'esac\n')
                cli.chmod(0o700)
                env = dict(os.environ, CONTAINER_CLI=str(cli), FIXTURE_CALLS=str(calls),
                           BACKUP_READY_TIMEOUT="1")
                result = subprocess.run(["bash", "hack/backup-restore-e2e.sh", backend],
                                        cwd=ROOT, env=env, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 1)
                self.assertIn("exit 7", result.stderr)
                self.assertIn("authentication rejected", result.stderr)
                self.assertIn("cleanup failed (original exit 1)", result.stderr)
                self.assertIn("rm -f owned-fixture", calls.read_text())
                self.assertNotIn("PASS", result.stdout)
                commands = calls.read_text()
                self.assertIn("-h127.0.0.1", commands)
                self.assertIn("openetl_backup", commands)
                self.assertIn("SELECT", commands)
                self.assertNotIn("pg_isready", commands)


if __name__ == "__main__":
    unittest.main()
