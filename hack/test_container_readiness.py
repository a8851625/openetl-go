"""Regression fixtures; these tests do not certify a real SQL backend."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("readiness", ROOT / "hack/container-readiness.py")
readiness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(readiness)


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
        with self.assertRaisesRegex(RuntimeError, "exit 7.*ERROR 1045"):
            readiness.wait_sql(command, "openetl_backup\t1", .3, .01)

    def test_blocked_exec_is_bounded_and_retains_output(self):
        started = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "probe timed out.*connection refused"):
            readiness.wait_sql([sys.executable, "-c", "import time; print('connection refused', flush=True); time.sleep(30)"],
                               "openetl_backup\t1", .3, .01)
        self.assertLess(time.monotonic() - started, 3)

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
                           BACKUP_READY_TIMEOUT=".2")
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
