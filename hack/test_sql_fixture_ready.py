import pathlib
import os
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent


class SQLFixtureReadyTest(unittest.TestCase):
    def run_probe(self, body):
        with tempfile.TemporaryDirectory() as work:
            return subprocess.run(
                ['bash', '-c', 'source "$1/hack/sql-fixture-ready.sh"; '
                 'probe() { ' + body + '; }; '
                 'wait_sql_fixture postgres "$2" 2 0 probe', '_', str(ROOT), work],
                capture_output=True, text=True)

    def test_retries_empty_success_before_real_row(self):
        result = self.run_probe('n=${n:-0}; n=$((n+1)); if [ "$n" = 2 ]; then echo 1; fi')
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_false_health(self):
        for body in ['true', 'echo 0', 'echo 1; return 7']:
            result = self.run_probe(body)
            self.assertEqual(result.returncode, 1)
            self.assertIn('last SQL probe exit', result.stderr)

    def test_retains_final_error(self):
        result = self.run_probe('echo "authentication failed" >&2; return 9')
        self.assertEqual(result.returncode, 1)
        self.assertIn('exit 9', result.stderr)
        self.assertIn('authentication failed', result.stderr)


    def test_podman_requires_explicit_api(self):
        with tempfile.TemporaryDirectory() as work:
            cli = pathlib.Path(work) / 'podman'
            cli.write_text('#!/bin/sh\nexit 0\n')
            cli.chmod(0o700)
            env = dict(os.environ, CONTAINER_CLI=str(cli), DOCKER_HOST='')
            result = subprocess.run(['bash', str(ROOT / 'hack/e2e-local-containers.sh')],
                                    env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 2)
            self.assertIn('requires DOCKER_HOST', result.stderr)

    def test_engine_failure_keeps_exit_and_diagnostic(self):
        with tempfile.TemporaryDirectory() as work:
            cli = pathlib.Path(work) / 'docker'
            cli.write_text('#!/bin/sh\necho "engine connection refused" >&2\nexit 125\n')
            cli.chmod(0o700)
            env = dict(os.environ, CONTAINER_CLI=str(cli))
            result = subprocess.run(['bash', str(ROOT / 'hack/e2e-local-containers.sh')],
                                    env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 125)
            self.assertIn('engine connection refused', result.stderr)

if __name__ == '__main__':
    unittest.main()
