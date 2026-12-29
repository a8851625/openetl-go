import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from wait_pipeline_running import RuntimeCloseFailed, wait_running


class RecoveryTest(unittest.TestCase):
    def run_server(self, states, starts):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def respond(self, method, responses):
                requests.append((method, self.path))
                code, body = responses.pop(0) if len(responses) > 1 else responses[0]
                self.send_response(code)
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())

            def do_GET(self):
                self.respond('GET', [(200, {})] if self.path == '/api/v2/health' else states)

            def do_POST(self):
                self.respond('POST', starts)

        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return f'http://127.0.0.1:{server.server_port}', requests

    def test_stopping_then_restart_then_observe_running(self):
        url, requests = self.run_server(
            [(200, {'status': s}) for s in ('failed', 'stopped', 'running')],
            [(409, {'code': 'pipeline_stopping'}), (200, {'status': 'running'})])
        wait_running(url, 'target', timeout=2, interval=0)
        self.assertEqual([r[0] for r in requests], ['GET', 'POST', 'GET', 'POST', 'GET'])
        self.assertTrue(all(r[1].startswith('/api/v2/pipelines/target') for r in requests))

    def test_running_does_not_restart(self):
        url, requests = self.run_server([(200, {'status': 'running'})], [])
        wait_running(url, 'target', interval=0)
        self.assertEqual(requests, [('GET', '/api/v2/pipelines/target')])

    def test_other_start_errors_fail(self):
        for code, body in [(409, {'code': 'restore_failed'}),
                           (422, {'code': 'checkpoint.invalid'}),
                           (500, {'error': 'storage failure'})]:
            with self.subTest(code=code):
                url, requests = self.run_server([(200, {'status': 'failed'})], [(code, body)])
                with self.assertRaises(RuntimeError):
                    wait_running(url, 'target', interval=0)
                self.assertEqual(len(requests), 2)

    def test_stopping_timeout_is_failure(self):
        url, _ = self.run_server([(200, {'status': 'stopped'})],
                                 [(409, {'code': 'pipeline_stopping'})])
        with self.assertRaises(TimeoutError):
            wait_running(url, 'target', timeout=0.05, interval=0.05)

    def test_runtime_close_failure_requires_process_restart_without_start(self):
        url, requests = self.run_server(
            [(200, {'status': 'failed', 'stats': {'last_error_code': 'runtime_close_failed'}})], [])
        with self.assertRaisesRegex(RuntimeCloseFailed, 'retain checkpoint and DLQ'):
            wait_running(url, 'target', interval=0)
        self.assertEqual(requests, [('GET', '/api/v2/pipelines/target')])

    def test_cli_distinguishes_process_restart_from_other_failures(self):
        for error_code, expected in [('runtime_close_failed', 3), ('drain_checkpoint_blocked', 1)]:
            with self.subTest(error_code=error_code):
                url, requests = self.run_server(
                    [(200, {'status': 'failed', 'stats': {'last_error_code': error_code}})],
                    [(409, {'code': 'pipeline_stopping'})])
                result = subprocess.run([sys.executable, str(Path(__file__).with_name('wait_pipeline_running.py')),
                                         url, 'target', '--timeout', '0.05'], capture_output=True, text=True)
                self.assertEqual(result.returncode, expected, result.stderr)
                if expected == 3:
                    self.assertIn('requires process restart', result.stderr)
                    self.assertEqual(requests, [('GET', '/api/v2/pipelines/target')])
                else:
                    self.assertIn('TimeoutError', result.stderr)
                    self.assertEqual([r[0] for r in requests], ['GET', 'POST'])

    def test_unexpected_state_fails(self):
        url, requests = self.run_server([(200, {'status': 'paused'})], [])
        with self.assertRaises(RuntimeError):
            wait_running(url, 'target', interval=0)
        self.assertEqual(len(requests), 1)

    def test_debezium_shell_restarts_only_the_original_container_once(self):
        # Execute the actual shell functions with real HTTP and Python CLI.
        # Only the container transport is a stand-in; this does not certify E2E.
        root = Path(__file__).resolve().parents[1]
        script = (root / 'hack/e2e-debezium-mysql.sh').read_text()
        functions = []
        for name in ('wait_http', 'resume_after_broker_restart'):
            start = script.index(name + '() {')
            end = script.index('\n}', start) + 2
            functions.append(script[start:end])
        failed = {'status': 'failed', 'stats': {'last_error_code': 'runtime_close_failed'}}
        scenarios = [
            ('already-running', [{'status': 'running'}], [], 0, False, 0),
            ('process-recovery', [failed, {'status': 'running'}], [], 0, True, 0),
            ('second-close-failure', [failed], [], 3, True, 0),
            ('other-error', [{'status': 'failed'}], [(422, {'code': 'checkpoint.invalid'})], 1, False, 0),
            ('restart-fails', [failed], [], 7, True, 7),
        ]
        for name, states, starts, expected, restarted, restart_exit in scenarios:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as folder:
                url, requests = self.run_server([(200, state) for state in states], starts)
                cli = Path(folder) / 'container cli'
                cli.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$RESTART_TRACE"\nexit "$RESTART_EXIT"\n')
                cli.chmod(0o755)
                trace = Path(folder) / 'restart.txt'
                env = dict(os.environ, ROOT_DIR=str(root), CONTAINER_CLI=str(cli),
                           APP_CONTAINER='original-app', RECOVERY_URL=url,
                           RESTART_TRACE=str(trace), RESTART_EXIT=str(restart_exit))
                result = subprocess.run(['sh', '-eu', '-c', '\n'.join(functions) +
                                         '\nresume_after_broker_restart "$RECOVERY_URL" target'],
                                        env=env, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                self.assertEqual(trace.exists(), restarted)
                if restarted:
                    self.assertEqual(trace.read_text().splitlines(), ['restart', 'original-app'])
                self.assertFalse(any(path.endswith('/stop') or '/checkpoint/' in path for _, path in requests))
                if name == 'process-recovery':
                    self.assertEqual([path for _, path in requests],
                                     ['/api/v2/pipelines/target', '/api/v2/health', '/api/v2/pipelines/target'])


if __name__ == '__main__':
    unittest.main()
