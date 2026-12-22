import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

from wait_pipeline_running import wait_running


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
                self.respond('GET', states)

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

    def test_unexpected_state_fails(self):
        url, requests = self.run_server([(200, {'status': 'paused'})], [])
        with self.assertRaises(RuntimeError):
            wait_running(url, 'target', interval=0)
        self.assertEqual(len(requests), 1)


if __name__ == '__main__':
    unittest.main()
