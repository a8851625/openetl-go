"""Harness regression only: model MySQL's socket-only bootstrap and final TCP service."""
import unittest
from unittest.mock import patch

from recovery_verification_ui_e2e import RecoveryVerificationProbe


class PipelineSetupReached(Exception):
    pass


class BootstrapMySQL:
    def __init__(self, **phases):
        self.phases = phases
        self.sql = []
        self.fail_sql = False

    def __call__(self, *args, **kwargs):
        if args[0] == "run":
            return "fixture-container"
        if args[0] != "exec" or args[2] != "mysql":
            raise AssertionError("unexpected fixture operation")
        service, statement = args[1], args[-1]
        phase = self.phases[service]
        if phase == "bootstrap":
            if "--protocol=TCP" in args and "-h127.0.0.1" in args:
                self.phases[service] = "final"
                raise RuntimeError("ERROR 2003: final TCP server not started")
            self.phases[service] = "shutdown"
            return "1"  # The old socket readiness falsely succeeds here.
        if phase == "shutdown":
            raise RuntimeError("ERROR 2002: bootstrap socket disappeared")
        self.sql.append((service, statement))
        if self.fail_sql:
            raise RuntimeError("fixture SQL failed")
        return "1" if statement == "SELECT 1;" else "fixture-rows"


class FixtureReadinessTest(unittest.TestCase):
    def probe(self):
        probe = object.__new__(RecoveryVerificationProbe)
        probe.prefix = "fixture"
        probe.network = "fixture-network"
        probe.mysql = "fixture-target"
        probe.source_mysql = "fixture-source"
        return probe

    @patch("health_ui_e2e.time.sleep")
    def test_source_bootstrap_cannot_admit_table_setup(self, _sleep):
        probe = self.probe()
        service = BootstrapMySQL(**{"fixture-source": "bootstrap", "fixture-target": "final"})
        probe.container = service

        def api(method, path, body):
            self.assertEqual((method, path), ("POST", "/api/v2/connections"))
            raise PipelineSetupReached()

        probe.api = api
        with self.assertRaises(PipelineSetupReached):
            probe.verify()
        self.assertEqual(service.phases[probe.source_mysql], "final")
        self.assertEqual(service.sql[0], (probe.source_mysql, "SELECT 1;"))
        self.assertIn("CREATE TABLE recovery_verify_source", service.sql[1][1])
        self.assertIn("CREATE TABLE recovery_verify_target", service.sql[2][1])

    @patch("health_ui_e2e.time.sleep")
    def test_target_wait_and_comparison_use_final_service(self, _sleep):
        probe = self.probe()
        service = BootstrapMySQL(**{"fixture-target": "bootstrap"})
        probe.container = service
        probe.wait("target SQL", lambda: probe.mysql_sql("SELECT 1;"), timeout=1)
        self.assertEqual(service.phases[probe.mysql], "final")
        self.assertEqual(probe.target_rows(), "fixture-rows")
        self.assertEqual(probe.target_provenance(), "fixture-rows")
        self.assertEqual(len(service.sql), 3)
        self.assertIn("id,version,value", service.sql[1][1])
        self.assertIn("id,_source_database,_source_table", service.sql[2][1])

    def test_sql_failure_propagates_without_retry(self):
        probe = self.probe()
        service = BootstrapMySQL(**{"fixture-source": "final", "fixture-target": "final"})
        service.fail_sql = True
        probe.container = service
        for query in (lambda: probe.source_sql("CREATE TABLE failed(id INT);"),
                      lambda: probe.mysql_sql("SELECT 1;"), probe.target_rows, probe.target_provenance):
            before = len(service.sql)
            with self.assertRaisesRegex(RuntimeError, "fixture SQL failed"):
                query()
            self.assertEqual(len(service.sql), before + 1)

    @patch("health_ui_e2e.time.sleep")
    @patch("health_ui_e2e.time.monotonic", side_effect=[0, 0, 2])
    def test_readiness_timeout_retains_authentication_failure(self, _clock, _sleep):
        probe = self.probe()
        calls = []

        def denied(*args, **kwargs):
            calls.append(args)
            raise RuntimeError("ERROR 1045: access denied")

        probe.container = denied
        with self.assertRaisesRegex(RuntimeError, "timeout waiting for source SQL: ERROR 1045"):
            probe.wait("source SQL", lambda: probe.source_sql("SELECT 1;"), timeout=1)
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
