#!/usr/bin/env python3
"""First-sync task checks against a complete app, real databases and its UI.

Configuration is the first delivered phase. Verification/recovery extend the
same owned fixture in subsequent IT-10 increments; no API/browser mocks.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request

import yaml

from first_sync_smoke import FirstSync, FIELDS, PIPELINE, ROOT, digest_rows


SOURCE = "it10-orders-source"
SINK = "it10-orders-target"
NAME = "it10-orders-live"
TARGET = "orders_synced"


class FirstSyncUI(FirstSync):
    def __init__(self, cli, image, out, phase):
        super().__init__(cli, image, out)
        self.phase = phase
        self.session = self.project + "-browser"
        self.browser_started = False
        self.receipt.update(format="openetl-first-sync-ui/v1", phase=phase,
                            image=image, started_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))

    def check(self, name, passed, **facts):
        try:
            super().check(name, passed, **facts)
        finally:
            self.receipt["checks"][-1]["result"] = "passed" if passed else "failed"

    def browser(self, *args, check=True):
        argv = ["playwright-cli", "-s=" + self.session, "--raw", *args]
        result = subprocess.run(argv, cwd=self.private, env=self.env,
                                capture_output=True, text=True, timeout=90)
        with self.log.open("a") as log:
            log.write(self.safe(" ".join(argv)) + " -> exit " + str(result.returncode) + "\n")
        if check and result.returncode:
            raise RuntimeError(self.safe(result.stdout + result.stderr))
        return result.stdout.strip(), result.returncode

    def ui(self, name, code, data=False):
        script = self.private / (name + ".js")
        script.write_text("async (page) => {\n" + code + "\n" +
                          ("" if data else "return true;\n") + "}")
        script.chmod(0o600)
        result, _ = self.browser("run-code", "--filename", str(script))
        if data:
            parsed = json.loads(result)
            return json.loads(parsed) if isinstance(parsed, str) else parsed
        self.check(name, result == "true")

    def http(self, method, path, body=None, expected=200):
        request = urllib.request.Request(
            self.url + "/api/v2/" + path, method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"X-API-Token": self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                code, payload = response.status, json.load(response)
        except urllib.error.HTTPError as error:
            code, payload = error.code, json.loads(error.read())
        with self.log.open("a") as log:
            log.write(method + " /api/v2/" + path + " -> " + str(code) + "\n")
        if expected is not None and code != expected:
            summary = {key: payload.get(key) for key in ("code", "error", "errors") if payload.get(key)}
            raise RuntimeError(self.safe(f"{method} {path}: {code} {summary}"))
        return code, payload

    def wait(self, description, predicate, timeout=120):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            try:
                last = predicate()
                if last:
                    return last
            except (OSError, RuntimeError) as error:
                last = self.safe(error)
            time.sleep(.5)
        raise RuntimeError(self.safe("timeout waiting for " + description + ": " + str(last)))

    def pipeline_named(self, name):
        _, body = self.http("GET", "pipelines")
        return next((row for row in body["pipelines"] if row["name"] == name), None)

    def draft(self):
        return self.ui("read-private-wizard-draft", "return JSON.stringify(JSON.parse(await page.evaluate(() => localStorage.getItem('etl_wizard_draft_v1'))));", data=True)

    def wizard_spec(self):
        draft = self.draft()
        return yaml.safe_load(draft["yamlText"])

    def spec_file(self, name, spec):
        serialized = yaml.safe_dump(spec, sort_keys=False)
        if any(secret in serialized for secret in self.secrets):
            raise RuntimeError("cannot export a spec containing a fixture credential")
        (self.out / (name + ".yaml")).write_text(serialized)

    def apply_yaml(self, spec, label):
        text = yaml.safe_dump(spec, sort_keys=False)
        self.ui(label, "await page.getByTestId('wizard-step-safety').click();\n"
                "if (!(await page.getByTestId('wizard-yaml').isVisible())) await page.getByRole('button',{name:'Advanced checks & YAML',exact:true}).click();\n"
                "await page.getByTestId('wizard-yaml').fill(" + json.dumps(text) + ");\n"
                "await page.getByRole('button',{name:'Apply YAML to form',exact:true}).click();")

    def validate(self, name, spec, valid, issue_text=None):
        _, result = self.http("POST", "specs/validate", {"spec": spec}, expected=200 if valid else 400)
        if any(secret in json.dumps(result) for secret in self.secrets):
            raise RuntimeError("preflight response exposed a resolved fixture credential")
        issues = [*result.get("issues", []), *result.get("field_issues", []),
                  *result.get("preflight", {}).get("issues", []),
                  *result.get("preflight", {}).get("field_issues", [])]
        self.check(name, result.get("valid") is valid and
                   (issue_text is None or issue_text.lower() in json.dumps(issues).lower()),
                   valid=result.get("valid"),
                   issues=[{"field": issue.get("field"), "check": issue.get("check"),
                            "level": issue.get("level")} for issue in issues])
        return result

    def visible_rows(self, table):
        query = ("SELECT " + ",".join(FIELDS[:-1]) + ",toString(updated_at) AS updated_at "
                 "FROM dzh3136_go." + table + " FINAL WHERE _is_deleted=0 "
                 "ORDER BY id SETTINGS optimize_move_to_prewhere=0 FORMAT JSONEachRow")
        result = self.target(query, check=False)
        return self.normalize(result.stdout) if result.returncode == 0 else None

    def match_table(self, table, label):
        expected = self.source_rows()
        rows = self.wait(label, lambda: (current if current == expected else None)
                         if (current := self.visible_rows(table)) is not None else None)
        self.check(label, rows == expected, rows=len(rows),
                   source_sha256=digest_rows(expected), target_sha256=digest_rows(rows))

    def setup_catalog(self):
        self.http("POST", "connections", {
            "name": SOURCE, "kind": "source", "type": "mysql_snapshot_cdc",
            "config": {"host": "mysql", "port": 3306, "user": "etl",
                       "password": self.source_password, "database": "dzh3136_go"}})
        self.http("POST", "connections", {
            "name": SINK, "kind": "sink", "type": "clickhouse",
            "config": {"host": "clickhouse", "port": 8123, "protocol": "http",
                       "user": "default", "password": self.ch_password, "database": "dzh3136_go"}})
        self.source("CREATE TABLE dzh3136_go.orders_named_key LIKE dzh3136_go.orders; "
                    "ALTER TABLE dzh3136_go.orders_named_key CHANGE COLUMN id order_no BIGINT NOT NULL; "
                    "INSERT INTO dzh3136_go.orders_named_key SELECT * FROM dzh3136_go.orders; "
                    "CREATE TABLE dzh3136_go.orders_without_key AS SELECT * FROM dzh3136_go.orders;")

    def verify_config(self):
        self.setup_catalog()
        self.browser_started = True
        self.browser("open", self.url + "/#/settings")
        self.browser("localstorage-set", "etl_lang", "en")
        self.browser("reload")
        self.ui("actual_ui_token_login", "await page.getByTestId('settings-token-input').fill(" + json.dumps(self.token) + ");\n"
                "await page.getByTestId('settings-remember-token').check();\n"
                "await page.getByRole('button',{name:'Save Token',exact:true}).click();\n"
                "await page.goto(" + json.dumps(self.url + "/#/pipelines/new?step=scenario") + ");\n"
                "await page.getByTestId('wizard-pipeline-name').waitFor();")
        self.ui("default_single_table_full_cdc_path", "await page.getByTestId('wizard-pipeline-name').fill('" + NAME + "');\n"
                "await page.getByTestId('wizard-step-source').click();\n"
                "if (await page.getByTestId('wizard-source-type').inputValue() !== 'mysql_snapshot_cdc') throw new Error('not full+CDC default');\n"
                "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
                "await page.getByTestId('source-intro-table').waitFor();\n"
                "await page.getByTestId('source-intro-table').selectOption('orders_named_key');")
        selected = self.wizard_spec()
        self.spec_file("named-key-from-introspection", selected)
        self.check("actual_named_primary_key_map_and_target_key", selected["source"]["config"].get("tables") == ["orders_named_key"] and
                   selected["source"]["config"].get("pk_columns", {}).get("orders_named_key") == "order_no" and
                   selected["sink"]["config"].get("pk_columns") == ["order_no"],
                   source_tables=selected["source"]["config"].get("tables"),
                   source_key_map=selected["source"]["config"].get("pk_columns"),
                   target_keys=selected["sink"]["config"].get("pk_columns"))
        self.ui("keyless_table_has_clear_remediation", "await page.getByTestId('source-intro-table').selectOption('orders_without_key');\n"
                "await page.getByTestId('wizard-source-no-primary-key').waitFor();")
        keyless = self.wizard_spec()
        # Use the real target catalog to avoid unrelated inline-credential errors.
        keyless["sink"] = {"type": "clickhouse", "connection": SINK,
                           "config": {"table": "keyless_target", "pk_columns": [], "auto_create": True}}
        self.validate("keyless_default_cannot_claim_replay_safe_sync", keyless, False, "primary")
        self.ui("select_real_orders_and_clickhouse_connections", "await page.getByTestId('source-intro-table').selectOption('orders');\n"
                "await page.getByTestId('wizard-step-sink').click();\n"
                "if (await page.getByTestId('wizard-sink-type').inputValue() !== 'clickhouse') throw new Error('not ClickHouse default');\n"
                "await page.getByTestId('wizard-sink-connection').selectOption('" + SINK + "');\n"
                "await page.getByTestId('sink-context').waitFor();\n"
                "await page.locator('[data-field-path=\"sink.config.table\"] input').fill('" + TARGET + "');\n"
                "await page.getByTestId('wizard-step-transform').click();\n"
                "if (!(await page.getByTestId('wizard-first-transform-scope').innerText()).includes('No sample JSON')) throw new Error('sample JSON still required');")
        self.default_spec = self.wizard_spec()
        self.check("default_empty_transforms_and_real_reference_spec", self.default_spec["transforms"] == [] and
                   self.default_spec["source"].get("connection") == SOURCE and
                   self.default_spec["sink"].get("connection") == SINK and
                   self.default_spec["source"]["config"]["tables"] == ["orders"])
        self.spec_file("wizard-default", self.default_spec)
        result = self.validate("actual_default_spec_preflight", self.default_spec, True)
        preview = "\n".join(result.get("preflight", {}).get("ddl_preview", {}).get("statements", []))
        self.check("preview_exposes_keys_versions_deletes_and_nullable_note", "Nullable(String)" in preview and
                   "ReplacingMergeTree" in preview and "_version" in preview and "_is_deleted" in preview,
                   ddl_preview=preview)
        self.ui("default_create_and_start_without_json_yaml_input", "await page.getByTestId('wizard-step-safety').click();\n"
                "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-preflight-result').waitFor();\n"
                "await page.getByTestId('wizard-step-confirm').click();\n"
                "await page.getByTestId('wizard-create-start').click();")
        pipeline = self.wait("created running pipeline", lambda: row if (row := self.pipeline_named(NAME)) and row.get("status") == "running" else None)
        self.pipeline_id = pipeline["id"]
        self.receipt["pipeline_id"] = self.pipeline_id
        self.match_table(TARGET, "wizard_started_pipeline_delivers_all_100_rows")
        self.verify_roundtrip()
        self.verify_negative_preflight()

    def verify_roundtrip(self):
        spec = copy.deepcopy(self.default_spec)
        spec["name"] = "it10-roundtrip"
        spec["source"]["config"].update(limit=777, server_id=12007)
        spec["sink"]["config"].update(table="orders_roundtrip", pk_columns=["id"])
        spec.update(batch_size=317, checkpoint_interval_sec=3, schedule={"type": "streaming"}, tags=["owned-roundtrip"],
                    retry={"max_attempts": 5, "initial_interval_ms": 125, "max_interval_ms": 1500},
                    backpressure_buffer=231, dlq={"enable": True},
                    restart_policy={"mode": "on_failure", "max_restarts": 2, "initial_delay_ms": 1000,
                                    "max_delay_ms": 10000, "backoff_multiplier": 2})
        spec["transforms"] = [{"type": "filter", "config": {"expression": "id > 0"}}]
        self.browser("goto", self.url + "/#/pipelines/new?step=safety")
        self.apply_yaml(spec, "apply_existing_advanced_yaml")
        actual = self.wizard_spec()
        self.check("advanced_yaml_keeps_schedule_retry_restart_transforms_and_refs", all(actual.get(key) == spec[key] for key in
                   ("source", "sink", "schedule", "batch_size", "checkpoint_interval_sec", "retry", "backpressure_buffer", "restart_policy", "tags", "transforms")))
        self.browser("reload")
        self.ui("draft_refresh_restores_same_connection_metadata", "await page.getByTestId('wizard-step-source').click();\n"
                "await page.getByTestId('source-context').waitFor();\n"
                "await page.getByTestId('wizard-step-sink').click();\n"
                "await page.getByTestId('sink-context').waitFor();")
        restored = self.wizard_spec()
        self.check("advanced_draft_values_survive_refresh", all(restored.get(key) == spec[key] for key in
                   ("source", "sink", "schedule", "batch_size", "checkpoint_interval_sec", "retry", "backpressure_buffer", "restart_policy", "tags", "transforms")))
        self.ui("reselect_connection_keeps_user_runtime_values", "await page.getByTestId('wizard-step-source').click();\n"
                "await page.getByTestId('wizard-source-connection').selectOption('');\n"
                "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
                "await page.getByTestId('source-context').waitFor();")
        reselected = self.wizard_spec()
        self.check("runtime_recommendations_do_not_replace_restored_edits", reselected["batch_size"] == 317 and reselected["checkpoint_interval_sec"] == 3)
        self.ui("edited_target_key_not_overwritten_by_table_selection", "await page.getByTestId('wizard-step-source').click();\n"
                "await page.getByTestId('source-intro-table').selectOption('orders_named_key');")
        changed = self.wizard_spec()
        self.check("explicit_target_keys_retained", changed["sink"]["config"]["pk_columns"] == ["id"])
        self.apply_yaml(spec, "restore_roundtrip_spec")
        self.spec_file("wizard-roundtrip", self.wizard_spec())
        self.ui("transforms_are_kept_with_scope_explanation", "await page.getByTestId('wizard-step-transform').click();\n"
                "if (!(await page.getByTestId('wizard-first-transform-scope').innerText()).includes('transforms are retained')) throw new Error('missing scope explanation');")
        self.validate("advanced_roundtrip_spec_is_actually_valid", spec, True)
        _, created = self.http("POST", "pipelines", {"spec": spec})
        roundtrip_id = created["id"]
        _, fetched = self.http("GET", "pipelines/" + roundtrip_id + "/spec")
        stored = fetched["spec"]
        ref = lambda endpoint: endpoint.get("connection_ref") or endpoint.get("connection")
        self.check("advanced_spec_api_roundtrip_preserves_edited_fields", all(stored.get(key) == spec[key] for key in
                   ("schedule", "batch_size", "checkpoint_interval_sec", "retry", "backpressure_buffer", "restart_policy", "tags", "transforms")) and
                   ref(stored["source"]) == SOURCE and ref(stored["sink"]) == SINK and
                   stored["source"]["config"]["limit"] == 777 and stored["source"]["config"]["server_id"] == 12007 and
                   stored["sink"]["config"]["table"] == "orders_roundtrip")
        self.http("POST", "pipelines/" + roundtrip_id + "/start")
        self.match_table("orders_roundtrip", "advanced_pipeline_delivers_all_100_rows")
        self.http("POST", "pipelines/" + roundtrip_id + "/stop")
        # A separate inline-credential draft proves retained specBase is scrubbed.
        secret_spec = copy.deepcopy(spec)
        secret_spec["source"].pop("connection", None)
        secret_spec["source"]["config"].update(host="mysql", port=3306, user="etl", password=self.source_password, database="dzh3136_go")
        self.apply_yaml(secret_spec, "inline_credential_yaml_applied_privately")
        draft = json.dumps(self.draft())
        self.check("retained_draft_never_contains_inline_credential", self.source_password not in draft and "__secret_omitted__" in draft)
        # Keep the main running task and return to its authoritative spec.
        self.browser("localstorage-delete", "etl_wizard_draft_v1")

    def verify_negative_preflight(self):
        not_nullable = copy.deepcopy(self.default_spec)
        not_nullable["sink"]["config"]["table"] = "orders_nonnullable"
        self.target("CREATE TABLE dzh3136_go.orders_nonnullable (id Int64, revision Int32, amount_cents Int64, note String, updated_at DateTime64(3), _version UInt64, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY id")
        self.validate("existing_target_cannot_silently_drop_source_nullability", not_nullable, False, "NULL")
        legacy = copy.deepcopy(self.default_spec)
        legacy["sink"]["config"]["table"] = "orders_legacy"
        self.target("CREATE TABLE dzh3136_go.orders_legacy (id Int64, revision Int32, amount_cents Int64, note Nullable(String), updated_at DateTime64(3)) ENGINE=MergeTree ORDER BY id")
        self.validate("legacy_target_engine_rejected_before_start", legacy, False, "ReplacingMergeTree")
        missing_column = copy.deepcopy(self.default_spec)
        missing_column["sink"]["config"]["table"] = "orders_bad_schema"
        self.target("CREATE TABLE dzh3136_go.orders_bad_schema (id Int64, _version UInt64, _is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY id")
        self.validate("target_missing_columns_are_actionable", missing_column, False, "missing")
        restricted_password = self.source_password + "-restricted"
        self.secrets.append(restricted_password)
        self.source("CREATE USER 'first_sync_restricted'@'%' IDENTIFIED BY '" + restricted_password + "'; "
                    "GRANT SELECT ON dzh3136_go.* TO 'first_sync_restricted'@'%';")
        restricted = copy.deepcopy(self.default_spec)
        restricted["source"].pop("connection", None)
        restricted["source"]["config"].update(host="mysql", port=3306, database="dzh3136_go", user="first_sync_restricted", password=restricted_password)
        self.validate("missing_snapshot_cdc_permissions_reported", restricted, False, "grant")
        self.http("POST", "connections", {"name": "it10-unreachable-target", "kind": "sink", "type": "clickhouse",
                  "config": {"host": "clickhouse", "port": 1, "protocol": "http", "user": "default",
                             "password": self.ch_password, "database": "dzh3136_go"}})
        unavailable = copy.deepcopy(self.default_spec)
        unavailable["name"] = "it10-start-failed"
        unavailable["sink"]["connection"] = "it10-unreachable-target"
        unavailable["sink"]["config"]["table"] = "orders_start_failed"
        self.validate("sink_outage_is_an_explicit_warning", unavailable, True, "connect")
        self.browser("goto", self.url + "/#/pipelines/new?step=safety")
        self.apply_yaml(unavailable, "configure_unavailable_sink")
        self.ui("ui_reports_creation_and_start_failure_separately", "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-preflight-result').waitFor();\n"
                "await page.getByTestId('wizard-step-confirm').click();\n"
                "await page.getByTestId('wizard-start-despite-warning').locator('input').check();\n"
                "await page.getByTestId('wizard-create-start').click();\n"
                "await page.getByText('Pipeline created, but start failed', {exact:false}).first().waitFor();")
        failed = self.wait("created failed task", lambda: row if (row := self.pipeline_named("it10-start-failed")) and row.get("status") == "failed" else None)
        self.check("start_failure_does_not_lose_created_pipeline", bool(failed.get("id")), status=failed.get("status"))
        self.browser("localstorage-set", "etl_lang", "zh")
        self.browser("reload")
        self.browser("goto", self.url + "/#/pipelines/new?step=source")
        self.ui("chinese_primary_key_remediation_uses_real_schema", "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
                "await page.getByTestId('source-intro-table').selectOption('orders_without_key');\n"
                "if (!(await page.getByTestId('wizard-source-no-primary-key').innerText()).includes('该表未声明主键')) throw new Error('missing Chinese schema remediation');")

    def run(self):
        if self.phase != "config":
            raise RuntimeError("verification/recovery phase has not been delivered yet")
        self.prepare()
        self.receipt["image_id"] = self.receipt["image_config_digest"]
        self.started = True
        self.compose("up", "-d")
        self.wait_ready()
        self.receipt["dependencies"] = {
            "mysql_version": self.source("SELECT VERSION()").stdout.strip(),
            "clickhouse_version": self.target("SELECT version()").stdout.strip(),
        }
        self.receipt["source_fixture_sha256"] = hashlib.sha256(
            (ROOT / "testdata/first-sync/mysql/01-init.sql").read_bytes()).hexdigest()
        self.wait_rows(self.source_rows(), "actual_initial_snapshot")
        executable = self.private / "complete-app-main"
        self.command([self.cli, "cp", self.project + "-etl:/app/main", str(executable)])
        self.receipt["executable_sha256"] = hashlib.sha256(executable.read_bytes()).hexdigest()
        self.verify_config()
        self.receipt["result"] = "passed"

    def close(self):
        if self.browser_started:
            try:
                _, code = self.browser("close", check=False)
                if code:
                    self.receipt["result"] = "failed"
                    self.receipt["browser_cleanup_failed"] = True
            except Exception as error:
                self.receipt["result"] = "failed"
                self.receipt["browser_cleanup_error"] = self.safe(error)
        self.receipt["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        super().close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--phase", choices=("config", "verification", "recovery", "all"), default="config")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = FirstSyncUI(args.cli, args.image, args.out, args.phase)
    try:
        probe.run()
    except Exception as error:
        probe.receipt["result"] = "failed"
        probe.receipt["error"] = probe.safe(error)
        print("ERROR " + probe.safe(error), flush=True)
        if probe.browser_started:
            try:
                snapshot, _ = probe.browser("snapshot", check=False)
                (args.out / "failure-snapshot.yaml").write_text(probe.safe(snapshot))
            except Exception:
                pass
    finally:
        probe.close()
    return 0 if probe.receipt.get("result") == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
