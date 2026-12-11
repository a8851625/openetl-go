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
import select
import subprocess
import time
import traceback
import urllib.error
import urllib.request
from urllib.parse import urlencode

import yaml

from first_sync_smoke import FirstSync, FIELDS, PIPELINE, ROOT, digest_rows, snapshot_cdc_position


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
        self.sqlite_client = None
        self.sqlite_lock = None
        self.clickhouse_network = None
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
        self.ui("created_task_route_uses_server_id", "await page.getByTestId('pipeline-detail-page').waitFor();\n"
                "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key') !== " + json.dumps(self.pipeline_id) + ") throw new Error('wrong created task');\n"
                "if (!page.url().includes('/pipelines/' + " + json.dumps(self.pipeline_id) + " + '/overview')) throw new Error('creation route did not retain server ID');")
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
        # A target outage is asynchronous in this runtime. Keep the real outage
        # warning above, then gate the actual start request and change the owned
        # source account password to exercise a deterministic HTTP start failure.
        from submission_ui_e2e import SubmissionUI
        repaired = copy.deepcopy(unavailable)
        repaired["sink"]["connection"] = SINK
        self.apply_yaml(repaired, "repair_target_in_same_start_failure_draft")
        self.ui("prepare_real_start_failure", "await page.getByTestId('wizard-validate').click();\n"
                "await page.getByTestId('wizard-preflight-result').waitFor();\n"
                "await page.getByTestId('wizard-step-confirm').click();")
        SubmissionUI.install_fault(self, "start-failure")
        self.ui("submit_before_real_source_access_failure", "await page.getByTestId('wizard-create-start').click();")
        SubmissionUI.gated_stage(self, "starting")
        temporary_password = self.source_password + "-start-failure"
        self.secrets.append(temporary_password)
        try:
            self.source("ALTER USER 'etl'@'%' IDENTIFIED BY '" + temporary_password + "';")
            SubmissionUI.release(self)
            SubmissionUI.wait_recovery(self)
            observed = SubmissionUI.observation(self)
            failed = self.pipeline_named("it10-start-failed")
            self.check("ui_reports_creation_and_start_failure_separately", bool(failed) and observed['creates']==[failed['id']] and observed['starts']==[failed['id']] and observed['start_codes'][0]>=400)
            self.check("start_failure_does_not_lose_created_pipeline", bool(failed.get("id")), status=failed.get("status"))
        finally:
            self.source("ALTER USER 'etl'@'%' IDENTIFIED BY '" + self.source_password + "';")
        self.ui("retry_repaired_source_on_same_created_task", "page.__fr.mode='normal'; await page.getByTestId('wizard-resume-submission').click();")
        recovered = self.wait("repaired same task running", lambda: row if (row := self.pipeline_named("it10-start-failed")) and row.get("status")=="running" else None)
        self.check("start_repair_keeps_original_id_and_one_create", recovered['id']==failed['id'] and SubmissionUI.observation(self)['creates']==[failed['id']])
        self.match_table("orders_start_failed", "repaired_start_delivers_real_rows")
        self.http("POST", "pipelines/"+failed['id']+"/stop")
        self.ui("clear_owned_response_routes", "await page.unrouteAll({behavior:'wait'});")
        self.browser("localstorage-set", "etl_lang", "zh")
        self.browser("reload")
        self.browser("goto", self.url + "/#/pipelines/new?step=source")
        self.ui("chinese_primary_key_remediation_uses_real_schema", "await page.getByTestId('wizard-source-connection').selectOption('" + SOURCE + "');\n"
                "await page.getByTestId('source-intro-table').selectOption('orders_without_key');\n"
                "if (!(await page.getByTestId('wizard-source-no-primary-key').innerText()).includes('该表未声明主键')) throw new Error('missing Chinese schema remediation');")

    def reconcile(self, label, verdict="match", pipeline_id=None, ui=False, **options):
        pipeline_id = pipeline_id or self.pipeline_id
        if ui:
            report = self.ui(label + "-browser", "const response = page.waitForResponse(r => r.url().endsWith('/pipelines/" + pipeline_id + "/reconcile') && r.request().method() === 'POST');\n"
                             "await page.getByTestId('integrity-run').click();\n"
                             "const result = await response;\n"
                             "if (result.status() !== 200) throw new Error('reconcile failed: ' + result.status());\n"
                             "await page.getByTestId('integrity-report').waitFor();\n"
                             "return JSON.stringify(await result.json());", data=True)
        else:
            report = self.http("POST", "pipelines/" + pipeline_id + "/reconcile", {"sample_rows": 20, **options})[1]
        row = report["tables"][0]
        facts = {key: row.get(key) for key in ("source_rows", "target_rows", "source_rows_known", "target_rows_known", "source_read_mode", "target_read_mode", "digest_method", "digest_encoding", "row_digest_method", "content_compared", "comparison_scope", "bucket_key", "bucket_mismatches", "row_diffs", "detail")}
        facts.update(pipeline_id=report["pipeline_id"], verdict=report["verdict"], table_verdict=row["verdict"], started_at=report["started_at"], finished_at=report["finished_at"])
        self.receipt.setdefault("verification_reports", {})[label] = facts
        self.check(label, report["pipeline_id"] == pipeline_id and row["verdict"] == verdict and (verdict != "match" or report["verdict"] == "match"), **facts)
        return report

    def verification_fixture(self, name, table, source_table="orders", sink_connection=None):
        spec = copy.deepcopy(self.default_spec)
        spec["name"] = name
        spec["source"]["config"].update(table=source_table, tables=[source_table])
        spec["source"]["config"]["pk_columns"] = {source_table: "id"}
        spec["sink"]["config"].update(table=table, pk_columns=["id"])
        if sink_connection:
            spec["sink"].pop("connection_ref", None)
            spec["sink"]["connection"] = sink_connection
        return self.http("POST", "pipelines", {"spec": spec})[1]["id"]

    def verify_verification(self):
        url = self.url + "/#/pipelines/" + self.pipeline_id
        self.browser("localstorage-set", "etl_lang", "en")
        self.browser("reload")
        self.browser("goto", url + "/overview")
        self.ui("overview_explains_progress_and_opens_verification", "await page.getByTestId('detail-verification-entry').waitFor();\n"
                "await page.getByTestId('detail-verify-data').click();\n"
                "await page.getByTestId('integrity-not-verified').waitFor();\n"
                "if (!page.url().includes('/pipelines/" + self.pipeline_id + "/integrity')) throw new Error('verification lost task ID');")
        report = self.reconcile("actual_ui_100_current_rows_and_content_match", ui=True)
        row = report["tables"][0]
        self.check("shared_method_current_read_and_full_scope", row["source_rows"] == 100 and row["target_rows"] == 100 and
                   row["source_rows_known"] and row["target_rows_known"] and row["content_compared"] and
                   row["digest_method"] == "sha256-prefix64-sum/v1" and row["digest_encoding"] == "scalar-null-length-utf8-hex/v1" and
                   row["row_digest_method"] == "sha256/v1" and row["comparison_scope"] == "full_table_digest" and row["target_read_mode"] == "final_live_rows")
        self.ui("verification_explains_current_scope_and_method", "if (!(await page.getByTestId('integrity-verdict').innerText()).includes('Current content digests match')) throw new Error('match not explained');\n"
                "if (!(await page.getByTestId('integrity-comparison-scope').innerText()).includes('Full current table')) throw new Error('scope missing');\n"
                "if (!(await page.getByTestId('integrity-read-scope').innerText()).includes('version merge and deletion')) throw new Error('current read missing');\n"
                "await page.getByTestId('integrity-method').locator('summary').click();\n"
                "if (!(await page.getByTestId('integrity-method').innerText()).includes('sha256-prefix64-sum/v1')) throw new Error('method missing');")
        self.browser("reload")
        self.ui("refresh_keeps_id_and_requires_current_verification", "await page.getByTestId('integrity-freshness').waitFor();\n"
                "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key') !== '" + self.pipeline_id + "') throw new Error('refresh changed task');\n"
                "if (await page.getByTestId('integrity-table').count()!==1) throw new Error('saved scope lost');\n"
                "if (!(await page.getByTestId('integrity-freshness').innerText()).includes('Queries on the two sides are not a shared transaction snapshot')) throw new Error('query scope boundary missing');\n"
                "await page.getByTestId('detail-tab-overview').click();\n"
                "await page.getByTestId('detail-verify-data').click();")
        self.browser("go-back")
        self.ui("browser_back_keeps_same_task", "await page.getByTestId('detail-verification-entry').waitFor();\n"
                "if (!page.url().includes('/pipelines/" + self.pipeline_id + "/overview')) throw new Error('back lost task');")
        self.browser("go-forward")
        self.ui("browser_forward_keeps_same_task", "await page.getByTestId('integrity-freshness').waitFor();\n"
                "if (!page.url().includes('/pipelines/" + self.pipeline_id + "/integrity')) throw new Error('forward lost task');")
        self.browser("goto", self.url + "/#/pipelines/it10-unknown-pipeline/integrity")
        self.ui("unknown_route_does_not_select_another_task", "await page.getByTestId('pipeline-detail-not-found').waitFor();\n"
                "if (await page.getByTestId('integrity-run').count()) throw new Error('unknown route exposes another task');")
        self.browser("goto", url + "/integrity")
        self.ui("direct_integrity_link_resolves_same_id", "await page.getByTestId('integrity-freshness').waitFor();\n"
                "if (await page.getByTestId('pipeline-detail-page').getAttribute('data-pipeline-key') !== '" + self.pipeline_id + "') throw new Error('direct link changed task');")
        self.source("INSERT INTO dzh3136_go.orders VALUES(101,1,9900,'new order','2026-11-28 00:10:00'); "
                    "UPDATE dzh3136_go.orders SET revision=2, amount_cents=12345, note='updated', updated_at='2026-11-28 00:11:00' WHERE id=1; "
                    "DELETE FROM dzh3136_go.orders WHERE id=2;")
        self.match_table(TARGET, "actual_crud_matches_every_business_field")
        self.reconcile("crud_uses_current_rows_without_false_count_difference")
        self.http("POST", "pipelines/" + self.pipeline_id + "/stop")
        self.http("POST", "pipelines/" + self.pipeline_id + "/checkpoint/reset")
        self.http("POST", "pipelines/" + self.pipeline_id + "/start")
        self.match_table(TARGET, "actual_checkpoint_reset_replay_absorbed")
        self.reconcile("replay_does_not_count_old_versions_or_revive_deleted_rows")
        self.http("POST", "pipelines/" + self.pipeline_id + "/stop")
        # Explicit corruption is confined to this owned fixture. Product
        # reconciliation remains read-only and never issues these mutations.
        self.target("ALTER TABLE dzh3136_go." + TARGET + " UPDATE note='controlled mismatch' WHERE id=1 SETTINGS mutations_sync=2")
        difference = self.reconcile("real_content_difference_localises_business_key", verdict="content_mismatch", ui=True)
        self.check("true_value_difference_is_key_one", any(diff["key"] == "1" and diff["kind"] == "value_mismatch" for diff in difference["tables"][0].get("row_diffs", [])))
        self.target("ALTER TABLE dzh3136_go." + TARGET + " UPDATE note='updated' WHERE id=1 SETTINGS mutations_sync=2")
        self.target("ALTER TABLE dzh3136_go." + TARGET + " DELETE WHERE id=3 SETTINGS mutations_sync=2")
        missing = self.reconcile("real_missing_row_localises_business_key", verdict="count_mismatch")
        self.check("missing_key_three_and_exact_row_delta", missing["tables"][0]["row_delta"] == 1 and any(diff["key"] == "3" and diff["kind"] == "missing_in_target" for diff in missing["tables"][0].get("row_diffs", [])))
        self.http("POST", "pipelines/" + self.pipeline_id + "/checkpoint/reset")
        self.http("POST", "pipelines/" + self.pipeline_id + "/start")
        self.match_table(TARGET, "explicit_reset_repairs_owned_corruption")
        self.http("POST", "pipelines/" + self.pipeline_id + "/stop")
        self.reconcile("repaired_data_matches_same_task_again", ui=True)
        native_sink = SINK + "-native"
        self.http("POST", "connections", {"name": native_sink, "kind": "sink", "type": "clickhouse",
                  "config": {"host": "clickhouse", "port": 9000, "protocol": "native", "user": "default",
                             "password": self.ch_password, "database": "dzh3136_go"}})
        native_id = self.verification_fixture("it10-native-read-regression", TARGET, sink_connection=native_sink)
        self.reconcile("native_protocol_current_state_and_digest_regression", pipeline_id=native_id)
        self.source("CREATE TABLE dzh3136_go.orders_legacy_target LIKE dzh3136_go.orders; "
                    "INSERT INTO dzh3136_go.orders_legacy_target SELECT * FROM dzh3136_go.orders; "
                    "CREATE USER 'first_sync_legacy'@'%' IDENTIFIED BY '" + self.source_password + "'; "
                    "GRANT SELECT,INSERT,UPDATE,DELETE ON dzh3136_go.orders_legacy_target TO 'first_sync_legacy'@'%';")
        legacy_sink = SINK + "-mysql-regression"
        self.http("POST", "connections", {"name": legacy_sink, "kind": "sink", "type": "mysql",
                  "config": {"host": "mysql", "port": 3306, "user": "first_sync_legacy",
                             "password": self.source_password, "database": "dzh3136_go"}})
        legacy_spec = copy.deepcopy(self.default_spec)
        legacy_spec["name"] = "it10-mysql-read-regression"
        legacy_spec["sink"] = {"type": "mysql", "connection": legacy_sink,
                               "config": {"table": "orders_legacy_target", "batch_mode": "upsert", "pk_columns": ["id"]}}
        legacy_id = self.http("POST", "pipelines", {"spec": legacy_spec})[1]["id"]
        legacy = self.reconcile("same_mysql_family_content_regression", pipeline_id=legacy_id)
        self.check("same_family_keeps_documented_legacy_method", legacy["tables"][0]["digest_method"] == "crc32-sum/v1" and legacy["tables"][0]["content_compared"])
        count_only = self.reconcile("count_only_is_not_content_verification", deep=False)
        self.check("count_only_scope_explicit", count_only["tables"][0]["comparison_scope"] == "count_only" and not count_only["tables"][0]["content_compared"] and not count_only["tables"][0].get("source_digest"))
        self.ui("ui_count_only_result_is_not_green_content_success", "await page.getByTestId('integrity-deep').uncheck();")
        self.reconcile("actual_ui_count_only_label", ui=True)
        self.ui("ui_labels_counts_as_unverified_content", "if (!(await page.getByTestId('integrity-verdict').innerText()).includes('content unverified')) throw new Error('count-only overclaims');\n"
                "await page.getByTestId('integrity-deep').check();")
        self.source("CREATE TABLE dzh3136_go.unsupported_scalar(id BIGINT PRIMARY KEY, payload JSON)")
        self.target("CREATE TABLE dzh3136_go.unsupported_scalar(id Int64,payload Nullable(String),_version UInt64,_is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY id")
        unsupported_id = self.verification_fixture("it10-unsupported-content", "unsupported_scalar", "unsupported_scalar")
        unsupported = self.reconcile("json_content_is_explicitly_unsupported", verdict="unsupported", pipeline_id=unsupported_id)
        self.check("unsupported_empty_tables_cannot_match", unsupported["verdict"] == "unsupported" and not unsupported["tables"][0]["content_compared"])
        self.target("CREATE TABLE dzh3136_go.missing_column(id Int64,revision Int64,amount_cents Int64,note Nullable(String),updated_at DateTime64(3),_version UInt64,_is_deleted UInt8) ENGINE=ReplacingMergeTree(_version,_is_deleted) ORDER BY id")
        missing_column_id = self.verification_fixture("it10-missing-column", "missing_column")
        self.target("ALTER TABLE dzh3136_go.missing_column DROP COLUMN note")
        self.reconcile("missing_source_column_is_schema_difference", verdict="schema_mismatch", pipeline_id=missing_column_id)
        missing_table_id = self.verification_fixture("it10-missing-target", "does_not_exist")
        self.target("DROP TABLE IF EXISTS dzh3136_go.does_not_exist")
        self.reconcile("missing_target_table_is_unavailable", verdict="missing_target_table", pipeline_id=missing_table_id)
        self.reconcile("before_read_outage_current_result", ui=True)
        self.set_clickhouse_reachable(False)
        try:
            self.ui("read_outage_clears_previous_success_and_shows_error", "await page.getByTestId('integrity-run').click();\n"
                    "await page.getByTestId('integrity-error').waitFor();\n"
                    "await page.getByTestId('integrity-freshness').filter({hasText:'Current result unknown'}).waitFor();\n"
                    "if (await page.getByTestId('integrity-verdict').getAttribute('data-verdict')!=='error') throw new Error('old success shown during failed read');")
        finally:
            self.set_clickhouse_reachable(True)
        self.wait("ClickHouse returns after read outage", lambda: self.target("SELECT 1", check=False).returncode == 0)
        self.reconcile("after_read_outage_same_current_task_match", ui=True)
        self.browser("localstorage-set", "etl_lang", "zh")
        self.browser("reload")
        self.ui("chinese_unverified_scope_and_action_are_readable", "await page.getByTestId('integrity-freshness').waitFor();\n"
                "if (!(await page.getByTestId('integrity-freshness').innerText()).includes('两端查询不是同一事务快照')) throw new Error('Chinese scope missing');\n"
                "if (!(await page.getByTestId('integrity-run').innerText()).includes('开始对账')) throw new Error('Chinese action missing');")
        self.browser("localstorage-set", "etl_lang", "en")
        self.browser("reload")

    def sqlite(self, statement):
        return self.command([self.cli, "exec", "--user", "1001", self.sqlite_client,
                             "sqlite3", "/app/data/etl.db", statement]).stdout.strip()

    def set_clickhouse_reachable(self, reachable):
        # Remove only this fixture's endpoint, keeping the database process and
        # data alive. This models an actual connection outage without a broken
        # 24.3 dependency restart or queued writes in a paused server.
        container = self.project + "-clickhouse"
        if not reachable:
            if self.clickhouse_network is not None:
                raise RuntimeError("ClickHouse fixture is already unreachable")
            info = json.loads(self.command([self.cli, "inspect", container]).stdout)[0]
            networks = info["NetworkSettings"]["Networks"]
            if len(networks) != 1:
                raise RuntimeError("refusing to disconnect an unowned or unexpected network")
            expected = next(iter(networks))
            if expected not in {self.project + "-default", self.project + "_default"}:
                raise RuntimeError("refusing to disconnect an unowned or unexpected network")
            endpoint = networks[expected]
            aliases = list(dict.fromkeys((endpoint.get("Aliases") or []) + ["clickhouse", "quickstart-clickhouse", container]))
            self.clickhouse_network = {"name": expected, "ip": endpoint["IPAddress"], "aliases": aliases}
            self.command([self.cli, "network", "disconnect", expected, container])
        else:
            if self.clickhouse_network is None:
                raise RuntimeError("ClickHouse fixture has no disconnected endpoint")
            endpoint = self.clickhouse_network
            args = [self.cli, "network", "connect", "--ip", endpoint["ip"]]
            for alias in endpoint["aliases"]:
                args += ["--alias", alias]
            self.command(args + [endpoint["name"], container])
            self.clickhouse_network = None

    def start_sqlite_client(self):
        self.sqlite_client = self.project + "-sqlite"
        self.command([self.cli, "run", "-d", "--name", self.sqlite_client, "--volumes-from", self.project + "-etl",
                      "docker.io/library/alpine:3.19", "sh", "-c", "apk add --no-cache sqlite && tail -f /dev/null"])
        self.wait("same-kernel SQLite client", lambda: self.command([self.cli, "exec", "--user", "1001", self.sqlite_client,
                  "sqlite3", "/app/data/etl.db", "SELECT 1"], check=False).returncode == 0)

    def checkpoint(self):
        value = self.http("GET", "pipelines/" + self.pipeline_id + "/checkpoint")[1].get("checkpoint")
        if not value:
            raise RuntimeError("no durable checkpoint to verify")
        return value

    def checkpoint_position(self):
        return snapshot_cdc_position(self.checkpoint())

    def wait_checkpoint_position(self, expected, label):
        actual = self.wait(label, lambda: value if (value := self.checkpoint_position()) == expected else None)
        self.check(label, actual == expected, expected=expected, actual=actual)

    def dlq_rows(self):
        return self.http("GET", "dlq/" + self.pipeline_id + "?limit=1000")[1]["items"]

    def recovery_event(self, event_id):
        return self.http("GET", "recovery-events/" + event_id)[1]

    def hold_checkpoint_writes(self):
        self.sqlite_lock = subprocess.Popen([self.cli, "exec", "--user", "1001", "-i", self.sqlite_client,
                          "sqlite3", "/app/data/etl.db"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, bufsize=1)
        self.sqlite_lock.stdin.write(".bail on\n.timeout 5000\nBEGIN IMMEDIATE;\nSELECT 'first-sync-lock-held';\n")
        self.sqlite_lock.stdin.flush()
        ready, _, _ = select.select([self.sqlite_lock.stdout], [], [], 10)
        if not ready or self.sqlite_lock.stdout.readline().strip() != "first-sync-lock-held":
            raise RuntimeError("could not acquire SQLite checkpoint barrier")

    def release_checkpoint_writes(self):
        if self.sqlite_lock:
            process, self.sqlite_lock = self.sqlite_lock, None
            try:
                process.communicate("ROLLBACK;\n.quit\n", timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=10)
                raise RuntimeError("checkpoint barrier did not release")
            if process.returncode:
                raise RuntimeError("checkpoint barrier failed")

    def insert_order(self, key, note):
        # This isolated source has no other writers. The snapshot CDC handler
        # tags a row with the preceding transaction boundary (OnXID/OnDDL),
        # which is the master coordinate immediately before this INSERT.
        status = self.source("SHOW MASTER STATUS").stdout.strip().split("\t")
        position = snapshot_cdc_position({"position": {"phase": "cdc", "file": status[0], "pos": int(status[1])}})
        self.source("INSERT INTO dzh3136_go.orders VALUES(" + str(key) + ",1," + str(key * 100) + ",'" + note + "','2026-11-29 00:00:00')")
        return position

    def ui_replay(self, label):
        self.ui(label + "-confirm", "if (!(await page.getByTestId('dlq-confirm-replay').isVisible())) await page.getByRole('button',{name:'Open replay confirm',exact:true}).click();")
        result = self.ui(label + "-request", "const response = page.waitForResponse(r => r.url().includes('/dlq/" + self.pipeline_id + "/replay') && !r.url().includes('dry_run') && r.request().method() === 'POST');\n"
                         "await page.getByTestId('dlq-confirm-replay').click();\n"
                         "const result = await response;\nreturn JSON.stringify({status:result.status(),body:await result.json()});", data=True)
        self.receipt.setdefault("replay_results", {})[label] = result
        return result

    def verify_recovery(self):
        # Negative/configuration and read-regression specs were observed in
        # prior phases; they must not become accidental startup workloads.
        for row in self.http("GET", "pipelines")[1]["pipelines"]:
            if row["name"].startswith("it10-") and row["id"] != self.pipeline_id:
                if row.get("status") == "running": self.http("POST", "pipelines/" + row["id"] + "/stop")
                self.http("DELETE", "pipelines/" + row["id"])
        self.start_sqlite_client()
        spec = copy.deepcopy(self.default_spec)
        spec.update(batch_size=1, checkpoint_interval_sec=1, flush_interval_ms=100,
                    retry={"max_attempts": 1, "initial_interval_ms": 100, "max_interval_ms": 100},
                    circuit_breaker={"max_failures": 1, "window_sec": 60, "cooldown_sec": 2})
        self.http("PUT", "pipelines", {"id": self.pipeline_id, "spec": spec, "reset_checkpoint": False})
        self.default_spec = spec
        self.http("POST", "pipelines/" + self.pipeline_id + "/start")
        self.match_table(TARGET, "recovery_retains_existing_data_and_source_identity")
        self.source("INSERT INTO dzh3136_go.orders_legacy_target VALUES(9001,1,900100,'unselected-source-row','2026-11-29 00:00:00')")
        # A selected-table update is a binlog fence: observing it proves the
        # reader passed the earlier unselected row, without changing row count.
        self.source("UPDATE dzh3136_go.orders SET revision=revision+1 WHERE id=1")
        self.match_table(TARGET, "unselected_source_rows_never_reach_primary_target")
        baseline = self.http("GET", "dlq/" + self.pipeline_id + "?limit=1")[1]
        self.check("unselected_source_tables_create_no_primary_dlq", baseline.get("total_known") is True and baseline.get("total") == 0 and not baseline["items"])
        self.set_clickhouse_reachable(False)
        values = ",".join("(" + str(key) + ",1," + str(key * 100) + ",'recovery-" + str(key) + "','2026-11-29 00:00:00')" for key in range(1001, 1021))
        self.source("INSERT INTO dzh3136_go.orders VALUES" + values)
        before = self.wait("20 durable DLQ rows", lambda: rows if len(rows := self.dlq_rows()) == 20 else None)
        self.http("POST", "pipelines/" + self.pipeline_id + "/stop")
        captured = [{"id": row["id"], "key": (row["record"].get("data") or {}).get("id"),
                     "operation": row["record"]["operation"], "database": row["record"]["metadata"]["database"],
                     "table": row["record"]["metadata"]["table"]} for row in before]
        self.check("twenty_dlq_rows_are_exact_selected_orders", {row["key"] for row in captured} == set(range(1001, 1021)) and
                   all(row["operation"] == "INSERT" and row["database"] == "dzh3136_go" and row["table"] == "orders" for row in captured), captured=captured)
        event_ids = {row.get("recovery_event_id") for row in before}
        self.check("twenty_failures_have_one_durable_fault_identity", len(event_ids) == 1 and None not in event_ids and "" not in event_ids, rows=len(before))
        event_id = next(iter(event_ids))
        self.receipt["recovery_event_id"] = event_id
        event = self.recovery_event(event_id)["event"]
        self.check("fault_retains_same_pipeline_and_connection", event["pipeline_id"] == self.pipeline_id and event["connection_name"] == SINK and event["dlq_open_rows"] == 20)
        query = urlencode({"pipeline_id": self.pipeline_id, "recovery_id": event_id, "connection_name": SINK})
        selector = "[data-recovery-id='" + event_id + "']"
        self.browser("goto", self.url + "/#/dlq?" + query)
        self.ui("fault_context_survives_reload", "await page.locator(" + json.dumps(selector) + ").waitFor();\nawait page.reload();\nawait page.locator(" + json.dumps(selector) + ").waitFor();")
        self.set_clickhouse_reachable(True)
        self.wait("repaired ClickHouse service", lambda: self.target("SELECT 1", check=False).returncode == 0)
        self.browser("goto", self.url + "/#/connections?" + query)
        self.ui("same_fault_connection_is_validated", "await page.locator('[data-context-connection=\"" + SINK + "\"]').waitFor();\n"
                "const row=page.locator('tr').filter({hasText:'" + SINK + "'}).first();\n"
                "const response=page.waitForResponse(r=>r.url().endsWith('/connections/" + SINK + "/test'));\n"
                "await row.getByRole('button',{name:'Test',exact:true}).click();\n"
                "if ((await response).status()!==200) throw new Error('connection validation failed');")
        self.browser("goto", self.url + "/#/dlq?" + query)
        self.ui("open_same_fault_replay_confirmation", "await page.locator(" + json.dumps(selector) + ").waitFor();\n"
                "await page.getByRole('button',{name:'Open replay confirm',exact:true}).click();\nawait page.getByTestId('dlq-dry-run').click();\n"
                "await page.getByTestId('dlq-replay-result').waitFor();\n"
                "if ((await page.getByTestId('dlq-result-completed').innerText())!=='20') throw new Error('preview eligibility wrong');\n"
                "if (!(await page.getByTestId('dlq-replay-result').innerText()).includes('no data was written')) throw new Error('preview overclaims writes');")
        self.check("dry_run_keeps_all_rows_and_writes_no_target_data", self.dlq_rows() == before and len(self.visible_rows(TARGET)) == 100)
        # Replay is oldest-first, so block the newest captured key to observe
        # a real completed prefix and one retained failure.
        blocked_key = before[0]["record"]["data"]["id"]  # API lists newest first; replay drains oldest first.
        self.target("ALTER TABLE dzh3136_go." + TARGET + " ADD CONSTRAINT first_sync_replay_check CHECK id!=" + str(blocked_key))
        result = self.ui_replay("partial_replay")
        self.check("partial_replay_reports_nineteen_completed_and_one_retained", result["status"] >= 400 and result["body"]["replayed"] == 19 and len(self.dlq_rows()) == 1)
        self.ui("partial_outcome_uses_real_completion_and_remaining", "await page.getByTestId('dlq-result-error').waitFor();\n"
                "if (await page.getByTestId('dlq-result-completed').innerText()!=='19') throw new Error('completed prefix lost');\n"
                "if (await page.getByTestId('dlq-result-remaining').innerText()!=='1') throw new Error('remaining was guessed from page');\n"
                "if (await page.getByTestId('dlq-result-failed').innerText()!=='—') throw new Error('unreported failures became zero');")
        self.target("ALTER TABLE dzh3136_go." + TARGET + " DROP CONSTRAINT first_sync_replay_check")
        result = self.ui_replay("remaining_replay")
        self.check("confirmed_replay_drains_remaining_record", result["status"] == 200 and result["body"]["replayed"] == 1 and not self.dlq_rows())
        self.match_table(TARGET, "twenty_failed_rows_recovered_without_resnapshot")
        final = self.recovery_event(event_id)
        self.check("same_fault_is_resolved_with_twenty_replayed", final["event"]["state"] == "resolved" and final["event"]["replayed_rows"] == 20 and final["event"]["dlq_open_rows"] == 0)
        self.check("replay_metric_includes_partial_completed_prefix", self.pipeline_named(NAME)["stats"]["dlq_replay_count"] == 20)
        self.browser("reload")
        self.ui("resolved_fact_survives_refresh", "await page.locator(" + json.dumps(selector + "[data-recovery-state='resolved']") + ").waitFor();")
        self.browser("goto", self.url + "/#/pipelines/" + self.pipeline_id + "/integrity?" + query)
        self.reconcile("recovery_rechecks_same_pipeline_current_data", ui=True)
        self.http("POST", "pipelines/" + self.pipeline_id + "/start")
        valid_position = self.insert_order(1101, "after-recovery-restart")
        self.match_table(TARGET, "normal_cdc_continues_after_recovery")
        self.wait_checkpoint_position(valid_position, "normal_cdc_checkpoint_matches_acknowledged_row")
        written_before = self.pipeline_named(NAME)["stats"]["records_written"]
        self.hold_checkpoint_writes()
        try:
            checkpoint_before = self.checkpoint_position()
            crash_position = self.insert_order(1201, "sink-acked-before-checkpoint")
            self.match_table(TARGET, "target_ack_before_checkpoint_barrier")
            self.wait("runner sink acknowledgement", lambda: self.pipeline_named(NAME)["stats"]["records_written"] > written_before)
            checkpoint_after = self.checkpoint_position()
            self.check("sink_acked_while_checkpoint_is_still_old", checkpoint_after == checkpoint_before and crash_position != checkpoint_before,
                       before=checkpoint_before, after=checkpoint_after, uncommitted_row=crash_position)
            self.command([self.cli, "kill", "--signal", "KILL", self.project + "-etl"])
        finally:
            self.release_checkpoint_writes()
        self.compose("start", "etl")
        self.wait_ready(NAME)
        self.match_table(TARGET, "ack_checkpoint_crash_replays_without_loss")
        self.wait_checkpoint_position(crash_position, "crash_replayed_row_has_durable_checkpoint")
        self.check("fault_identity_retained_across_process_crash", self.recovery_event(event_id)["event"]["state"] == "resolved")
        self.wait("running recovered task", lambda: self.pipeline_named(NAME)["status"] == "running")
        self.http("POST", "pipelines/" + self.pipeline_id + "/stop")
        self.http("POST", "pipelines/" + self.pipeline_id + "/start")
        self.wait_checkpoint_position(crash_position, "stop_start_preserves_last_durable_source_position")
        checkpoint_before = self.checkpoint_position()
        self.sqlite("CREATE TRIGGER first_sync_dlq_failure BEFORE INSERT ON dead_letters BEGIN SELECT RAISE(FAIL,'controlled durable DLQ failure'); END;")
        self.set_clickhouse_reachable(False)
        failed_position = self.insert_order(1301, "durable-dlq-failure")
        self.wait("failed record visible", lambda: self.pipeline_named(NAME)["stats"].get("records_failed", 0) > 0)
        self.wait("durable DLQ failure observed", lambda: any(self.pipeline_id in line and "DLQ write FAILED" in line
                  for line in self.command([self.cli, "logs", self.project + "-etl"], check=False).stdout.splitlines()))
        checkpoint_after, remaining = self.checkpoint_position(), self.dlq_rows()
        self.check("dlq_persistence_failure_does_not_advance_checkpoint", checkpoint_after == checkpoint_before and failed_position != checkpoint_before and not remaining,
                   before=checkpoint_before, after=checkpoint_after, failed_row=failed_position, remaining=len(remaining))
        self.command([self.cli, "kill", "--signal", "KILL", self.project + "-etl"])
        self.sqlite("DROP TRIGGER first_sync_dlq_failure")
        self.set_clickhouse_reachable(True)
        self.wait("ClickHouse restored for source replay", lambda: self.target("SELECT 1", check=False).returncode == 0)
        self.compose("start", "etl")
        self.wait_ready(NAME)
        self.match_table(TARGET, "source_restart_recovers_undurable_failure_without_loss")
        self.wait_checkpoint_position(failed_position, "recovered_undurable_row_has_durable_checkpoint")
        self.reconcile("final_current_business_data_matches_after_all_recovery_scenarios")

    def run(self):
        if self.phase == "all":
            core_out = self.out / "core"
            core_out.mkdir()
            core = FirstSync(self.cli, self.image, core_out)
            try:
                core.run()
            finally:
                core.close()
            self.check("same_candidate_complete_first_run_smoke", core.receipt.get("result") == "passed" and core.receipt.get("cleanup_passed") is True)
            self.receipt["core_smoke_sha256"] = hashlib.sha256((core_out / "result.json").read_bytes()).hexdigest()
        self.prepare()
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
        self.capture_executable()
        demo = self.pipeline_named(PIPELINE)
        self.http("POST", "pipelines/" + demo["id"] + "/stop")
        self.check("initial_demo_stops_before_user_task", self.pipeline_named(PIPELINE)["status"] == "stopped")
        self.verify_config()
        if self.phase in ("verification", "recovery", "all"):
            self.verify_verification()
        if self.phase in ("recovery", "all"):
            self.verify_recovery()
        self.receipt["result"] = "passed"

    def close(self):
        try:
            self.release_checkpoint_writes()
            if self.sqlite_client:
                result = self.command([self.cli, "rm", "-f", self.sqlite_client], check=False)
                if result.returncode: raise RuntimeError("SQLite helper cleanup failed")
        except Exception as error:
            self.receipt["result"] = "failed"
            self.receipt["sqlite_cleanup_error"] = self.safe(error)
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
    parser.add_argument("--phase", choices=("config", "verification", "recovery", "all"), default="all")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    probe = FirstSyncUI(args.cli, args.image, args.out, args.phase)
    try:
        probe.run()
    except Exception as error:
        probe.receipt["result"] = "failed"
        probe.receipt["error"] = probe.safe(error)
        probe.receipt["error_trace"] = probe.safe(traceback.format_exc())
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
