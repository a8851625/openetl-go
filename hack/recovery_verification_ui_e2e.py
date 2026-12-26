"""#17: exact run/capture -> repair -> explicit replay -> key/version checks.

Uses two real MySQL services and the full application/browser. A named MySQL
lock holds source reading until the sink service has stopped, without changing
runtime code. All data and credentials belong to this disposable fixture.
"""
import json
import subprocess
from pathlib import Path
from urllib.parse import urlencode

from recovery_ui_e2e import RecoveryProbe
from health_ui_e2e import main


class RecoveryVerificationProbe(RecoveryProbe):
    def fixture_sql(self, service, statement):
        # The image's bootstrap server accepts socket SQL before shutting down.
        # Use the final TCP listener for both readiness and subsequent fixture I/O.
        return self.container("exec", service, "mysql", "--protocol=TCP", "-h127.0.0.1",
                              "--port=3306", "--connect-timeout=2", "-uroot",
                              "-phealth_fixture_only", "--batch", "--skip-column-names",
                              "openetl_health", "-e", statement)

    def source_sql(self, statement):
        return self.fixture_sql(self.source_mysql, statement)

    def mysql_sql(self, statement):
        return self.fixture_sql(self.mysql, statement)

    def target_rows(self):
        return self.mysql_sql("SELECT JSON_ARRAY(id,version,value) FROM recovery_verify_target ORDER BY id;")

    def target_provenance(self):
        return self.mysql_sql("SELECT JSON_ARRAY(id,_source_database,_source_table) FROM recovery_verify_target ORDER BY id;")

    def checkpoint(self):
        return self.api("GET", "/api/v2/pipelines/" + self.pipeline_id + "/checkpoint")

    def reconcile(self):
        return self.api("POST", "/api/v2/pipelines/" + self.pipeline_id + "/reconcile",
                        {"tables": ["recovery_verify_source"], "deep": True, "sample_rows": 20})

    def latest(self):
        return self.api("GET", "/api/v2/pipelines/" + self.pipeline_id + "/reconcile/latest")["report"]

    def verify(self):
        self.source_mysql = self.prefix + "-source"
        self.container("run", "-d", "--name", self.source_mysql, "--network", self.network,
                       "--tmpfs", "/var/lib/mysql:rw,size=1g",
                       "-e", "MYSQL_ROOT_PASSWORD=health_fixture_only", "-e", "MYSQL_ROOT_HOST=%",
                       "-e", "MYSQL_DATABASE=openetl_health", "docker.io/library/mysql:8.0")
        self.wait("source MySQL TCP SQL readiness", lambda: self.source_sql("SELECT 1;") == "1")
        self.source_sql("CREATE TABLE recovery_verify_source(id BIGINT PRIMARY KEY,version BIGINT,value VARCHAR(64));"
                        "INSERT INTO recovery_verify_source VALUES(1,11,'one'),(2,22,'two'),(3,33,'three');")
        # Table mapping preserves source identity in Data; MySQL writes these
        # fields alongside business columns when auto_create is disabled.
        self.mysql_sql("CREATE TABLE recovery_verify_target(id BIGINT PRIMARY KEY,version BIGINT,value VARCHAR(64),"
                       "_source_database VARCHAR(64) NOT NULL,_source_table VARCHAR(64) NOT NULL);")
        for name, kind, host in (("verify-source", "source", self.source_mysql),
                                 ("verify-target", "sink", self.mysql)):
            self.api("POST", "/api/v2/connections", {"name": name, "kind": kind,
                "type": "mysql_batch" if kind == "source" else "mysql", "config": {
                    "host": host, "port": 3306, "user": "root", "password": "health_fixture_only",
                    "database": "openetl_health"}})
        self.spec = {"name": "recovery-verification", "batch_size": 1, "backpressure_buffer": 1,
            "checkpoint_interval_sec": 1,
            "source": {"type": "mysql_batch", "connection_ref": "verify-source", "config": {
                "table": "recovery_verify_source", "pk_column": "id", "cursor_column": "id",
                "query": "SELECT id,version,value FROM recovery_verify_source WHERE GET_LOCK('recovery_verify_read',30)=1"}},
            "sink": {"type": "mysql", "connection_ref": "verify-target", "config": {
                "table": "recovery_verify_target", "batch_mode": "upsert", "pk_columns": ["id"], "auto_create": False}},
            # MySQL writes to the record's table identity before sink.config.table.
            # Keep runtime/replay routing and reconciliation on the same target.
            "table_mapping": {"rules": {"recovery_verify_source": "recovery_verify_target"}},
            "retry": {"max_attempts": 1, "initial_interval_ms": 100, "max_interval_ms": 100},
            "schedule": {"type": "cron", "cron": "0 0 0 1 1 *"}}
        self.pipeline_id = self.api("POST", "/api/v2/pipelines", {"spec": self.spec})["id"]
        path = "/api/v2/pipelines/" + self.pipeline_id
        # Hold reading only after real creation/preflight completed.
        self.container("exec", "-d", self.source_mysql, "mysql", "--protocol=TCP", "-h127.0.0.1",
                       "--port=3306", "--connect-timeout=2", "-uroot", "-phealth_fixture_only",
                       "-e", "SELECT GET_LOCK('recovery_verify_read',0); DO SLEEP(60);")
        lock = self.wait("controlled source barrier", lambda: self.source_sql(
            "SELECT COALESCE(IS_USED_LOCK('recovery_verify_read'),0);").strip() not in ("", "0"))
        self.api("POST", path + "/start")
        self.container("stop", "--time", "1", self.mysql)
        lock_id = self.source_sql("SELECT IS_USED_LOCK('recovery_verify_read');").strip()
        if not lock or not lock_id.isdigit():
            raise RuntimeError("source barrier disappeared before the sink outage")
        self.source_sql("KILL " + lock_id + ";")
        self.wait("three durable outage records", lambda: len(self.rows()) == 3)
        self.wait("settled fault run", lambda: self.api("GET", path + "/history")["history"][0].get("finished_at"))
        event = self.events()["events"][0]
        run_id = str(self.api("GET", path + "/history")["history"][0]["id"])
        context = {"pipeline_id": self.pipeline_id, "run_id": run_id,
                   "recovery_id": event["id"], "connection_name": "verify-target"}
        query = urlencode(context)
        before = self.rows()
        checkpoint = self.checkpoint()
        association = self.wait("persisted exact capture link", lambda: (
            result if (result := self.api("GET", path + "/history/recovery?run_id=" + run_id))["events"] else None))
        if [item["id"] for item in association["events"]] != [event["id"]]:
            raise RuntimeError("fault run associated a different recovery")
        self.record("actual sink outage links the settled run to its committed recovery UUID")
        self.ui("history-link-refresh", "#/pipelines/" + self.pipeline_id + "/runs?" + query,
                "await page.getByTestId('run-recovery-link').waitFor();\n"
                "await page.reload();\nawait page.getByTestId('run-recovery-link').waitFor();\n"
                "if (await page.getByTestId('persisted-run').count() !== 1) throw new Error('another run selected');")
        status, failed = self.status_api("POST", "/api/v2/dlq/" + self.pipeline_id + "/replay?" + urlencode({"recovery_event_id": event["id"]}))
        if status < 400 or failed.get("replayed") != 0 or self.detail(event["id"])["event"]["replayed_rows"] != 0:
            raise RuntimeError("outage replay falsely completed recovery")
        self.record("failed replay keeps all three records and reports no recovery completion")
        self.container("start", self.mysql)
        self.wait("repaired sink TCP SQL readiness", lambda: self.mysql_sql("SELECT 1;") == "1")
        self.api("POST", "/api/v2/specs/validate", {"spec": self.spec})
        mismatch = self.reconcile()
        if mismatch["verdict"] == "match" or not mismatch["tables"][0]["target_rows_known"]:
            raise RuntimeError("empty repaired sink falsely matched source business records")
        first = before[0]["row_id"]
        row_context = {**context, "row_id": first}
        self.ui("explicit-preview-and-selected-replay", "#/dlq?" + urlencode(row_context),
                "try {\nawait page.getByTestId('dlq-open-replay').waitFor();\n"
                "await page.getByTestId('dlq-open-replay').click();\n"
                "await page.getByTestId('dlq-dry-run').click();\n"
                "await page.getByTestId('dlq-replay-result').filter({has:page.locator('[data-testid=\"dlq-result-completed\"]')}).waitFor();\n"
                "if ((await page.getByTestId('dlq-result-completed').innerText()) !== '1') throw new Error('preview scope changed');\n"
                "const replayResponse = page.waitForResponse(response => {\n"
                "  const url = new URL(response.url());\n"
                "  return response.request().method() === 'POST' && url.pathname === '" + path.replace("/pipelines/", "/dlq/") + "/replay' && !url.searchParams.has('dry_run');\n"
                "});\n"
                "await page.getByTestId('dlq-confirm-replay').click();\n"
                "const response = await replayResponse;\n"
                "const requestScope = new URL(response.url()).searchParams;\n"
                "if (requestScope.get('id') !== '" + first + "' || requestScope.get('recovery_event_id') !== '" + event["id"] + "' || requestScope.get('connection_name') !== 'verify-target') throw new Error('replay request changed selected identity');\n"
                "const result = await response.json();\n"
                "if (response.status() !== 200 || result.replayed !== 1) throw new Error('selected replay failed: HTTP ' + response.status() + ' ' + JSON.stringify(result));\n"
                "await page.locator('[data-testid=\"dlq-replay-result\"][data-dry-run=\"false\"]').waitFor();\n"
                "if ((await page.getByTestId('dlq-result-completed').innerText()) !== '1' || (await page.getByTestId('dlq-result-remaining').innerText()) !== '0') throw new Error('selected replay result not reflected');\n"
                "await page.getByText('The selected DLQ row is no longer present',{exact:false}).waitFor();\n"
                "} finally {\nawait page.screenshot({path:" + json.dumps(str(self.out / "selected-replay.png")) + ",fullPage:true,animations:'disabled'});\n}")
        partial = self.detail(event["id"])
        if partial["event"]["replayed_rows"] != 1 or len(self.rows()) != 2 or self.checkpoint() != checkpoint:
            raise RuntimeError("selected replay changed unrelated rows or the source checkpoint")
        self.record("explicit UI replay removes the exact ID and retains the other rows and source checkpoint")
        if self.latest()["verification"]["state"] != "historical":
            raise RuntimeError("replay retained a current pre-replay summary")
        self.container("restart", self.app)
        self.wait("restarted API", lambda: self.api("GET", "/api/v2/pipelines"))
        self.api("POST", "/api/v2/dlq/" + self.pipeline_id + "/replay?" + urlencode({"recovery_event_id": event["id"]}))
        final = self.detail(event["id"])
        if final["event"]["state"] != "resolved" or len(final["outcomes"]["rows"]) != 3 \
                or any(row["state"] != "replayed" for row in final["outcomes"]["rows"]) or self.checkpoint() != checkpoint:
            raise RuntimeError("restart/replay did not preserve exact delivery facts")
        source_rows = self.source_sql("SELECT JSON_ARRAY(id,version,value) FROM recovery_verify_source ORDER BY id;")
        target_rows = self.target_rows()
        if source_rows != target_rows:
            raise RuntimeError("actual target differs by business key, version or content")
        provenance = [json.loads(row) for row in self.target_provenance().splitlines()]
        if provenance != [[key, "openetl_health", "recovery_verify_source"] for key in (1, 2, 3)]:
            raise RuntimeError("mapped replay did not preserve each record's source identity")
        report = self.reconcile()
        table = report["tables"][0]
        if report["verdict"] != "match" or report["verification"]["state"] != "recent" \
                or table["comparison_scope"] != "full_table_digest" or not table["content_compared"] \
                or not {"id", "version", "value"}.issubset(table["compared_columns"]):
            raise RuntimeError("business reconciliation lacked full key/version/content scope")
        self.record("restarted replay reconciles actual MySQL business keys, source versions and content")
        self.record("mapped replay retains the source database and table for each business key")
        operation = next(op for op in final["operations"] if op["dlq_row_key"] == first and op["state"] == "completed")
        selected = {**row_context, "operation_id": operation["id"]}
        self.ui("shared-operation-verification-context", "#/pipelines/" + self.pipeline_id + "/integrity?" + urlencode(selected),
                "await page.locator('[data-recovery-operation=\"" + operation["id"] + "\"]').waitFor();\n"
                "await page.getByTestId('integrity-freshness').filter({hasText:'Recent saved verification'}).waitFor();\n"
                "await page.reload();\nawait page.locator('[data-recovery-operation=\"" + operation["id"] + "\"]').waitFor();\n"
                "await page.getByRole('tab',{name:'Runs',exact:true}).click();\n"
                "if (!page.url().includes('operation_id=" + operation["id"] + "') || !page.url().includes('run_id=" + run_id + "')) throw new Error('shared context lost');\n"
                "await page.getByTestId('persisted-run').waitFor();")
        # Age the actual persisted summary; do not mock UI or API freshness.
        self.sqlite_sql("UPDATE verification_summaries SET summary_json=json_set(summary_json,'$.finished_at','2000-01-01T00:00:00Z') WHERE pipeline_id='" + self.pipeline_id + "';")
        if self.latest()["verification"]["reason"] != "expired":
            raise RuntimeError("expired summary still current")
        self.ui("expired-summary-needs-recheck", "#/pipelines/" + self.pipeline_id + "/integrity?" + query,
                "await page.getByTestId('integrity-freshness-reason').filter({hasText:'one-minute freshness window expired'}).waitFor();")
        self.source_sql("TRUNCATE recovery_verify_source;")
        self.mysql_sql("TRUNCATE recovery_verify_target;")
        empty = self.reconcile()
        if empty["verdict"] != "match" or empty["tables"][0]["source_rows"] != 0 or not empty["tables"][0]["content_compared"]:
            raise RuntimeError("empty table lacked an actual bounded comparison")
        self.mysql_sql("DROP TABLE recovery_verify_target;")
        _, response = self.status_api("POST", path + "/reconcile", {"tables": ["recovery_verify_source"], "deep": True})
        missing = response if "tables" in response else self.latest()
        if missing["tables"][0]["verdict"] != "missing_target_table" or missing["tables"][0]["target_rows_known"]:
            raise RuntimeError("missing target falsely became an empty recovered table")
        self.record("real empty comparison and missing-target boundary remain distinct")
        proof = {"source_sha": subprocess.check_output(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"], text=True).strip(),
                 "executable_sha256": self.container("exec", self.app, "sha256sum", "/app/main").split()[0],
                 "pipeline_id": self.pipeline_id, "run_id": run_id, "recovery_id": event["id"],
                 "checkpoint_before": checkpoint, "checkpoint_after": self.checkpoint(),
                 "source_rows": source_rows, "target_rows": target_rows,
                 "target_provenance": provenance,
                 "association": association, "outcomes": final["outcomes"], "verification": report,
                 "expired_reason": "expired", "empty": empty["tables"], "missing_target": missing["tables"]}
        (self.out / "recovery-verification.json").write_text(json.dumps(proof, indent=2))

    def close(self):
        if hasattr(self, "source_mysql"):
            (self.out / "source.log").write_text(self.container("logs", self.source_mysql, check=False))
            self.container("rm", "-f", self.source_mysql, check=False)
        super().close()


if __name__ == "__main__":
    main(RecoveryVerificationProbe)
