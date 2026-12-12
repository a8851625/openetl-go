#!/usr/bin/env python3
"""Real standalone C7 lifecycle/cutover/recovery evidence; never a release verifier."""
import argparse
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import subprocess
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]


class C7:
    def __init__(self, args):
        self.args = args
        self.out = args.out.resolve()
        self.out.mkdir(parents=True, exist_ok=False)
        self.private = self.out / "private"
        self.private.mkdir(mode=0o700)
        self.data = self.private / "data"
        self.data.mkdir(mode=0o777)
        self.data.chmod(0o777)
        self.backups = self.private / "backup"
        self.backups.mkdir(mode=0o777)
        self.backups.chmod(0o777)
        self.pipes = self.private / "pipes"
        self.pipes.mkdir()
        self.token = secrets.token_hex(24)
        self.key = base64.b64encode(secrets.token_bytes(32)).decode()
        self.password = "c7_fixture_only"
        self.case = f"c7_{args.source}_{args.protocol}_{args.backend}_{args.tables}_{args.shards}_{uuid.uuid4().hex[:6]}"
        self.app = "c7-real-app"
        self.meta_db = self.case + "_meta"
        self.source_tables = [self.case + "_" + str(i) for i in range(args.tables)]
        self.old_targets = ["old_" + table for table in self.source_tables]
        self.new_targets = ["new_" + table for table in self.source_tables]
        self.url = "http://127.0.0.1:28000/api/v2/"
        self.env = dict(os.environ, CONTAINER_CLI=args.cli)
        self.result = {"format": "openetl-ch-c7-real/v1", "case": self.case,
                       "source": args.source, "protocol": args.protocol,
                       "backend": args.backend, "tables": args.tables, "shards": args.shards,
                       "image": args.image, "started_at": time.time(), "checks": []}
        self.lock = None
        self.disconnected = False
        self.pipeline_id = None

    def safe(self, value):
        text = str(value)
        for secret in (self.token, self.key, self.password):
            text = text.replace(secret, "[REDACTED]")
        return text

    def cmd(self, argv, check=True, timeout=120):
        completed = subprocess.run(argv, cwd=ROOT, env=self.env, capture_output=True,
                                   text=True, timeout=timeout)
        with (self.out / "commands.log").open("a") as log:
            log.write(self.safe(" ".join(argv)) + f" -> {completed.returncode}\n")
            if completed.returncode:
                log.write(self.safe((completed.stdout + completed.stderr)[-8000:]) + "\n")
        if check and completed.returncode:
            raise RuntimeError(self.safe((completed.stdout + completed.stderr)[-4000:]))
        return completed

    def http(self, method, path, body=None, expected=200):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.url + path, data=data, method=method,
                                        headers={"X-API-Token": self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=25) as response:
                status, text = response.status, response.read().decode()
        except urllib.error.HTTPError as error:
            status, text = error.code, error.read().decode()
        try:
            value = json.loads(text) if text else {}
        except json.JSONDecodeError:
            value = {"text": text}
        if expected is not None and status != expected:
            raise RuntimeError(self.safe(f"{method} {path}: {status} {value}"))
        return status, value

    def check(self, name, passed, **facts):
        self.result["checks"].append({"name": name, "passed": bool(passed), **facts})
        print(("PASS " if passed else "FAIL ") + name, flush=True)
        if not passed:
            raise AssertionError(self.safe(f"{name}: {facts}"))

    def wait(self, label, fn, seconds=45):
        end = time.monotonic() + seconds
        last = None
        while time.monotonic() < end:
            try:
                last = fn()
                if last:
                    return last
            except (urllib.error.URLError, RuntimeError, OSError) as error:
                last = self.safe(error)
            time.sleep(.15)
        raise RuntimeError(self.safe(f"timeout {label}: {last}"))

    def mysql(self, query):
        return self.cmd([self.args.cli, "exec", "c7-metadata-mysql", "mysql", "--protocol=TCP",
                         "-h127.0.0.1", "-uroot", "-p" + self.password, "-D", "c7_source", "-Nse", query]).stdout.strip()

    def ch(self, query):
        return self.cmd([self.args.cli, "exec", "c7-clickhouse", "clickhouse-client", "--user", "c7",
                         "--password", self.password, "--database", "c7_targets", "--query", query]).stdout.strip()

    def app_args(self, maintenance=None):
        args = ["./openetl-go", "--data-dir", "/app/data", "--specs-dir", "/app/pipes",
                "--etl-api-host", "0.0.0.0", "--host", "0.0.0.0", "--logger-format", "json"]
        if self.args.backend == "mysql":
            args += ["--storage", "mysql", "--storage-dsn", f"root:{self.password}@tcp(c7-metadata-mysql:3306)/{self.meta_db}?parseTime=true"]
        elif self.args.backend == "postgresql":
            args += ["--storage", "postgresql", "--storage-dsn", f"postgres://postgres:{self.password}@c7-metadata-postgres:5432/{self.meta_db}?sslmode=disable"]
        if maintenance:
            args += maintenance
        return args

    def run_app(self, maintenance=None):
        if not maintenance:
            self.cmd([self.args.cli, "rm", "-f", self.app], check=False)
        cmd = [self.args.cli, "run", "--rm" if maintenance else "-d"]
        if not maintenance:
            cmd += ["--name", self.app, "-p", "127.0.0.1:28000:8001", "-p", "127.0.0.1:28080:8000"]
        cmd += ["--label", "openetl.task=ch-c7-20261211", "--network", "c7-fixtures",
                "-v", str(self.data) + ":/app/data", "-v", str(self.pipes) + ":/app/pipes:ro",
                "-v", str(self.backups) + ":/backup", "-e", "ETL_API_TOKEN=" + self.token,
                "-e", "ETL_SPEC_ENCRYPTION_KEY=" + self.key, self.args.image]
        self.cmd(cmd + self.app_args(maintenance))
        if not maintenance:
            self.wait("app API", lambda: self.http("GET", "pipelines")[0] == 200)

    def start(self):
        if self.detail().get("status") == "running":
            return
        self.http("POST", f"pipelines/{self.pipeline_id}/start")
        self.wait("running", lambda: self.detail()["status"] == "running")

    def detail(self):
        return self.http("GET", "pipelines/" + self.pipeline_id)[1]

    def pause(self):
        begin = time.monotonic()
        _, value = self.http("POST", f"pipelines/{self.pipeline_id}/pause")
        self.check("pause_confirms_drained_generation", value.get("drained") is True,
                   seconds=time.monotonic() - begin, generation=value.get("generation"))
        return self.positions()

    def positions(self):
        values = self.http("GET", "checkpoints")[1]["checkpoints"] or []
        return {item["job_name"]: item["position"] for item in values
                if item["job_name"] == self.pipeline_id or item["job_name"].startswith(self.pipeline_id + ".shard-")}

    @staticmethod
    def position_hash(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def rows(self, targets):
        output = []
        for table in targets:
            try:
                data = self.ch(f"SELECT id,name,toString(_version) FROM {table} FINAL WHERE _is_deleted=0 ORDER BY id FORMAT TSV")
            except RuntimeError:
                data = ""
            output.append([line.split("\t") for line in data.splitlines() if line])
        return output

    def match(self, targets, expected, label):
        normalized = [[(int(row[0]), row[1]) for row in rows] for rows in self.rows(targets)]
        if normalized != expected:
            self.wait(label, lambda: [[(int(row[0]), row[1]) for row in rows] for rows in self.rows(targets)] == expected)
        actual = self.rows(targets)
        self.check(label, [[(int(row[0]), row[1]) for row in rows] for rows in actual] == expected,
                   row_counts=[len(rows) for rows in actual], content_sha256=self.position_hash(actual))
        return actual

    def spec(self, target="old"):
        source = {"host": "c7-metadata-mysql", "port": 3306, "user": "root", "password": self.password,
                  "database": "c7_source", "tables": self.source_tables, "server_id_base": 7400,
                  "start_from": self.initial_position}
        if self.args.source == "mysql_snapshot_cdc":
            source.update(pk_column="id", limit=2, consistent_snapshot_lock=True)
            source.pop("start_from")
        sink = {"host": "c7-clickhouse", "port": 8123 if self.args.protocol == "http" else 9000,
                "protocol": self.args.protocol, "user": "c7", "password": self.password,
                "database": "c7_targets", "auto_create": True, "source_dialect": "mysql",
                "schema_drift": "add_columns", "version_mode": "source_order",
                "pk_columns": ["id"], "version_column": "_version", "delete_column": "_is_deleted"}
        if self.args.tables == 1:
            sink["table"] = (self.old_targets if target == "old" else self.new_targets)[0]
        else:
            sink["table_template"] = target + "_{table}"
        spec = {"name": self.case, "source": {"type": self.args.source, "config": source},
                "transforms": [], "sink": {"type": "clickhouse", "config": sink}, "batch_size": 1,
                "flush_interval_ms": 100, "checkpoint_interval_sec": 1, "backpressure_buffer": 20,
                "retry": {"max_attempts": 1, "initial_interval_ms": 50, "max_interval_ms": 100},
                "dlq": {"enable": True}}
        if self.args.shards > 1:
            spec["parallelism"] = {"sharding": {"logical_shards": self.args.shards, "strategy": "table"},
                                   "execution": {"max_active_shards": self.args.shards}}
        return spec

    def mutate(self, key, name):
        for table in self.source_tables:
            self.mysql(f"INSERT INTO {table}(id,name) VALUES({key},'{name}') ON DUPLICATE KEY UPDATE name=VALUES(name)")

    def prepare(self):
        if self.args.backend == "mysql":
            self.mysql("CREATE DATABASE " + self.meta_db)
        elif self.args.backend == "postgresql":
            self.cmd([self.args.cli,"exec","c7-metadata-postgres","createdb","-h127.0.0.1","-U","postgres",self.meta_db])
        for table in self.source_tables:
            self.mysql(f"CREATE TABLE {table}(id BIGINT PRIMARY KEY,name VARCHAR(100) NOT NULL)")
        master = self.mysql("SHOW MASTER STATUS").split("\t")
        self.initial_position = "binlog:" + master[0] + ":" + master[1]
        self.run_app()
        self.result["image_id"] = self.cmd([self.args.cli, "image", "inspect", "--format", "{{.Id}}", self.args.image]).stdout.strip()
        self.result["binary_sha256"] = self.cmd([self.args.cli, "exec", self.app, "sha256sum", "/app/openetl-go"]).stdout.split()[0]

    def run(self):
        self.prepare()
        _, created = self.http("POST", "pipelines", {"spec": self.spec()})
        self.pipeline_id = created["id"]
        self.result["pipeline_id"] = self.pipeline_id
        self.start()
        self.mutate(1, "initial")
        self.match(self.old_targets, [[(1, "initial")]] * self.args.tables, "initial_acknowledged_content")
        generation = self.detail()["generation"]
        bad = self.spec("new")
        for table in self.source_tables:
            self.ch(f"CREATE TABLE bad_{table}(id Int64,name String,_version UInt64,_is_deleted UInt8) ENGINE=Memory")
        bad["sink"]["config"]["auto_create"] = False
        if self.args.tables == 1:
            bad["sink"]["config"]["table"] = "bad_" + self.source_tables[0]
        else:
            bad["sink"]["config"]["table_template"] = "bad_{table}"
        status, rejection = self.http("PUT", "pipelines", {"id": self.pipeline_id, "spec": bad}, expected=None)
        after_rejection = self.detail()
        self.check("schema_rejection_preserves_running_generation", status == 400 and after_rejection["status"] == "running"
                   and after_rejection["generation"] == generation, response_status=status,
                   runtime_status=after_rejection["status"], generation_before=generation,
                   generation_after=after_rejection["generation"], response=rejection)
        self.mutate(1,"after-rejected-preflight")
        self.match(self.old_targets,[[(1,"after-rejected-preflight")]]*self.args.tables,"old_runner_continues_after_rejected_prepare")
        self.mutate(1,"initial")
        self.match(self.old_targets,[[(1,"initial")]]*self.args.tables,"old_content_restored_before_cutover")
        before = self.pause()
        if self.args.shards == 1:
            acknowledged = [self.pipeline_id]
        else:
            shards = self.http("GET", f"pipelines/{self.pipeline_id}/shards")[1]["shards"]
            acknowledged = [f"{self.pipeline_id}.shard-{shard['index']}" for shard in shards
                            if shard["stats"]["records_written"] > 0]
        self.check("durable_source_or_shard_positions", bool(acknowledged) and all(key in before for key in acknowledged),
                   acknowledged_shards=len(acknowledged), durable_positions=len(before))
        self.mutate(2, "while-paused")
        time.sleep(.3)
        self.match(self.old_targets, [[(1, "initial")]] * self.args.tables, "no_old_writes_after_successful_pause")
        self.start()
        self.match(self.old_targets, [[(1, "initial"), (2, "while-paused")]] * self.args.tables, "resume_reads_paused_source_changes")
        self.pause()
        self.start()
        _, changed = self.http("PUT", "pipelines", {"id": self.pipeline_id, "spec": self.spec("new")})
        cutover = self.positions()
        self.check("running_target_cutover_commits_after_drain", changed.get("id") == self.pipeline_id,
                   position_sha256=self.position_hash(cutover))
        for path in ("versions", "versions/1", "versions/1/diff", "export"):
            value = self.http("GET", f"pipelines/{self.pipeline_id}/" + path)[1]
            self.check("private_proof_absent_" + path.replace("/", "_"), "cutover_checkpoint" not in json.dumps(value))
        self.mutate(3, "after-cutover")
        self.start()
        def cutover_rows():
            rows = [[(int(row[0]),row[1]) for row in group] for group in self.rows(self.new_targets)]
            return rows if len(rows)==self.args.tables and all(group in (
                [(3,"after-cutover")],[(2,"while-paused"),(3,"after-cutover")]) for group in rows) else None
        boundary_rows = self.wait("new target suffix and acknowledged boundary",cutover_rows)
        self.check("new_target_receives_suffix_with_only_acknowledged_boundary_replay", True,
                   acknowledged_boundary_replays=sum((2,"while-paused") in group for group in boundary_rows))
        self.match(self.old_targets, [[(1,"initial"),(2,"while-paused")]]*self.args.tables,
                   "old_target_receives_no_new_writes_after_cutover")
        self.mutate(1, "updated-after-cutover")
        for table in self.source_tables:
            self.mysql(f"DELETE FROM {table} WHERE id=2")
        current = [[(1, "updated-after-cutover"), (3, "after-cutover")]] * self.args.tables
        self.match(self.new_targets, current, "new_target_update_delete_semantics")
        self.pause()
        advanced = self.positions()
        self.check("new_target_advanced_source_position", advanced != cutover)
        self.cmd([self.args.cli, "stop", "--time", "30", self.app])
        self.run_app(["--backup-file", "/backup/metadata.json"])
        backup = self.backups / "metadata.json"
        stored = json.loads(backup.read_text())
        own_versions = [v for v in stored["pipeline_versions"] if v["pipeline"] == self.pipeline_id]
        proof = next(v for v in own_versions if v["version"] == 1).get("cutover_checkpoint", "")
        self.check("backup7_retains_encrypted_cutover", stored["format_version"] == 7 and proof.startswith("enc:"))
        self.run_app(["--restore-file", "/backup/metadata.json"])
        self.run_app()
        self.http("POST", f"pipelines/{self.pipeline_id}/versions/1/rollback")
        self.check("restart_backup_rollback_restores_cutover_position", self.positions() == cutover)
        self.start()
        self.match(self.old_targets, current,
                   "rollback_replays_suffix_without_deleting_old_target")
        self.match(self.new_targets, current, "rollback_preserves_new_target_business_data")
        self.check("rollback_reconciles_business_keys_and_source_versions",
                   self.rows(self.old_targets) == self.rows(self.new_targets))
        self.pause()
        self.http("POST", f"pipelines/{self.pipeline_id}/checkpoint/reset")
        self.check("reset_clears_all_source_shard_positions", not self.positions())
        self.start()
        expected_replay = (2 if self.args.source == "mysql_snapshot_cdc" else 7) * self.args.tables
        self.wait("actual reset replay", lambda: self.detail()["stats"]["records_written"] >= expected_replay)
        self.match(self.old_targets, current,
                   "reset_replay_absorbs_duplicate_business_keys")
        replayed_rows = self.detail()["stats"]["records_written"]
        visible = self.rows(self.old_targets)
        duplicate_keys = sum(len(rows)-len({row[0] for row in rows}) for rows in visible)
        self.check("logical_duplicate_absorption", replayed_rows >= expected_replay and duplicate_keys == 0,
                   replayed_rows=replayed_rows, expected_replay_rows=expected_replay,
                   live_duplicate_keys=duplicate_keys, absorption_percent=100 if duplicate_keys == 0 else 0)
        self.pause()
        if self.args.faults:
            self.faults()

    def faults(self):
        self.start_sqlite_client()
        self.start()
        self.mutate(4, "before-crash")
        self.match(self.old_targets, [[(1, "updated-after-cutover"), (3, "after-cutover"), (4, "before-crash")]] * self.args.tables,
                   "pre_crash_current_content")
        self.wait("checkpoint before crash", lambda: len(self.positions()) == self.args.shards)
        written = self.detail()["stats"]["records_written"]
        self.hold_sqlite()
        try:
            before = self.positions()
            self.mutate(5, "acked-before-checkpoint")
            self.wait("sink ACK before checkpoint", lambda: self.detail()["stats"]["records_written"] > written)
            self.check("ack_before_checkpoint_barrier", self.positions() == before)
            self.cmd([self.args.cli, "kill", "--signal", "KILL", self.app])
        finally:
            self.release_sqlite()
        self.run_app()
        self.start()
        expected = [[(1, "updated-after-cutover"), (3, "after-cutover"), (4, "before-crash"), (5, "acked-before-checkpoint")]] * self.args.tables
        self.match(self.old_targets, expected, "ack_checkpoint_crash_replay_has_no_loss_or_live_duplicates")
        self.pause()
        self.start()
        self.cmd([self.args.cli, "network", "disconnect", "c7-fixtures", "c7-clickhouse"])
        self.disconnected = True
        self.mutate(6, "outage-dlq")
        # Native transport can retain an established socket until its bounded
        # write and single-row isolation timeouts expire. Observe those real
        # failures without changing the runtime retry or drain budgets.
        outage_begin = time.monotonic()
        self.wait("durable outage DLQ", lambda: len(self.http("GET", "dlq/" + self.pipeline_id)[1]["items"]) >= self.args.tables,
                  seconds=180 if self.args.protocol == "native" else 45)
        self.check("outage_reaches_durable_dlq", True, seconds=time.monotonic() - outage_begin)
        self.cmd([self.args.cli, "network", "connect", "--alias", "c7-clickhouse", "c7-fixtures", "c7-clickhouse"])
        self.disconnected = False
        self.pause()
        self.http("POST", "dlq/" + self.pipeline_id + "/replay")
        self.check("outage_dlq_replay_drains_backlog", not self.http("GET", "dlq/" + self.pipeline_id)[1]["items"])
        self.match(self.old_targets, [rows + [(6, "outage-dlq")] for rows in expected], "outage_replay_recovers_every_business_key")

    def start_sqlite_client(self):
        if self.args.backend != "sqlite":
            raise RuntimeError("ACK crash barrier is only selected for SQLite cases; other backend durability has separate conformance evidence")
        self.cmd([self.args.cli, "rm", "-f", "c7-sqlite-client"], check=False)
        self.cmd([self.args.cli, "run", "-d", "--name", "c7-sqlite-client", "--label", "openetl.task=ch-c7-20261211",
                  "--volumes-from", self.app, "docker.io/library/alpine:3.19", "sh", "-c", "apk add --no-cache sqlite && tail -f /dev/null"])
        self.wait("same-kernel SQLite client", lambda: self.cmd([self.args.cli, "exec", "--user", "1001", "c7-sqlite-client",
                  "sqlite3", "/app/data/etl.db", "SELECT 1"], check=False).returncode == 0)

    def hold_sqlite(self):
        self.lock = subprocess.Popen([self.args.cli, "exec", "--user", "1001", "-i", "c7-sqlite-client", "sqlite3", "/app/data/etl.db"],
                                     env=self.env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
        self.lock.stdin.write(".bail on\n.timeout 5000\nBEGIN IMMEDIATE;\nSELECT 'c7-lock-held';\n")
        self.lock.stdin.flush()
        ready, _, _ = select.select([self.lock.stdout], [], [], 10)
        if not ready or self.lock.stdout.readline().strip() != "c7-lock-held":
            raise RuntimeError("could not acquire checkpoint barrier")

    def release_sqlite(self):
        if self.lock:
            process, self.lock = self.lock, None
            process.communicate("ROLLBACK;\n.quit\n", timeout=10)
            if process.returncode:
                raise RuntimeError("checkpoint barrier failed")

    def close(self):
        self.release_sqlite()
        if self.disconnected:
            self.cmd([self.args.cli, "network", "connect", "--alias", "c7-clickhouse", "c7-fixtures", "c7-clickhouse"], check=False)
        for container in (self.app, "c7-sqlite-client"):
            logs = self.cmd([self.args.cli, "logs", container], check=False).stdout
            (self.out / (container + ".log")).write_text(self.safe(logs))
            self.cmd([self.args.cli, "rm", "-f", container], check=False)
        self.result["finished_at"] = time.time()
        self.result["passed"] = bool(self.result["checks"]) and all(c["passed"] for c in self.result["checks"]) and "error" not in self.result
        (self.out / "result.json").write_text(self.safe(json.dumps(self.result, indent=2)) + "\n")
        for file in self.backups.glob("*.json"):
            file.chmod(0o600)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", default="podman")
    parser.add_argument("--image", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--backend", choices=("sqlite", "mysql", "postgresql"), default="sqlite")
    parser.add_argument("--protocol", choices=("http", "native"), default="http")
    parser.add_argument("--source", choices=("mysql_cdc", "mysql_snapshot_cdc"), default="mysql_snapshot_cdc")
    parser.add_argument("--tables", type=int, choices=(1, 2), default=1)
    parser.add_argument("--shards", type=int, choices=(1, 2), default=1)
    parser.add_argument("--faults", action="store_true")
    args = parser.parse_args()
    harness = C7(args)
    try:
        harness.run()
    except Exception as error:
        harness.result["error"] = harness.safe(error)
        raise
    finally:
        harness.close()


if __name__ == "__main__":
    main()
