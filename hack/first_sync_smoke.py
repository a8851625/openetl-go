#!/usr/bin/env python3
"""Real quickstart configuration and snapshot/CDC smoke, using owned resources.

Requires PyYAML and an already built complete app image. The actual Compose
model is resolved privately, then only resource names, ports, data mount and
restart policy are changed for isolation. No runtime execution is mocked.
"""

import argparse
import base64
import copy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid

import yaml

from release_candidate import image_archive_config


ROOT = Path(__file__).resolve().parents[1]
PIPELINE = "quickstart-orders-live"
FIELDS = ("id", "revision", "amount_cents", "note", "updated_at")


def digest_rows(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, ensure_ascii=False,
                                    separators=(",", ":")).encode()).hexdigest()


def snapshot_cdc_position(checkpoint):
    """Return the actual CDC coordinate, excluding checkpoint save metadata."""
    position = checkpoint.get("position")
    if isinstance(position, dict) and ("version" in position or "source" in position):
        if type(position.get("version")) is not int or position["version"] != 1 or position.get("state"):
            raise RuntimeError("not the stateless v1 checkpoint envelope used by first-sync")
        position = position.get("source")
    if not isinstance(position, dict) or position.get("phase") != "cdc" or not isinstance(position.get("file"), str) or not position["file"] \
            or type(position.get("pos")) is not int or not 0 < position["pos"] < 2**32:
        raise RuntimeError("first-sync requires a valid durable MySQL CDC file/position")
    return {key: position[key] for key in ("phase", "file", "pos")}


def encrypted_specs(database, secret_values):
    ciphers = []
    with sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True) as db:
        for (table,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'"):
            quote = lambda value: '"' + value.replace('"', '""') + '"'
            columns = [r[1] for r in db.execute("PRAGMA table_info(" + quote(table) + ")")]
            for column in columns:
                if "spec" not in column.lower():
                    continue
                for (value,) in db.execute("SELECT " + quote(column) + " FROM " + quote(table)):
                    if not isinstance(value, str):
                        continue
                    if any(secret in value for secret in secret_values):
                        raise RuntimeError("plaintext credential found in a persisted spec")
                    if value.startswith("enc:"):
                        ciphers.append(value)
    return sorted(ciphers)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def literal_model(value):
    # compose config has already expanded variables. Preserve the remaining
    # container-shell dollar signs through the second Compose invocation.
    if isinstance(value, str):
        return value.replace("$", "$$")
    if isinstance(value, list):
        return [literal_model(v) for v in value]
    if isinstance(value, dict):
        return {k: literal_model(v) for k, v in value.items()}
    return value


def normalize_compose_commands(model, provider):
    """Decode retained Compose escapes before the isolated model is rendered."""
    docker_compose = "docker compose version" in provider.lower()
    if not docker_compose and "podman-compose version" not in provider.lower():
        raise RuntimeError("unknown Compose config dollar-escaping contract")
    if not docker_compose:
        return model
    def decode(value):
        if isinstance(value, str):
            return value.replace("$$", "$")
        if isinstance(value, list):
            return [decode(item) for item in value]
        return value
    for service in model["services"].values():
        for key in ("command", "entrypoint"):
            if key in service:
                service[key] = decode(service[key])
        if "healthcheck" in service and "test" in service["healthcheck"]:
            service["healthcheck"]["test"] = decode(service["healthcheck"]["test"])
    return model


def absolute_bind(volume):
    """Preserve the original Compose directory when isolating its resolved model."""
    if isinstance(volume, dict):
        result = copy.deepcopy(volume)
        if result.get("type") == "bind":
            result["source"] = str((ROOT / result["source"]).resolve())
        return result
    parts = volume.split(":")
    source = parts[0]
    if source.startswith((".", "/")) or "/" in source:
        parts[0] = str((ROOT / source).resolve())
    return ":".join(parts)


class FirstSync:
    def __init__(self, cli, image, out):
        self.cli, self.image, self.out = cli, image, out
        self.private = Path(tempfile.mkdtemp(prefix="openetl-first-sync-"))
        self.project = "openetl-first-sync-" + uuid.uuid4().hex[:12]
        self.token = secrets.token_hex(32)
        self.key = base64.b64encode(secrets.token_bytes(32)).decode()
        self.mysql_password = secrets.token_hex(16)
        self.source_password = secrets.token_hex(16)
        self.ch_password = secrets.token_hex(16)
        self.secrets = [self.token, self.key, self.mysql_password,
                        self.source_password, self.ch_password]
        self.env = dict(os.environ, CONTAINER_CLI=cli)
        self.inputs = {
            "ETL_API_TOKEN": self.token, "ETL_SPEC_ENCRYPTION_KEY": self.key,
            "QUICKSTART_MYSQL_ROOT_PASSWORD": self.mysql_password,
            "QUICKSTART_MYSQL_PASSWORD": self.source_password,
            "QUICKSTART_CLICKHOUSE_PASSWORD": self.ch_password,
        }
        self.env.update(self.inputs)
        self.env_file = self.private / ".env"
        self.env_file.write_text("".join(k + "=" + v + "\n" for k, v in self.inputs.items()))
        self.env_file.chmod(0o600)
        self.stack_file = self.private / "compose.yaml"
        self.port, self.direct_port = free_port(), free_port()
        self.url = "http://127.0.0.1:" + str(self.port)
        self.receipt = {
            "format": "openetl-first-sync-smoke/v1",
            "scope": "complete-app standalone/sqlite mysql_snapshot_cdc->clickhouse-http",
            "project": self.project, "checks": [],
        }
        self.log = self.out / "commands.log"
        self.model = None
        self.started = False

    def safe(self, value):
        text = str(value)
        for secret in self.secrets:
            text = text.replace(secret, "[REDACTED]")
        return text

    def command(self, argv, check=True):
        result = subprocess.run(argv, cwd=ROOT, env=self.env, capture_output=True,
                                text=True, timeout=240)
        with self.log.open("a") as log:
            log.write(self.safe(" ".join(argv)) + " -> exit " + str(result.returncode) + "\n")
            if result.returncode:
                log.write(self.safe(result.stderr[-12000:]) + "\n")
        if check and result.returncode:
            raise RuntimeError(self.safe(result.stderr[-4000:]) or
                               "command failed: " + self.safe(argv))
        return result

    def compose(self, *args, check=True):
        return self.command([self.cli, "compose", "--env-file", str(self.env_file),
                             "-f", str(self.stack_file), "-p", self.project, *args], check)

    def save_model(self):
        self.stack_file.write_text(yaml.safe_dump(literal_model(self.model), sort_keys=False))
        self.stack_file.chmod(0o600)

    def capture_image_identity(self):
        # Docker 29 may inspect an OCI index ID. The saved configuration binds
        # all application filesystem layers independently of that provider ID.
        engine_id = self.command(
            [self.cli, "image", "inspect", "--format", "{{.Id}}", self.image]).stdout.strip()
        archive = self.private / "complete-app-image.tar"
        args = [self.cli, "save", "-o", str(archive)]
        if Path(self.cli).name == "podman":
            args += ["--format", "docker-archive"]
        try:
            self.command([*args, self.image])
            config = image_archive_config(archive)
        finally:
            archive.unlink(missing_ok=True)
        self.receipt.update(image_id=engine_id, image_config_digest=config["id"])

    def prepare(self):
        resolved = self.command([
            self.cli, "compose", "--env-file", str(self.env_file), "-p", self.project,
            "-f", str(ROOT / "docker-compose.quickstart.yml"), "config"])
        self.model = yaml.safe_load(resolved.stdout)
        provider = self.command([self.cli, "compose", "version"]).stdout
        self.model = normalize_compose_commands(self.model, provider)
        self.receipt["compose_provider"] = self.safe(provider.strip())
        assert set(self.model["services"]) == {"mysql", "clickhouse", "etl"}
        app = self.model["services"]["etl"]
        assert app["environment"]["ETL_API_TOKEN"] == self.token
        assert app["environment"]["ETL_SPEC_ENCRYPTION_KEY"] == self.key
        assert str(app["environment"]["ETL_RESTORE_STRICT"]).lower() == "true"
        self.check("resolved_token_key_and_restore_policy", True)
        self.model.pop("name", None)
        for name, svc in self.model["services"].items():
            svc["container_name"] = self.project + "-" + name
            svc["restart"] = "no"
            # json-file is supported by both engines and lets a remote Podman
            # client collect stopped-container logs without host journal APIs.
            svc["logging"] = {"driver": "json-file"}
            svc.pop("ports", None)
            svc["volumes"] = [absolute_bind(v) for v in svc.get("volumes", [])]
        app.pop("build", None)
        app["image"] = self.image
        app["ports"] = [f"127.0.0.1:{self.port}:8000",
                        f"127.0.0.1:{self.direct_port}:8001"]
        data = self.private / "data"
        data.mkdir(mode=0o777)
        data.chmod(0o777)
        volumes = []
        for v in app.get("volumes", []):
            target = v.get("target") if isinstance(v, dict) else v.split(":")[1]
            if target == "/app/data":
                volumes.append(str(data) + ":/app/data")
            else:
                volumes.append(v)
        app["volumes"] = volumes
        for name, volume in self.model.get("volumes", {}).items():
            if volume is None:
                volume = {}
                self.model["volumes"][name] = volume
            volume["name"] = self.project + "-" + name
            assert not volume.get("external")
        for name, network in self.model.get("networks", {}).items():
            if network is None:
                network = {}
                self.model["networks"][name] = network
            network["name"] = self.project + "-" + name
            assert not network.get("external")
        self.save_model()
        self.capture_image_identity()
        self.receipt["compose_sha256"] = hashlib.sha256(
            (ROOT / "docker-compose.quickstart.yml").read_bytes()).hexdigest()
        self.receipt["spec_sha256"] = hashlib.sha256(
            (ROOT / "pipes-quickstart/first-sync/mysql-orders-to-clickhouse.yaml").read_bytes()).hexdigest()

    def check(self, name, passed, **facts):
        self.receipt["checks"].append({"name": name, "passed": bool(passed), **facts})
        print(("PASS " if passed else "FAIL ") + name, flush=True)
        if not passed:
            raise RuntimeError(name)

    def capture_executable(self):
        binary_path = self.env.get("OPENETL_IMAGE_BINARY", "/app/main")
        actual = self.private / "complete-app-executable"
        self.command([self.cli, "cp", self.project + "-etl:" + binary_path, str(actual)])
        checksum = hashlib.sha256(actual.read_bytes()).hexdigest()
        running = self.command([self.cli, "exec", self.project + "-etl", "sha256sum", "/proc/1/exe"]).stdout.split()[0]
        expected = self.env.get("E2E_EXPECTED_BINARY_SHA256", checksum)
        self.receipt.update(executable_path=binary_path, executable_sha256=checksum)
        self.check("running_process_matches_preserved_complete_app", checksum == running == expected)

    def api(self, path, token="valid"):
        headers = {}
        if token is not None:
            headers["X-API-Token"] = self.token if token == "valid" else token
        request = urllib.request.Request(self.url + "/api/v2/" + path, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as err:
            body = err.read().decode(errors="replace")
            try:
                body = json.loads(body)
            except json.JSONDecodeError:
                pass
            return err.code, body
        except (OSError, urllib.error.URLError):
            return 0, None

    def wait_ready(self, pipeline_name=PIPELINE):
        deadline = time.monotonic() + 120
        last = {"pipeline_name": pipeline_name}
        while time.monotonic() < deadline:
            code, body = self.api("health", None)
            last.update(health_http_status=code, health_status=body.get("status") if isinstance(body, dict) else None)
            if code == 200 and isinstance(body, dict) and body.get("status") == "ok":
                code, listed = self.api("pipelines")
                rows = listed.get("pipelines", []) if isinstance(listed, dict) else []
                for pipeline in rows:
                    if pipeline.get("name") != pipeline_name:
                        continue
                    last["pipeline_status"] = pipeline.get("status")
                    if pipeline.get("status") == "running":
                        return
                    if pipeline.get("status") in ("failed", "restore_failed"):
                        raise RuntimeError(self.safe(pipeline.get("stats", {})))
            status = self.command([self.cli, "inspect", "--format", "{{.State.Status}}",
                                   self.project + "-etl"], check=False)
            if status.returncode == 0 and status.stdout.strip() == "exited":
                raise RuntimeError("app exited before health/authorized API readiness")
            time.sleep(.5)
        self.receipt.setdefault("readiness_failures", []).append(last)
        raise RuntimeError("app did not become ready: " + self.safe(last))

    def source(self, query, check=True):
        return self.command([self.cli, "exec", "-e", "MYSQL_PWD=" + self.mysql_password,
                             self.project + "-mysql", "mysql", "-u", "root",
                             "--batch", "--raw", "--skip-column-names", "-e", query], check)

    def target(self, query, check=True):
        return self.command([self.cli, "exec", self.project + "-clickhouse",
                             "clickhouse-client", "--user", "default",
                             "--password", self.ch_password, "--query", query], check)

    @staticmethod
    def normalize(output):
        rows = []
        for line in output.splitlines():
            if not line:
                continue
            item = json.loads(line)
            row = {k: item[k] for k in FIELDS}
            for k in ("id", "revision", "amount_cents"):
                row[k] = int(row[k])
            # This declared demo profile uses UTC on both database services.
            # Preserve precision: .000 and seconds are equal, nonzero
            # microsecond differences must remain visible.
            timestamp = datetime.fromisoformat(row["updated_at"])
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=timezone.utc)
            row["updated_at"] = timestamp.astimezone(timezone.utc).isoformat(
                timespec="microseconds")
            rows.append(row)
        return sorted(rows, key=lambda row: row["id"])

    def source_rows(self):
        query = """SELECT JSON_OBJECT('id',id,'revision',revision,
                   'amount_cents',amount_cents,'note',note,
                   'updated_at',DATE_FORMAT(updated_at,'%Y-%m-%d %H:%i:%s.%f'))
                   FROM dzh3136_go.orders ORDER BY id"""
        return self.normalize(self.source(query).stdout)

    def target_rows(self):
        query = """SELECT id,revision,amount_cents,note,toString(updated_at) AS updated_at
                   FROM dzh3136_go.orders_current FINAL WHERE _is_deleted=0
                   ORDER BY id SETTINGS optimize_move_to_prewhere=0 FORMAT JSONEachRow"""
        result = self.target(query, check=False)
        return self.normalize(result.stdout) if result.returncode == 0 else None

    def wait_rows(self, expected, label):
        deadline = time.monotonic() + 120
        got = None
        while time.monotonic() < deadline:
            got = self.target_rows()
            if got == expected:
                self.check(label, True, rows=len(expected),
                           source_sha256=digest_rows(expected), target_sha256=digest_rows(got))
                return
            time.sleep(.5)
        source_by_key = {r["id"]: r for r in expected}
        target_by_key = {} if got is None else {r["id"]: r for r in got}
        differing = sorted(k for k in source_by_key.keys() | target_by_key.keys()
                           if source_by_key.get(k) != target_by_key.get(k))
        fields = {str(k): [field for field in FIELDS
                          if source_by_key.get(k, {}).get(field) !=
                          target_by_key.get(k, {}).get(field)] for k in differing[:20]}
        self.check(label, False, expected_rows=len(expected),
                   observed_rows=None if got is None else len(got),
                   differing_keys=differing[:20], differing_fields=fields)

    def cipher_snapshot(self, label):
        self.compose("stop", "etl")
        destination = self.private / (label + "-state")
        destination.mkdir(mode=0o700)
        # A stopped process can leave committed transactions in SQLite WAL.
        # Copy its entire owned data directory; main.db alone is not a backup.
        self.command([self.cli, "cp", self.project + "-etl:/app/data/.", str(destination)])
        ciphers = encrypted_specs(destination / "etl.db", [self.source_password, self.ch_password])
        self.check(label + "_encrypted_spec", bool(ciphers), encrypted_values=len(ciphers))
        return ciphers

    def recreate(self, key=None, password=None):
        env = self.model["services"]["etl"]["environment"]
        env["ETL_SPEC_ENCRYPTION_KEY"] = key or self.key
        env["QUICKSTART_MYSQL_PASSWORD"] = password or self.source_password
        self.save_model()
        self.compose("up", "-d", "--no-deps", "--force-recreate", "etl")

    def run(self):
        self.prepare()
        self.started = True
        if Path(self.cli).name == "podman":
            self.compose("up", "-d", "mysql", "clickhouse")
            for name in ("mysql", "clickhouse"):
                deadline = time.monotonic() + 120
                while self.command([self.cli, "healthcheck", "run", self.project + "-" + name], check=False).returncode != 0:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("actual " + name + " healthcheck did not pass")
                    time.sleep(.5)
        self.compose("up", "-d")
        self.wait_ready()
        unauth, _ = self.api("pipelines", None)
        bad, _ = self.api("pipelines", "wrong-first-sync-token")
        good, pipelines = self.api("pipelines")
        self.check("token_authentication", (unauth, bad, good) == (401, 401, 200))
        source = self.source_rows()
        self.check("100_rows_preexist", len(source) == 100 and
                   [r["id"] for r in source] == list(range(1, 101)))
        self.wait_rows(source, "initial_full_snapshot_matches_all_fields")
        self.source("""INSERT INTO dzh3136_go.orders VALUES
                    (101,1,10100,'order-101','2026-11-28 00:00:00');
                    UPDATE dzh3136_go.orders SET revision=2,amount_cents=2999,
                    note='updated-order-1',updated_at='2026-11-28 01:00:00' WHERE id=1;
                    DELETE FROM dzh3136_go.orders WHERE id=2;""")
        changed = self.source_rows()
        self.wait_rows(changed, "insert_update_delete_matches_all_fields")
        self.capture_executable()
        self.cipher_snapshot("before_restart")
        self.recreate()
        self.wait_ready()
        self.wait_rows(changed, "same_key_restart_preserves_data")
        self.source("""INSERT INTO dzh3136_go.orders VALUES
                    (102,1,10200,'order-102','2026-11-28 00:00:00');""")
        resumed = self.source_rows()
        self.wait_rows(resumed, "cdc_continues_after_restart")
        before = self.cipher_snapshot("before_wrong_key")
        wrong = base64.b64encode(secrets.token_bytes(32)).decode()
        self.secrets.append(wrong)
        self.recreate(key=wrong)
        deadline = time.monotonic() + 45
        rejected = False
        code = 0
        while time.monotonic() < deadline:
            logs = self.command([self.cli, "logs", self.project + "-etl"], check=False)
            explicit_failure = "ciphertext authentication failed" in logs.stdout + logs.stderr
            code, body = self.api("health", None)
            not_ready = code != 200 or not isinstance(body, dict) or body.get("status") != "ok"
            if explicit_failure and not_ready:
                rejected = True
                break
            time.sleep(.5)
        self.check("wrong_key_not_reported_ready", rejected, http_status=code,
                   ciphertext_failure_observed=rejected)
        after = self.cipher_snapshot("after_wrong_key")
        self.check("wrong_key_preserves_encrypted_spec", before == after)
        self.recreate()
        self.wait_ready()
        self.wait_rows(resumed, "original_key_recovers_existing_state")
        original_volumes = copy.deepcopy(self.model["services"]["etl"]["volumes"])
        bad_data = self.private / "bad-credentials-data"
        bad_data.mkdir(mode=0o777)
        bad_data.chmod(0o777)
        self.model["services"]["etl"]["volumes"] = [
            str(bad_data) + ":/app/data" if (
                v.get("target") if isinstance(v, dict) else v.split(":")[1]) == "/app/data"
            else v for v in original_volumes]
        wrong_password = secrets.token_hex(16)
        self.secrets.append(wrong_password)
        self.recreate(password=wrong_password)
        deadline = time.monotonic() + 45
        denied = False
        while time.monotonic() < deadline:
            logs = self.command([self.cli, "logs", self.project + "-etl"], check=False)
            if "Access denied" in logs.stdout + logs.stderr:
                denied = True
                break
            time.sleep(.5)
        self.check("incorrect_source_credentials_report_access_denied", denied)
        self.model["services"]["etl"]["volumes"] = original_volumes
        self.recreate()
        self.wait_ready()
        self.wait_rows(resumed, "correct_credentials_recover_preserved_state")
        self.check("original_key_preserved", self.env_file.read_text().split(
            "ETL_SPEC_ENCRYPTION_KEY=", 1)[1].splitlines()[0] == self.key)
        self.receipt["result"] = "passed"

    def close(self):
        self.receipt["cleanup_passed"] = not self.started
        if self.started:
            for name in ("mysql", "clickhouse", "etl"):
                try:
                    result = self.command([self.cli, "logs", self.project + "-" + name], check=False)
                    (self.out / (name + ".log")).write_text(self.safe(result.stdout + result.stderr))
                    if result.returncode:
                        raise RuntimeError("could not collect " + name + " container logs")
                except Exception as error:
                    self.receipt["log_collection_error"] = self.safe(error)
                    self.receipt["result"] = "failed"
            if self.receipt.get("result") != "passed":
                for name in ("mysql", "clickhouse"):
                    try:
                        health = self.command([self.cli, "inspect", "--format", "{{json .State.Health}}", self.project + "-" + name], check=False)
                        (self.out / (name + "-health.json")).write_text(self.safe(health.stdout + health.stderr))
                    except Exception as error:
                        self.receipt[name + "_health_collection_error"] = self.safe(error)
                try:
                    errors = self.command([self.cli, "exec", self.project + "-clickhouse", "tail", "-n", "80", "/var/log/clickhouse-server/clickhouse-server.err.log"], check=False)
                    (self.out / "clickhouse-errors.log").write_text(self.safe(errors.stdout + errors.stderr))
                except Exception as error:
                    self.receipt["clickhouse_error_collection_failed"] = self.safe(error)
            try:
                cleanup = self.compose("down", "-v", "--remove-orphans", check=False)
                self.receipt["cleanup_passed"] = cleanup.returncode == 0
            except Exception as error:
                self.receipt["cleanup_error"] = self.safe(error)
        if not self.receipt["cleanup_passed"]:
            self.receipt["result"] = "failed"
        serialized = self.safe(json.dumps(self.receipt, indent=2))
        (self.out / "result.json").write_text(serialized + "\n")
        if self.receipt["cleanup_passed"]:
            shutil.rmtree(self.private)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", default=os.getenv("CONTAINER_CLI", "docker"))
    parser.add_argument("--image", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    test = FirstSync(args.cli, args.image, args.out)
    try:
        test.run()
    except Exception as error:
        test.receipt["result"] = "failed"
        test.receipt["error"] = test.safe(error)
        print("ERROR " + test.safe(error), flush=True)
    finally:
        test.close()
    return 0 if test.receipt["result"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
