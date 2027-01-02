"""Candidate gates reject incomplete evidence and changed package bytes."""
import copy
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import tarfile
import tempfile
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import release_candidate as rc


class DorisBackendReadyTest(unittest.TestCase):
    def ready(self, data):
        helper = Path(__file__).with_name("doris-backend-ready.sh")
        return subprocess.run(["sh", "-c", '. "$1"; doris_backend_ready', "doris-ready", str(helper)],
                              input=data, text=True, capture_output=True).returncode == 0

    def test_heartbeat_without_storage_is_not_ready(self):
        header = "BackendId\tAlive\tAvailCapacity\tTotalCapacity\n"
        for row in ["1\ttrue\t0.000 B\t0.000 B\n", "1\ttrue\t0.000 B\t1.000 GB\n",
                    "1\tfalse\t1.000 GB\t2.000 GB\n", "1\ttrue\tN/A\t2.000 GB\n"]:
            self.assertFalse(self.ready(header + row))
        self.assertFalse(self.ready("BackendId\tAlive\n1\ttrue\n"))
        self.assertFalse(self.ready(""))

    def test_live_storage_report_is_ready_with_reordered_columns(self):
        self.assertTrue(self.ready("TotalCapacity\tBackendId\tAvailCapacity\tAlive\n2.000 GB\t1\t1.000 GB\ttrue\n"))


class PostgresFixtureReadyTest(unittest.TestCase):
    def probe(self, responses):
        source = Path(__file__).with_name("e2e-mysql-postgres.sh").read_text()
        start = source.index("wait_pg() {")
        function = source[start:source.index("\n}\n", start) + 3]
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder)
            (base / "responses.json").write_text(json.dumps(responses))
            (base / "state").write_text("0")
            responder = base / "responder.py"
            responder.write_text('''import json, os, sys
from pathlib import Path
base = Path(os.environ["SQL_READY_TEST_DIR"])
state = base / "state"
index = int(state.read_text())
state.write_text(str(index + 1))
args = sys.argv[1:]
tcp = ("-h" in args and args[args.index("-h") + 1] in ("127.0.0.1", "localhost"))
if "psql" not in args or not tcp:
    print("fixture requires an authenticated TCP SQL query", file=sys.stderr)
    sys.exit(1)
responses = json.loads((base / "responses.json").read_text())
value = responses[min(index, len(responses) - 1)]
sys.stdout.write(value.get("stdout", ""))
sys.stderr.write(value.get("stderr", ""))
sys.exit(value["exit"])
''')
            cli = base / "container-cli"
            cli.write_text('#!/bin/sh\nexec "$SQL_READY_TEST_PYTHON" "$SQL_READY_TEST_DIR/responder.py" "$@"\n')
            cli.chmod(0o755)
            env = dict(os.environ, SQL_READY_TEST_DIR=str(base), SQL_READY_TEST_PYTHON=sys.executable,
                       CONTAINER_CLI=str(cli), PG_CONTAINER="fixture")
            # Keep the production retry bound; remove wall-clock delay in this
            # failure/recovery test rather than changing the shipped function.
            result = subprocess.run(["sh", "-c", "sleep() { :; }\n" + function + "\nwait_pg"],
                                    env=env, text=True, capture_output=True, timeout=10)
            return result, int((base / "state").read_text())

    def test_empty_success_cannot_admit_postgres(self):
        result, calls = self.probe([{"exit": 0}, {"exit": 0, "stdout": "1\n"}])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreater(calls, 1)

    def test_failed_query_with_result_must_retry(self):
        result, calls = self.probe([{"exit": 1, "stdout": "1\n", "stderr": "FATAL: shutting down"},
                                    {"exit": 0, "stdout": "1\n"}])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreater(calls, 1)

    def test_timeout_reports_the_actual_postgres_failure(self):
        result, _ = self.probe([{"exit": 1, "stderr": "FATAL: the database system is shutting down"}])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TCP readiness timed out", result.stderr)
        self.assertIn("database system is shutting down", result.stderr)


def header(goos, arch):
    data = bytearray(1024)
    if goos == "linux":
        data[:6] = b"\x7fELF\x02\x01"
        data[18:20] = struct.pack("<H", {"amd64": 62, "arm64": 183}[arch])
    elif goos == "darwin":
        data[:4] = b"\xcf\xfa\xed\xfe"
        data[4:8] = struct.pack("<I", {"amd64": 0x1000007, "arm64": 0x100000C}[arch])
    else:
        data[:2] = b"MZ"
        data[60:64] = struct.pack("<I", 128)
        data[128:132] = b"PE\0\0"
        data[132:134] = struct.pack("<H", 0x8664)
    return bytes(data)


class CandidateGateTest(unittest.TestCase):
    version = "0.2.12-beta.28"
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        binaries, archives = [], []
        for variant in ("default", "extism"):
            for goos, arch in sorted(rc.PLATFORMS):
                member = "openetl-go" + ("-extism" if variant == "extism" else "") + (".exe" if goos == "windows" else "")
                name = variant + "_" + goos + "_" + arch + ".tar.gz"
                body = header(goos, arch) + variant.encode()
                with tarfile.open(self.base / name, "w:gz") as t:
                    for filename, content in [(member, body), ("manifest/config/config.yaml", b"etl: {}"), ("LICENSE", b"fixture")]:
                        info = tarfile.TarInfo(filename)
                        info.size = len(content)
                        t.addfile(info, io.BytesIO(content))
                archives.append({"path": name, "sha256": rc.sha(self.base / name)})
                binaries.append({"variant": variant, "goos": goos, "goarch": arch,
                                 "archive": name, "member": member, "sha256": hashlib.sha256(body).hexdigest()})
        config = json.dumps({"architecture": "amd64", "config": {"Labels": {
            "org.opencontainers.image.revision": "a" * 40, "org.opencontainers.image.version": self.version}},
            "rootfs": {"type": "layers", "diff_ids": []}}).encode()
        with tarfile.open(self.base / "candidate-image.tar", "w") as t:
            for filename, content in [("config.json", config),
                                      ("manifest.json", json.dumps([{"Config": "config.json", "Layers": []}]).encode())]:
                info = tarfile.TarInfo(filename)
                info.size = len(content)
                t.addfile(info, io.BytesIO(content))
        (self.base / "checksums.txt").write_text("".join(a["sha256"] + "  " + a["path"] + "\n" for a in archives))
        selected = next(b for b in binaries if (b["variant"], b["goos"], b["goarch"]) == ("default", "linux", "amd64"))
        build_end = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=5)).replace(microsecond=0).isoformat().replace("+00:00", "Z")
        self.data = {"format": "openetl-candidate/v1", "version": self.version, "source": {"commit": "a" * 40, "dirty": False},
                     "build": {"finished_at": build_end}, "binaries": binaries, "archives": archives,
                     "checksum_file": {"path": "checksums.txt", "sha256": rc.sha(self.base / "checksums.txt")},
                     "image": {"id": "sha256:" + hashlib.sha256(config).hexdigest(), "engine_id": "sha256:" + "b" * 64,
                               "architecture": "amd64", "archive": "candidate-image.tar",
                               "archive_sha256": rc.sha(self.base / "candidate-image.tar"), "binary_sha256": selected["sha256"]}}
        rc.save(self.base / "candidate.json", self.data)
        (self.base / "connector-evidence.json").write_text("{}")
        values = []
        for name in rc.REQUIRED:
            folder = rc.case_dir(self.base, name)
            folder.mkdir(parents=True)
            (folder / "command.log").write_text("synthetic test observation\n")
            if name == "tagged":
                (folder / "paths").mkdir()
                for path_id in rc.PATHS:
                    rc.save(folder / "paths" / (path_id + ".json"), {"result": "passed",
                            "checks": [{"name": n, "result": "passed"} for n in rc.DIAGNOSTIC_PATH_CHECKS.get(path_id, ())]})
            elif name in rc.P1 or name == "readiness":
                (folder / "probe").mkdir()
                (folder / "probe/result.json").write_text("{}")
                if name == "p1-health":
                    rc.save(folder / "probe/result.json", {"result": "passed",
                            "checks": [{"name": n, "result": "passed"} for n in rc.RUN_HISTORY_CHECKS]})
                if name == "first-sync":
                    (folder / "probe/core").mkdir()
                    core = {"result": "passed", "cleanup_passed": True, "image_id": self.data["image"]["engine_id"],
                            "image_config_digest": self.data["image"]["id"],
                            "executable_sha256": selected["sha256"], "checks": [{"name": n, "passed": True} for n in rc.FIRST_SYNC_CORE_CHECKS]}
                    rc.save(folder / "probe/core/result.json", core)
                    probe = {"result": "passed", "phase": "all", "cleanup_passed": True, "image_id": self.data["image"]["engine_id"],
                             "image_config_digest": self.data["image"]["id"],
                             "executable_sha256": selected["sha256"], "core_smoke_sha256": rc.sha(folder / "probe/core/result.json"),
                             "checks": [{"name": n, "result": "passed"} for n in rc.FIRST_SYNC_CHECKS]}
                    rc.save(folder / "probe/result.json", probe)
                if name == "multi-table":
                    probe = {"format": "openetl-multi-table-ui/v1", "result": "passed", "phase": "all", "cleanup_passed": True,
                             "image_id": self.data["image"]["engine_id"], "image_config_digest": self.data["image"]["id"],
                             "executable_sha256": selected["sha256"],
                             "checks": [{"name": n, "passed": True, "result": "passed"} for n in rc.MULTI_TABLE_CHECKS]}
                    rc.save(folder / "probe/result.json", probe)
            value = {"name": name, "source_commit": "a" * 40, "image_id": self.data["image"]["id"],
                     "execution_image_id": self.data["image"]["engine_id"], "execution_config_id": self.data["image"]["id"],
                     "binary_sha256": selected["sha256"], "started_at": rc.utc(), "finished_at": rc.utc(),
                     "result": "passed", "exit_code": 0, "log_sha256": rc.sha(folder / "command.log"),
                     "artifact_sha256": rc.case_artifact_hashes(folder, name)}
            rc.save(folder / "result.json", value)
            values.append(value)
        self.report = {"format": "openetl-candidate-certification/v1", "result": "passed",
                       "source_commit": "a" * 40, "candidate_sha256": rc.sha(self.base / "candidate.json"),
                       "image_id": self.data["image"]["id"], "image_binary_sha256": selected["sha256"],
                       "connector_evidence_sha256": rc.sha(self.base / "connector-evidence.json"),
                       "finished_at": rc.utc(), "cases": values}
        rc.save(self.base / "certification.json", self.report)

    def test_runtime_operations_missing_or_failed_checks_block(self):
        for name, relative in (("p1-health", "probe/result.json"),
                               ("tagged", "paths/ch_dedup_crash_window.json"),
                               ("tagged", "paths/ch_dedup_crash_window_multitable.json")):
            path = rc.case_dir(self.base, name) / relative
            original = json.loads(path.read_text())
            for mutation in ("missing", "failed"):
                value = copy.deepcopy(original)
                if mutation == "missing": value["checks"].pop()
                else: value["checks"][0]["result"] = "failed"
                rc.save(path, value)
                with self.assertRaisesRegex(ValueError, "runtime operations evidence is incomplete"):
                    rc.verify_runtime_operations(path.parents[1], name)
            rc.save(path, original)

    def test_release_identity_requires_exact_source_and_version(self):
        self.data["version"] = "0.2.12-beta.28"
        self.data["build"]["snapshot"] = False
        rc.save(self.base / "candidate.json", self.data)
        self.report["candidate_sha256"] = rc.sha(self.base / "candidate.json")
        rc.save(self.base / "certification.json", self.report)
        rc.verify(self.base, expected_source="a" * 40, expected_version="0.2.12-beta.28")
        for snapshot in (True, None):
            self.data["build"]["snapshot"] = snapshot
            rc.save(self.base / "candidate.json", self.data)
            self.report["candidate_sha256"] = rc.sha(self.base / "candidate.json")
            rc.save(self.base / "certification.json", self.report)
            with self.assertRaisesRegex(ValueError, "explicitly non-snapshot"):
                rc.verify(self.base, expected_source="a" * 40, expected_version="0.2.12-beta.28")
        self.data["build"]["snapshot"] = False
        rc.save(self.base / "candidate.json", self.data)
        self.report["candidate_sha256"] = rc.sha(self.base / "candidate.json")
        rc.save(self.base / "certification.json", self.report)
        for source in ("b" * 40, "main", "a" * 7):
            with self.assertRaisesRegex(ValueError, "expected exact source"):
                rc.verify(self.base, expected_source=source)
        for version in ("0.2.12-beta.28-SNAPSHOT", "0.2.12-beta.27"):
            with self.assertRaisesRegex(ValueError, "non-snapshot release version"):
                rc.verify(self.base, expected_version=version)
        (self.base / self.data["archives"][0]["path"]).write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "archive hash"):
            rc.verify(self.base, expected_source="a" * 40, expected_version="0.2.12-beta.28")

    def test_changed_archive_cannot_be_promoted(self):
        rc.verify(self.base)
        (self.base / self.data["archives"][0]["path"]).write_bytes(b"changed package")
        with self.assertRaisesRegex(ValueError, "archive hash"):
            rc.verify(self.base)

    def test_non_snapshot_version_cannot_relabel_saved_image(self):
        self.data["build"]["snapshot"] = False
        self.data["version"] = "0.2.12-beta.29"
        rc.save(self.base / "candidate.json", self.data)
        with self.assertRaisesRegex(ValueError, "non-snapshot image version mismatch"):
            rc.verify(self.base, expected_source="a" * 40, expected_version="0.2.12-beta.29")

    def test_changed_or_inconsistent_published_checksums_are_rejected(self):
        (self.base / "checksums.txt").write_text("0" * 64 + "  unrelated.tar.gz\n")
        with self.assertRaisesRegex(ValueError, "checksum file hash"):
            rc.verify(self.base)
        self.data["checksum_file"]["sha256"] = rc.sha(self.base / "checksums.txt")
        rc.save(self.base / "candidate.json", self.data)
        with self.assertRaisesRegex(ValueError, "checksum file does not match"):
            rc.candidate(self.base)

    def test_missing_or_skipped_mandatory_case_blocks(self):
        for result in ("skipped", "failed"):
            value = copy.deepcopy(self.report["cases"][0])
            value["result"] = result
            rc.save(rc.case_dir(self.base, value["name"]) / "result.json", value)
            with self.assertRaises(ValueError):
                rc.verify(self.base)
        (rc.case_dir(self.base, rc.REQUIRED[0]) / "result.json").unlink()
        with self.assertRaises(FileNotFoundError):
            rc.verify(self.base)

    def test_changed_logs_and_wrong_binary_fail_closed(self):
        (rc.case_dir(self.base, rc.REQUIRED[0]) / "command.log").write_text("replacement claim")
        with self.assertRaises(ValueError):
            rc.verify(self.base)
        data = copy.deepcopy(self.data)
        data["image"]["binary_sha256"] = "0" * 64
        rc.save(self.base / "candidate.json", data)
        with self.assertRaisesRegex(ValueError, "identities disagree"):
            rc.candidate(self.base)

    def test_unsafe_archive_member_is_rejected(self):
        path = self.base / "unsafe.tar.gz"
        with tarfile.open(path, "w:gz") as t:
            item = tarfile.TarInfo("../escape")
            item.size = 1
            t.addfile(item, io.BytesIO(b"x"))
        with self.assertRaisesRegex(ValueError, "unsafe"):
            rc.archive_binary(path, "openetl-go")

    def test_changed_path_or_probe_artifact_blocks_promotion(self):
        for name, relative in (("tagged", "paths/" + rc.PATHS[0] + ".json"),
                               ("p1-recovery", "probe/result.json")):
            with self.subTest(name=name):
                path = rc.case_dir(self.base, name) / relative
                original = path.read_bytes()
                path.write_text('{"result":"replacement"}')
                with self.assertRaisesRegex(ValueError, "mandatory evidence"):
                    rc.verify(self.base)
                path.write_bytes(original)

    def test_collect_time_cannot_renew_expired_case_evidence(self):
        name = rc.REQUIRED[0]
        value = copy.deepcopy(self.report["cases"][0])
        # A fresh aggregate timestamp cannot make an old execution current.
        value["started_at"] = value["finished_at"] = "2025-01-01T00:00:00Z"
        self.data["build"]["finished_at"] = "2024-12-31T00:00:00Z"
        rc.save(self.base / "candidate.json", self.data)
        rc.save(rc.case_dir(self.base, name) / "result.json", value)
        with self.assertRaisesRegex(ValueError, "evidence expired"):
            rc.reports(self.base, [name])

    def test_wrong_release_source_is_rejected_before_push(self):
        with patch.object(rc, "command") as command:
            command.return_value.stdout = "c" * 40
            with self.assertRaisesRegex(ValueError, "release tag"):
                rc.promote(self.base, "unused.example/fixture:v1", release_tag="v1")
            self.assertEqual(command.call_count, 1)
            self.assertEqual(command.call_args.args[0][:2], ["git", "rev-parse"])

    def test_provider_index_is_distinct_from_portable_configuration(self):
        observed = rc.image_archive_config(self.base / "candidate-image.tar")
        self.assertEqual(observed["id"], self.data["image"]["id"])
        self.assertNotEqual(observed["id"], self.data["image"]["engine_id"])

    def test_registry_configuration_change_is_rejected(self):
        with patch.object(rc, "load", return_value={"id": self.data["image"]["engine_id"]}), \
                patch.object(rc, "command") as command, \
                patch.object(rc, "config_of_image", return_value={"id": "sha256:" + "0" * 64}), \
                patch.object(rc, "cli", return_value="docker"):
            command.side_effect = lambda args: SimpleNamespace(
                stdout="v1: digest: sha256:" + "d" * 64 + " size: 100" if args[1] == "push" else json.dumps([{"Id": "sha256:" + "c" * 64}]), stderr="")
            with self.assertRaisesRegex(ValueError, "changed candidate image bytes"):
                rc.promote(self.base, "unused.example/fixture:v1")

    def test_push_without_authoritative_digest_is_rejected(self):
        with patch.object(rc, "load", return_value={"id": self.data["image"]["engine_id"]}), \
                patch.object(rc, "command", return_value=SimpleNamespace(stdout="cached RepoDigests are insufficient", stderr="")), \
                patch.object(rc, "cli", return_value="docker"):
            with self.assertRaisesRegex(ValueError, "one immutable digest"):
                rc.promote(self.base, "unused.example/fixture:v1")

    def test_expired_certificate_does_not_refresh_itself(self):
        self.report["finished_at"] = "2025-01-01T00:00:00Z"
        rc.save(self.base / "certification.json", self.report)
        with self.assertRaisesRegex(ValueError, "expired"):
            rc.verify(self.base)


    def test_partial_first_sync_cannot_certify(self):
        folder = rc.case_dir(self.base, "first-sync")
        path = folder / "probe/result.json"
        probe = json.loads(path.read_text())
        for phase in ("config", "verification", "recovery"):
            probe["phase"] = phase
            rc.save(path, probe)
            with self.assertRaisesRegex(ValueError, "partial"):
                rc.verify_first_sync_probe(folder, self.data)

    def test_multi_table_requires_all_acceptance_and_exact_executable(self):
        folder = rc.case_dir(self.base, "multi-table")
        path = folder / "probe/result.json"
        original = json.loads(path.read_text())
        rc.verify_multi_table_probe(folder, self.data, execution_image_id=self.data["image"]["engine_id"])
        for key, value in (("phase", "selection"), ("cleanup_passed", False), ("executable_sha256", "0" * 64), ("image_config_digest", self.data["image"]["engine_id"])):
            with self.subTest(key=key):
                probe = dict(original); probe[key] = value; rc.save(path, probe)
                with self.assertRaisesRegex(ValueError, "complete preserved app"):
                    rc.verify_multi_table_probe(folder, self.data, execution_image_id=self.data["image"]["engine_id"])
        probe = dict(original); probe["checks"] = original["checks"][:-1]; rc.save(path, probe)
        with self.assertRaisesRegex(ValueError, "complete preserved app"):
            rc.verify_multi_table_probe(folder, self.data)

    def test_first_sync_requires_core_and_actual_executable(self):
        folder = rc.case_dir(self.base, "first-sync")
        path = folder / "probe/result.json"
        probe = json.loads(path.read_text())
        probe["executable_sha256"] = "0" * 64
        rc.save(path, probe)
        with self.assertRaisesRegex(ValueError, "preserved app"):
            rc.verify_first_sync_probe(folder, self.data)
        probe["executable_sha256"] = self.data["image"]["binary_sha256"]
        probe["checks"].pop()
        rc.save(path, probe)
        with self.assertRaisesRegex(ValueError, "preserved app"):
            rc.verify_first_sync_probe(folder, self.data)

    def test_first_sync_requires_saved_configuration_with_a_distinct_provider_index(self):
        folder = rc.case_dir(self.base, "first-sync")
        parent_path, core_path = folder / "probe/result.json", folder / "probe/core/result.json"
        parent, core = json.loads(parent_path.read_text()), json.loads(core_path.read_text())
        self.assertNotEqual(parent["image_id"], parent["image_config_digest"])
        rc.verify_first_sync_probe(folder, self.data)
        for target in ("parent", "core"):
            for configuration in (None, self.data["image"]["engine_id"], "sha256:" + "0" * 64):
                with self.subTest(target=target, configuration=configuration):
                    next_parent, next_core = copy.deepcopy(parent), copy.deepcopy(core)
                    changed = next_parent if target == "parent" else next_core
                    if configuration is None:
                        changed.pop("image_config_digest")
                    else:
                        changed["image_config_digest"] = configuration
                    rc.save(core_path, next_core)
                    next_parent["core_smoke_sha256"] = rc.sha(core_path)
                    rc.save(parent_path, next_parent)
                    with self.assertRaises(ValueError):
                        rc.verify_first_sync_probe(folder, self.data)

    def test_first_sync_binds_core_and_ui_to_the_actual_execution_provider(self):
        folder = rc.case_dir(self.base, "first-sync")
        parent_path, core_path = folder / "probe/result.json", folder / "probe/core/result.json"
        parent, core = json.loads(parent_path.read_text()), json.loads(core_path.read_text())
        for target in ("parent", "core", "both"):
            with self.subTest(target=target):
                next_parent, next_core = copy.deepcopy(parent), copy.deepcopy(core)
                if target in ("parent", "both"):
                    next_parent["image_id"] = self.data["image"]["id"]
                if target in ("core", "both"):
                    next_core["image_id"] = self.data["image"]["id"]
                rc.save(core_path, next_core)
                next_parent["core_smoke_sha256"] = rc.sha(core_path)
                rc.save(parent_path, next_parent)
                with self.assertRaisesRegex(ValueError, "preserved app"):
                    rc.verify_first_sync_probe(folder, self.data, execution_image_id=self.data["image"]["engine_id"])

if __name__ == "__main__":
    unittest.main()
