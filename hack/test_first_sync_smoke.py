"""Credential installation and first-sync comparison regression checks."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import shutil
import sqlite3
import tempfile
import tarfile
import unittest

from first_sync_smoke import FirstSync, ROOT, absolute_bind, literal_model, encrypted_specs, snapshot_cdc_position, normalize_compose_commands
from first_sync_ui_e2e import FirstSyncUI


class QuickstartCredentialsTest(unittest.TestCase):
    def invoke(self, file, env=None):
        return subprocess.run([str(ROOT / "hack/quickstart-env.sh"), str(file)],
                              capture_output=True, text=True, env=env, timeout=15)

    def test_credentials_are_private_and_survive_concurrent_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / ".env"
            with ThreadPoolExecutor(max_workers=4) as executor:
                results = list(executor.map(lambda _: self.invoke(file), range(4)))
            self.assertEqual([r.returncode for r in results], [0] * 4)
            original = file.read_bytes()
            values = dict(line.split("=", 1) for line in original.decode().splitlines())
            self.assertRegex(values["ETL_API_TOKEN"], re.compile(r"^[0-9a-f]{64}$"))
            self.assertEqual(len(base64.b64decode(values["ETL_SPEC_ENCRYPTION_KEY"], validate=True)), 32)
            self.assertEqual(stat.S_IMODE(file.stat().st_mode), 0o600)
            for result in results:
                for secret in values.values():
                    self.assertNotIn(secret, result.stdout + result.stderr)
            self.assertEqual(self.invoke(file).returncode, 0)
            self.assertEqual(file.read_bytes(), original)
            self.assertEqual(list(Path(directory).iterdir()), [file])

    def test_random_generation_failure_leaves_no_partial_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            executable = folder / "openssl"
            executable.write_text("#!/bin/sh\nexit 7\n")
            executable.chmod(0o700)
            file = folder / ".env"
            result = self.invoke(file, dict(os.environ, PATH=directory + ":" + os.environ["PATH"]))
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(file.exists())
            self.assertEqual(list(folder.iterdir()), [executable])


class FirstSyncComparisonTest(unittest.TestCase):
    def test_ui_start_preserves_the_execution_provider_identity(self):
        probe = FirstSyncUI.__new__(FirstSyncUI)
        probe.phase, probe.receipt = "config", {}
        engine_id, config_id = "sha256:" + "b" * 64, "sha256:" + "c" * 64
        probe.prepare = lambda: probe.receipt.update(image_id=engine_id, image_config_digest=config_id)
        class BeforeContainerStart(Exception):
            pass
        def compose(*args):
            raise BeforeContainerStart()
        probe.compose = compose
        with self.assertRaises(BeforeContainerStart):
            probe.run()
        self.assertEqual(probe.receipt["image_id"], engine_id)
        self.assertEqual(probe.receipt["image_config_digest"], config_id)

    def test_image_configuration_is_read_from_saved_bytes_using_the_requested_provider(self):
        config = json.dumps({"architecture": "amd64", "config": {}, "rootfs": {"diff_ids": ["sha256:" + "a" * 64]}}).encode()
        expected = "sha256:" + hashlib.sha256(config).hexdigest()
        engine_id = "sha256:" + "b" * 64
        for provider in ("docker", "podman"):
            with self.subTest(provider=provider), tempfile.TemporaryDirectory() as directory:
                test = FirstSync.__new__(FirstSync)
                test.cli, test.image, test.private, test.receipt = provider, "owned-app", Path(directory), {}
                calls = []
                def command(args):
                    calls.append(args)
                    if args[1] == "save":
                        destination = args[args.index("-o") + 1]
                        with tarfile.open(destination, "w") as archive:
                            for name, body in (("config.json", config), ("manifest.json", b'[{"Config":"config.json","Layers":[]}]')):
                                info = tarfile.TarInfo(name)
                                info.size = len(body)
                                archive.addfile(info, io.BytesIO(body))
                        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
                    return subprocess.CompletedProcess(args, 0, stdout=engine_id + "\n", stderr="")
                test.command = command
                test.capture_image_identity()
                self.assertEqual(test.receipt["image_id"], engine_id)
                self.assertEqual(test.receipt["image_config_digest"], expected)
                self.assertNotEqual(engine_id, expected)
                self.assertTrue(all(call[0] == provider for call in calls))
                self.assertEqual("--format" in calls[-1], provider == "podman")
                self.assertFalse((Path(directory) / "complete-app-image.tar").exists())

    def test_compose_config_escapes_execute_same_container_commands(self):
        docker = {"services": {"db": {"healthcheck": {"test": ["CMD-SHELL", 'test "$$(cat /proc/1/comm)" = server && echo "$$DB_PASSWORD"']}, "command": 'echo "$$$$"', "environment": {"PASSWORD": "literal$$value"}}}}
        podman = {"services": {"db": {"healthcheck": {"test": ["CMD-SHELL", 'test "$(cat /proc/1/comm)" = server && echo "$DB_PASSWORD"']}, "command": 'echo "$$"', "environment": {"PASSWORD": "literal$$value"}}}}
        self.assertEqual(normalize_compose_commands(docker, "Docker Compose version v5.8.1"), normalize_compose_commands(podman, "podman-compose version 1.6.0"))
        rendered = literal_model(docker)
        self.assertIn('"$$(cat', rendered['services']['db']['healthcheck']['test'][1])
        self.assertNotIn('"$$$$(cat', rendered['services']['db']['healthcheck']['test'][1])
        self.assertEqual(rendered['services']['db']['environment']['PASSWORD'], "literal$$$$value")

    def test_unknown_compose_escaping_contract_cannot_guess_config(self):
        with self.assertRaises(RuntimeError):
            normalize_compose_commands({"services": {}}, "unidentified provider")

    def test_checkpoint_metadata_refresh_cannot_look_like_source_progress(self):
        position = {"phase": "cdc", "file": "mysql-bin.000003", "pos": 120}
        before = {"timestamp": "old", "generation": 2, "position": {"version": 1, "source": position, "sink_commit": {"at": "old"}}}
        after = {"timestamp": "new", "generation": 3, "position": {"version": 1, "source": position, "sink_commit": {"at": "new"}}}
        self.assertEqual(snapshot_cdc_position(before), snapshot_cdc_position(after))
        advanced = {"position": {**position, "pos": 121}}
        self.assertNotEqual(snapshot_cdc_position(before), snapshot_cdc_position(advanced))

    def test_unknown_or_invalid_checkpoint_cannot_certify_a_cdc_boundary(self):
        good = {"phase": "cdc", "file": "mysql-bin.000003", "pos": 120}
        for position in (None, {}, {**good, "phase": "snapshot"}, {**good, "pos": 0}, {**good, "pos": True},
                         {**good, "pos": 2**32}, {"version": 2, "source": good}, {"version": 1, "source": None},
                         {"version": 1, "source": good, "state": {"window": "snapshot"}}):
            with self.assertRaises(RuntimeError):
                snapshot_cdc_position({"position": position})

    def test_cipher_inspection_includes_committed_wal_transactions(self):
        with tempfile.TemporaryDirectory() as directory:
            original = Path(directory) / "original.db"
            snapshot = Path(directory) / "snapshot.db"
            main_only = Path(directory) / "main-only.db"
            with sqlite3.connect(original) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute("CREATE TABLE pipelines(spec_yaml TEXT)")
                db.execute("INSERT INTO pipelines VALUES('enc:v1:fixture')")
                db.commit()
                shutil.copyfile(original, main_only)
                self.assertEqual(encrypted_specs(main_only, []), [])
                shutil.copyfile(original, snapshot)
                shutil.copyfile(str(original) + "-wal", str(snapshot) + "-wal")
                self.assertEqual(encrypted_specs(snapshot, []), ["enc:v1:fixture"])

    def row(self, timestamp, note=None):
        return json.dumps({"id": "10", "revision": 1, "amount_cents": 100,
                           "note": note, "updated_at": timestamp})

    def test_timestamp_formatting_does_not_hide_precision_or_null_differences(self):
        source = FirstSync.normalize(self.row("2026-11-28 00:00:00"))
        self.assertEqual(source, FirstSync.normalize(self.row("2026-11-28 00:00:00.000")))
        self.assertNotEqual(source, FirstSync.normalize(self.row("2026-11-28 00:00:00.000001")))
        self.assertNotEqual(source, FirstSync.normalize(self.row("2026-11-28 00:00:00", "")))

    def test_isolation_preserves_bind_mount_origin_and_shell_dollar_signs(self):
        volume = {"type": "bind", "source": "./testdata/first-sync/mysql", "target": "/init"}
        isolated = absolute_bind(volume)
        self.assertEqual(isolated["source"], str(ROOT / "testdata/first-sync/mysql"))
        self.assertEqual(volume["source"], "./testdata/first-sync/mysql")
        self.assertEqual(absolute_bind("./pipes-quickstart/first-sync:/app/pipes:ro"),
                         str(ROOT / "pipes-quickstart/first-sync") + ":/app/pipes:ro")
        self.assertEqual(literal_model({"healthcheck": ["mysql -p$MYSQL_ROOT_PASSWORD"]}),
                         {"healthcheck": ["mysql -p$$MYSQL_ROOT_PASSWORD"]})


if __name__ == "__main__":
    unittest.main()
