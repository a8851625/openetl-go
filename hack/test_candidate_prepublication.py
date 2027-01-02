"""Real cross-platform compile/package checks and fail-closed evidence staging."""
import copy
import functools
import json
from pathlib import Path
import platform
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import candidate_prepublication as pre
import release_candidate as rc


class PrepublicationTest(unittest.TestCase):
    version = "0.2.12-beta.28"
    def test_real_versioned_bytes_in_all_ten_archives_without_tags(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = root / "candidate"
            base.mkdir()
            (root / "go.mod").write_text("module github.com/a8851625/openetl-go\n\ngo 1.24.0\n")
            (root / "internal/consts").mkdir(parents=True)
            (root / "internal/consts/version.go").write_text("package consts\nvar Version, BuildCommit string\n")
            (root / "main.go").write_text('package main\nimport ("fmt"; "github.com/a8851625/openetl-go/internal/consts")\n'
                                         'func main() { fmt.Println(consts.Version, consts.BuildCommit) }\n')
            (root / "manifest/config").mkdir(parents=True)
            (root / "manifest/config/config.yaml").write_text("etl: {}\n")
            (root / "LICENSE").write_text("test license\n")
            (root / "README.md").write_text("test readme\n")
            node = "const fs=require('fs'),yaml=require(process.argv[1]);process.stdout.write(JSON.stringify(yaml.parse(fs.readFileSync(process.argv[2],'utf8'))));"
            cfg = json.loads(subprocess.run(["node", "-e", node, str(rc.ROOT / "web/node_modules/yaml"),
                                            str(rc.ROOT / ".goreleaser.yml")], text=True, capture_output=True, check=True).stdout)
            # Exercise the real build/archive/image configuration with a small
            # Go fixture. UI packing is exercised by the actual candidate build.
            cfg["before"]["hooks"] = []
            (root / cfg["dockers"][0]["dockerfile"]).write_bytes((rc.ROOT / cfg["dockers"][0]["dockerfile"]).read_bytes())
            compile_command = functools.partial(rc.command, cwd=root)
            # Use real Go and real archives. Only Docker is substituted: its
            # actual invocation and build context bytes are asserted here.
            docker_calls = []
            def command(args, **kwargs):
                if args[0] == "docker-fixture":
                    docker_calls.append(args)
                    context = Path(args[-1])
                    selected = base / "dist/default_linux_amd64/openetl-go"
                    self.assertEqual((context / "openetl-go").read_bytes(), selected.read_bytes())
                    self.assertIn("--label=org.opencontainers.image.revision=" + "a" * 40, args)
                    self.assertIn("--label=org.opencontainers.image.version=" + self.version, args)
                    return
                return compile_command(args, **kwargs)
            pre.build_assets(root, base, cfg, self.version, "a" * 40, "amd64", command, lambda: "docker-fixture")
            records = json.loads((base / "dist/artifacts.json").read_text())
            archives = [r for r in records if r["type"] == "Archive"]
            self.assertEqual(len(archives), 10)
            for record in archives:
                member = "openetl-go" + ("-extism" if "extism" in record["name"] else "")
                if record["goos"] == "windows": member += ".exe"
                body = rc.archive_binary(record["path"], member)
                self.assertTrue(rc.binary_header(body[:4096], record["goos"], record["goarch"]))
                binary = next(r for r in records if r["type"] == "Binary" and r["name"] == member
                              and r["goos"] == record["goos"] and r["goarch"] == record["goarch"])
                self.assertEqual(body, Path(binary["path"]).read_bytes())
                self.assertIn(self.version.encode(), body)
                self.assertIn(b"a" * 40, body)
                self.assertNotIn((self.version + "-SNAPSHOT").encode(), body)
            local_os = {"Darwin": "darwin", "Linux": "linux"}[platform.system()]
            local_arch = "arm64" if platform.machine() in {"arm64", "aarch64"} else "amd64"
            local = base / f"dist/default_{local_os}_{local_arch}/openetl-go"
            actual = subprocess.run([str(local)], text=True, capture_output=True, check=True).stdout.strip()
            self.assertEqual(actual, self.version + " " + "a" * 40)
            self.assertEqual(len(docker_calls), 1)
            self.assertFalse((root / ".git").exists())

    def test_snapshot_or_invalid_version_is_rejected_before_build(self):
        with self.assertRaisesRegex(ValueError, "cannot be built as a snapshot"):
            rc.build("unused", True, "amd64", "0.2.12-beta.28")
        for version in ("0.2.12-beta.28-SNAPSHOT", "v0.2.12-beta.28", "0.2.12-rc.1", "../bad"):
            with self.assertRaisesRegex(ValueError, "explicit non-snapshot"):
                pre.build_assets(None, None, {}, version, "a" * 40, "amd64", None, None)


class StablePrepublicationTest(PrepublicationTest):
    version = "0.2.13"


class EvidenceStagingTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "source"
        self.base = Path(self.temp.name) / "candidate"
        self.base.mkdir()
        self.target = self.root / "internal/etl/server/evidence/connector-evidence.json"
        self.target.parent.mkdir(parents=True)
        self.manifest = json.loads((rc.ROOT / "internal/etl/server/evidence/connector-evidence.json").read_text())
        self.target.write_bytes((rc.ROOT / "internal/etl/server/evidence/connector-evidence.json").read_bytes())
        self.original = self.target.read_bytes()
        (self.root / "docs/evidence").mkdir(parents=True)
        self.data = {"source": {"commit": "a" * 40, "input_sha256": "frozen"},
                     "image": {"id": "sha256:" + "b" * 64, "binary_sha256": "c" * 64}}
        self.manifest.update(certified_commit="a" * 40, certified_image=self.data["image"]["id"],
                             certified_binary_sha256="c" * 64)
        for record in self.manifest["records"]:
            record.update(commit="a" * 40, image=self.data["image"]["id"], binary_sha256="c" * 64, verified=True)
        self.paths = rc.case_dir(self.base, "tagged") / "paths"
        self.paths.mkdir(parents=True)
        for path in rc.PATHS:
            rc.save(self.paths / (path + ".json"), {"commit": "a" * 40, "result": "passed",
                    "checks": [{"name": "fixture", "result": "passed"}], "asset": {"binary_sha256": "c" * 64}})
        def scoped_patch(name, **kwargs):
            scope = patch.object(rc, name, **kwargs)
            value = scope.start()
            self.addCleanup(scope.stop)
            return value
        self.command = scoped_patch("command", return_value=subprocess.CompletedProcess([], 0, "a" * 40, ""))
        scoped_patch("ROOT", new=self.root)
        scoped_patch("verify", return_value=self.data)
        scoped_patch("input_hash", return_value="frozen")

    def stage(self):
        rc.save(self.base / "connector-evidence.json", self.manifest)
        rc.stage_evidence(self.base, expected_source="a" * 40, expected_version="0.2.12-beta.28")

    def test_stages_exact_bytes_only_after_full_verification_and_strict_check(self):
        self.stage()
        self.assertEqual(self.target.read_bytes(), (self.base / "connector-evidence.json").read_bytes())
        for path in rc.PATHS:
            self.assertEqual((self.root / "docs/evidence" / (path + ".json")).read_bytes(), (self.paths / (path + ".json")).read_bytes())
        strict = self.command.call_args_list[-1].args[0]
        self.assertIn("-strict", strict)
        self.assertIn(self.data["image"]["id"], strict)

    def test_stale_source_snapshot_policy_and_record_tampering_cannot_stage(self):
        original = copy.deepcopy(self.manifest)
        mutations = [lambda: self.manifest.update(certified_commit="d" * 40),
                     lambda: self.manifest["records"].pop(),
                     lambda: self.manifest["records"][0].update(binary_sha256="d" * 64),
                     lambda: self.manifest["records"][0].update(cases=["weaker"]),
                     lambda: self.manifest["policy"].update(max_age_hours=999999)]
        for mutation in mutations:
            self.manifest = copy.deepcopy(original)
            mutation()
            with self.assertRaises(ValueError): self.stage()
            self.assertEqual(self.target.read_bytes(), self.original)
        self.manifest = original
        for response in ("different-source", "changed-inputs"):
            with patch.object(rc, "input_hash", return_value=response), self.assertRaisesRegex(ValueError, "frozen exact source"):
                self.stage()
            self.assertEqual(self.target.read_bytes(), self.original)
        def reject_strict(args, **kwargs):
            if args[0] == "bash": raise RuntimeError("strict rejected")
            return subprocess.CompletedProcess(args, 0, "a" * 40, "")
        self.command.side_effect = reject_strict
        with self.assertRaisesRegex(RuntimeError, "strict rejected"): self.stage()
        self.assertEqual(self.target.read_bytes(), self.original)

    def test_missing_failed_or_wrong_binary_tagged_path_cannot_stage(self):
        path = self.paths / (rc.PATHS[0] + ".json")
        original = json.loads(path.read_text())
        for mutate in (lambda ev: ev.update(commit="d" * 40), lambda ev: ev.update(checks=[]),
                       lambda ev: ev["checks"][0].update(result="failed"),
                       lambda ev: ev["asset"].update(binary_sha256="d" * 64)):
            value = copy.deepcopy(original)
            mutate(value)
            rc.save(path, value)
            with self.assertRaisesRegex(ValueError, "exact source/binary"): self.stage()
            self.assertEqual(self.target.read_bytes(), self.original)
        path.unlink()
        with self.assertRaisesRegex(ValueError, "exactly seven"): self.stage()


if __name__ == "__main__":
    unittest.main()
