"""Exercise authority rejection and real archive/registry-byte readback with fixture transport.

These are local regressions, not a release certificate or a live registry test.
"""
import copy
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

import beta28_release as beta
import release_candidate as rc
import test_release_candidate as fixtures

SOURCE = "a" * 40


def authority(branch, run_id):
    run = {"id": run_id, "run_attempt": 2, "name": "Test", "path": ".github/workflows/test.yml",
           "event": "push", "head_sha": SOURCE, "head_branch": branch, "status": "completed", "conclusion": "success"}
    jobs = [{"id": run_id * 100 + i, "name": name, "head_sha": SOURCE, "run_id": run_id, "run_attempt": 2,
             "status": "completed", "conclusion": "success"}
            for i, name in enumerate(sorted(beta.AGGREGATES) + ["Candidate / cases (tagged)"])]
    return {"run": run, "jobs": jobs}


class AuthorityTest(unittest.TestCase):
    def test_exact_push_ref_and_every_job_are_mandatory(self):
        original = authority(beta.TAG, 12)
        beta.validate_test(original["run"], original["jobs"], SOURCE, beta.TAG)
        for key, value in (("name", "Release"), ("path", ".github/workflows/release.yml"), ("event", "pull_request"),
                           ("head_branch", "main"), ("head_sha", "b" * 40), ("status", "in_progress"),
                           ("conclusion", "failure")):
            with self.subTest(key=key):
                changed = copy.deepcopy(original); changed["run"][key] = value
                with self.assertRaises(ValueError): beta.validate_test(changed["run"], changed["jobs"], SOURCE, beta.TAG)
        for key, value in (("status", "queued"), ("conclusion", "skipped"), ("conclusion", "cancelled"),
                           ("conclusion", "failure"), ("run_attempt", 1), ("run_id", 8), ("head_sha", "b" * 40)):
            with self.subTest(key=key, value=value):
                changed = copy.deepcopy(original); changed["jobs"][-1][key] = value
                with self.assertRaises(ValueError): beta.validate_test(changed["run"], changed["jobs"], SOURCE, beta.TAG)
        for jobs in ([], original["jobs"][1:], original["jobs"] + [original["jobs"][-1]]):
            with self.assertRaises(ValueError): beta.validate_test(original["run"], jobs, SOURCE, beta.TAG)

    def test_newer_failed_run_cannot_be_hidden_by_old_green_run(self):
        good = authority(beta.TAG, 12)
        bad = copy.deepcopy(good); bad["run"].update(id=13, conclusion="failure")
        main = authority("main", 11)
        def pages(path, key):
            if path.startswith("actions/workflows/"): return [main["run"], good["run"], bad["run"]]
            return main["jobs"] if "/11/" in path else good["jobs"]
        with patch.object(beta, "pages", side_effect=pages), patch.object(beta, "api", return_value={"sha": SOURCE, **main["run"]}):
            with self.assertRaisesRegex(ValueError, "complete exact-source Test"): beta.tests(SOURCE)

    def test_main_green_without_independent_tag_test_is_not_enough(self):
        main = authority("main", 11)
        def pages(path, key): return [main["run"]] if path.startswith("actions/workflows/") else main["jobs"]
        with patch.object(beta, "pages", side_effect=pages), patch.object(beta, "api", return_value={"sha": SOURCE, **main["run"]}):
            with self.assertRaisesRegex(ValueError, "not both complete"): beta.tests(SOURCE)
        with patch.object(beta, "api", return_value={"sha": "b" * 40}):
            with self.assertRaisesRegex(ValueError, "tag differs"): beta.tests(SOURCE)

    def test_restarted_attempt_during_job_read_cannot_pass(self):
        main, tag = authority("main", 11), authority(beta.TAG, 12)
        def pages(path, key):
            if path.startswith("actions/workflows/"): return [main["run"], tag["run"]]
            return main["jobs"] if "/11/" in path else tag["jobs"]
        def api(path):
            if path.startswith("commits/"): return {"sha": SOURCE}
            return {**(main["run"] if path.endswith("11") else tag["run"]), "run_attempt": 3}
        with patch.object(beta, "pages", side_effect=pages), patch.object(beta, "api", side_effect=api):
            with self.assertRaisesRegex(ValueError, "not both complete"): beta.tests(SOURCE)


class WorkflowContractTest(unittest.TestCase):
    def test_independent_tag_test_is_the_only_beta28_publication_builder(self):
        script = "const fs=require('fs'),yaml=require(process.argv[1]);" \
                 "const result={};for(const path of process.argv.slice(2))result[path]=yaml.parse(fs.readFileSync(path,'utf8'));" \
                 "process.stdout.write(JSON.stringify(result));"
        names = ["test.yml", "release.yml", "release-beta28.yml", "release-stable.yml", "_candidate.yml", "release-beta-container.yml", "_gate.yml"]
        paths = [".github/workflows/" + name for name in names]
        result = subprocess.run(["node", "-e", script, str(rc.ROOT / "web/node_modules/yaml"), *paths],
                                cwd=rc.ROOT, text=True, capture_output=True, check=True)
        workflows = {name: json.loads(result.stdout)[path] for name, path in zip(names, paths)}
        test = workflows["test.yml"]
        self.assertEqual(test["on"]["push"]["branches"], ["main"])
        self.assertEqual(test["on"]["push"]["tags"], list(beta.CERTIFIED_TAGS))
        self.assertEqual(test["on"]["pull_request"]["branches"], ["main"])
        self.assertEqual(set(test["jobs"]), {"gate", "candidate", "delivery-passed"})
        self.assertEqual(test["jobs"]["gate"]["needs"], "candidate")
        self.assertTrue(test["jobs"]["gate"]["with"]["require-candidate-evidence"])
        self.assertFalse(test["jobs"]["candidate"]["with"]["snapshot"])
        self.assertIn("github.ref_type != 'tag'", test["jobs"]["candidate"]["with"]["version"])
        self.assertIn("!" + beta.TAG, workflows["release.yml"]["on"]["push"]["tags"])
        release = workflows["release-beta28.yml"]
        self.assertEqual(release["on"]["push"]["tags"], [beta.TAG])
        job = release["jobs"]["release"]
        self.assertEqual({k: v for k, v in job["permissions"].items() if k != "actions"},
                         workflows["release.yml"]["jobs"]["release"]["permissions"])
        self.assertEqual(job["permissions"]["actions"], "read")
        commands = [step.get("run", "") for step in job["steps"]]
        self.assertTrue(any("beta28_release.py prepare" in c for c in commands))
        self.assertTrue(any("beta28_release.py readback" in c for c in commands))
        self.assertFalse(any("release_candidate.py build" in c for c in commands))
        stable = workflows["release-stable.yml"]
        self.assertEqual(stable["on"]["push"]["tags"], ["v0.2.13"])
        self.assertIn("!v0.2.13", workflows["release.yml"]["on"]["push"]["tags"])
        stable_version = stable["on"]["push"]["tags"][0][1:]
        self.assertIn("'" + stable_version + "'", test["jobs"]["candidate"]["with"]["version"])
        stage = next(step for job in workflows["_gate.yml"]["jobs"].values() for step in job.get("steps", [])
                     if "EXPECTED_VERSION" in step.get("env", {}))
        self.assertEqual(stage["env"]["EXPECTED_VERSION"],
                         "${{ github.ref_name == '" + beta.CERTIFIED_TAGS[0] + "' && '" + beta.CERTIFIED_TAGS[0][1:]
                         + "' || '" + stable_version + "' }}")
        stable_job = stable["jobs"]["release"]
        self.assertEqual(stable_job["permissions"], job["permissions"])
        self.assertEqual(stable_job["steps"][0]["with"]["ref"], "v0.2.13")
        stable_commands = [step.get("run", "") for step in stable_job["steps"]]
        self.assertTrue(any("prepare --tag v0.2.13" in c for c in stable_commands))
        self.assertTrue(any("readback --tag v0.2.13" in c for c in stable_commands))
        self.assertFalse(any("release_candidate.py build" in c for c in stable_commands))
        for release_job in (job, stable_job):
            self.assertFalse(any("runner." in value for value in release_job["env"].values()))
        cases = workflows["_candidate.yml"]["jobs"]["cases"]["strategy"]["matrix"]["name"]
        p1 = workflows["_candidate.yml"]["jobs"]["p1-ui"]["strategy"]["matrix"]["name"]
        self.assertEqual(set(cases + p1 + ["readiness"]), set(rc.REQUIRED))


class SavedBytesTest(unittest.TestCase):
    def setUp(self):
        # Reuse the complete candidate negative-test fixture, then write actual
        # version/source bytes into every executable and rebind its test reports.
        self.fixture = fixtures.CandidateGateTest("test_release_identity_requires_exact_source_and_version")
        self.fixture.version = beta.VERSION
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.base, self.data, self.report = self.fixture.base.resolve(), self.fixture.data, self.fixture.report
        self.data["build"]["snapshot"] = False
        self.data["source"]["input_sha256"] = "f" * 64
        self.data["image"]["binary_path"] = "/app/openetl-go"
        for binary in self.data["binaries"]:
            path = self.base / binary["archive"]
            body = rc.archive_binary(path, binary["member"]) + beta.VERSION.encode() + SOURCE.encode()
            binary["sha256"] = hashlib.sha256(body).hexdigest()
            with tarfile.open(path, "w:gz") as archive:
                for name, content in ((binary["member"], body), ("manifest/config/config.yaml", b"etl: {}"), ("LICENSE", b"fixture")):
                    member = tarfile.TarInfo(name); member.size = len(content)
                    archive.addfile(member, io.BytesIO(content))
            next(a for a in self.data["archives"] if a["path"] == binary["archive"])["sha256"] = rc.sha(path)
        (self.base / "checksums.txt").write_text("".join(a["sha256"] + "  " + a["path"] + "\n" for a in self.data["archives"]))
        self.data["checksum_file"]["sha256"] = rc.sha(self.base / "checksums.txt")
        binary_sha = next(b["sha256"] for b in self.data["binaries"]
                          if (b["variant"], b["goos"], b["goarch"]) == ("default", "linux", "amd64"))
        self.data["image"]["binary_sha256"] = binary_sha
        manifest = json.loads((rc.ROOT / "internal/etl/server/evidence/connector-evidence.json").read_text())
        manifest.update(certified_commit=SOURCE, certified_image=self.data["image"]["id"], certified_binary_sha256=binary_sha)
        for record in manifest["records"]:
            record.update(commit=SOURCE, image=self.data["image"]["id"], binary_sha256=binary_sha, verified=True)
        rc.save(self.base / "connector-evidence.json", manifest)
        for path_id in rc.PATHS:
            path = rc.case_dir(self.base, "tagged") / "paths" / (path_id + ".json")
            value = json.loads(path.read_text())
            value.update(commit=SOURCE, asset={"binary_sha256": binary_sha})
            if not value["checks"]: value["checks"] = [{"name": "fixture", "result": "passed"}]
            rc.save(path, value)
        rc.save(self.base / "dist/metadata.json", {"version": beta.VERSION})
        rc.save(self.base / "candidate.json", self.data)
        for case in self.report["cases"]:
            folder = rc.case_dir(self.base, case["name"])
            case["binary_sha256"] = binary_sha
            if case["name"] == "first-sync":
                core_path = folder / "probe/core/result.json"
                core = json.loads(core_path.read_text()); core["executable_sha256"] = binary_sha
                rc.save(core_path, core)
                probe_path = folder / "probe/result.json"
                probe = json.loads(probe_path.read_text()); probe["executable_sha256"] = binary_sha
                probe["core_smoke_sha256"] = rc.sha(core_path); rc.save(probe_path, probe)
            elif case["name"] == "multi-table":
                probe_path = folder / "probe/result.json"
                probe = json.loads(probe_path.read_text()); probe["executable_sha256"] = binary_sha
                rc.save(probe_path, probe)
            case["artifact_sha256"] = rc.case_artifact_hashes(folder, case["name"])
            rc.save(folder / "result.json", case)
        self.report.update(candidate_sha256=rc.sha(self.base / "candidate.json"), image_binary_sha256=binary_sha,
                           connector_evidence_sha256=rc.sha(self.base / "connector-evidence.json"))
        rc.save(self.base / "certification.json", self.report)
        rc.bundle(self.base)
        self.promotion = {"source_commit": SOURCE, "candidate_sha256": rc.sha(self.base / "candidate.json"),
                          "image_id": self.data["image"]["id"], "binary_sha256": binary_sha,
                          "registry_digests": [beta.REGISTRY + "@sha256:" + "c" * 64]}
        rc.save(self.base / "promotion.json", self.promotion)
        self.outer = tempfile.TemporaryDirectory(); self.addCleanup(self.outer.cleanup)
        self.download = Path(self.outer.name) / "download"; self.download.mkdir()
        self.assets = []
        for name, path in beta.release_assets(self.base, self.data).items():
            shutil.copyfile(path, self.download / name)
            self.assets.append({"name": name, "size": path.stat().st_size, "digest": "sha256:" + rc.sha(path)})
        self.release = {"tag_name": beta.TAG, "draft": False, "prerelease": beta.PRERELEASE}

    def verify(self):
        # The real strict checker belongs to CI; all package, bundle, case,
        # certificate and executable hash checks here use real fixture bytes.
        with patch.object(rc, "command", return_value=subprocess.CompletedProcess([], 0, "", "")):
            return beta.verify_download(self.base, self.download, self.release, self.assets)

    def test_separate_release_download_validates_all_17_assets_and_saved_bundle(self):
        result = self.verify()
        self.assertEqual(len(result), 17)
        self.assertEqual(result["candidate-bundle.tar.gz"], rc.sha(self.base / "candidate-bundle.tar.gz"))

    def test_bad_inventory_release_state_and_downloaded_bytes_are_rejected(self):
        for key, value in (("draft", True), ("prerelease", not beta.PRERELEASE), ("tag_name", "v0.2.12-beta.27")):
            original = self.release[key]; self.release[key] = value
            with self.assertRaises(ValueError): self.verify()
            self.release[key] = original
        self.assets.append(self.assets[-1])
        with self.assertRaisesRegex(ValueError, "inventory"): self.verify()
        self.assets.pop()
        extra = self.download / "unapproved.txt"; extra.write_text("extra")
        with self.assertRaisesRegex(ValueError, "inventory"): self.verify()
        extra.unlink()
        for name in ("candidate.json", "certification.json", "promotion.json", "candidate-bundle.tar.gz", self.assets[0]["name"]):
            original = (self.download / name).read_bytes()
            (self.download / name).write_bytes(original + b"changed")
            with self.assertRaisesRegex(ValueError, "hash/size mismatch"): self.verify()
            (self.download / name).write_bytes(original)

    def test_checksum_and_unsafe_bundle_extraction_reject_before_use(self):
        (self.base / "candidate-bundle.sha256").write_text("0" * 64 + "  candidate-bundle.tar.gz\n")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"): beta.bundle_hash(self.base)
        for name, kind in (("../escape", tarfile.REGTYPE), ("link", tarfile.SYMTYPE), ("pipe", tarfile.FIFOTYPE)):
            with tempfile.TemporaryDirectory() as directory:
                base = Path(directory); bundle = base / "bundle.tar.gz"
                with tarfile.open(bundle, "w:gz") as archive:
                    member = tarfile.TarInfo(name); member.type = kind; member.linkname = "../escape"
                    archive.addfile(member)
                with self.assertRaises(ValueError): beta.extract_bundle(bundle, base / "extract")

    def test_wrong_test_artifact_or_attempt_cannot_authorize_mutation(self):
        main, tag = authority("main", 11), authority(beta.TAG, 12)
        found = {"main": main, beta.TAG: tag}
        artifact = {"id": 9, "name": "candidate-certified-12-2", "expired": False}
        receipt = {"source_commit": SOURCE, "main_run_id": 11, "main_run_attempt": 2, "tag_run_id": 12,
                   "tag_run_attempt": 2, "artifact": artifact, "candidate_sha256": rc.sha(self.base / "candidate.json"),
                   "bundle_sha256": beta.bundle_hash(self.base)}
        with patch.object(beta, "tests", return_value=found), patch.object(beta, "api", return_value={"sha": SOURCE}), \
                patch.object(beta, "pages", return_value=[artifact]):
            rc.save(self.base / "test-certification.json", receipt)
            beta.require_tests(self.base, SOURCE)
            for key, value in (("tag_run_attempt", 1), ("tag_run_id", 8), ("main_run_id", 7),
                               ("candidate_sha256", "0" * 64), ("bundle_sha256", "0" * 64)):
                changed = dict(receipt); changed[key] = value; rc.save(self.base / "test-certification.json", changed)
                with self.assertRaisesRegex(ValueError, "authoritative"): beta.require_tests(self.base, SOURCE)
            rc.save(self.base / "test-certification.json", receipt)
            artifact["expired"] = True
            with self.assertRaises(ValueError): beta.require_tests(self.base, SOURCE)

    def test_promotion_stops_before_load_when_test_authority_is_missing(self):
        with patch.object(rc, "command", return_value=subprocess.CompletedProcess([], 0, SOURCE, "")), \
                patch.object(rc, "input_hash", return_value="f" * 64), \
                patch.object(beta, "tests", side_effect=ValueError("independent Test incomplete")), patch.object(rc, "load") as load:
            with self.assertRaisesRegex(ValueError, "Test incomplete"):
                rc.promote(self.base, beta.ALIASES[0], release_tag=beta.TAG)
            load.assert_not_called()

    def test_publication_requires_exact_connector_contract_even_if_report_is_rehashed(self):
        path = self.base / "connector-evidence.json"
        original = json.loads(path.read_text())
        for mutate in (lambda m: m["records"].pop(), lambda m: m["policy"].update(max_age_hours=999999),
                       lambda m: m["records"][0].update(cases=["weaker"]),
                       lambda m: m["records"][0].update(binary_sha256="0" * 64)):
            manifest = copy.deepcopy(original); mutate(manifest); rc.save(path, manifest)
            self.report["connector_evidence_sha256"] = rc.sha(path); rc.save(self.base / "certification.json", self.report)
            with patch.object(rc, "command", return_value=subprocess.CompletedProcess([], 0, SOURCE, "")), \
                    patch.object(rc, "input_hash", return_value="f" * 64):
                with self.assertRaisesRegex(ValueError, "connector"): beta.verify_saved(self.base, SOURCE)

    def test_extra_tagged_path_cannot_enter_publication_bundle(self):
        paths = rc.case_dir(self.base, "tagged") / "paths"
        rc.save(paths / "extra.json", {"result": "passed"})
        # Even if the case's hash map and certificate are rehashed, the exact
        # seven-path source contract must still reject the extra evidence.
        case = next(c for c in self.report["cases"] if c["name"] == "tagged")
        case["artifact_sha256"] = rc.case_artifact_hashes(paths.parent, "tagged")
        rc.save(paths.parent / "result.json", case); rc.save(self.base / "certification.json", self.report)
        with patch.object(rc, "command", return_value=subprocess.CompletedProcess([], 0, SOURCE, "")), \
                patch.object(rc, "input_hash", return_value="f" * 64):
            with self.assertRaisesRegex(ValueError, "exactly seven"): beta.verify_saved(self.base, SOURCE)

    def test_readback_does_not_accept_preserved_directory_or_snapshot(self):
        with self.assertRaisesRegex(ValueError, "separate|new empty"): beta.readback(self.base, self.base)
        self.data["build"]["snapshot"] = True; rc.save(self.base / "candidate.json", self.data)
        with self.assertRaisesRegex(ValueError, "explicitly non-snapshot"):
            beta.readback(self.base, Path(self.outer.name) / "readback")

    def test_prepare_preserves_authoritative_tag_bundle_and_rejects_outer_tampering(self):
        found = {"main": authority("main", 11), beta.TAG: authority(beta.TAG, 12)}
        artifact = {"id": 9, "name": "candidate-certified-12-2", "expired": False}
        def download(args):
            destination = Path(args[args.index("--dir") + 1])
            shutil.copytree(self.base, destination, dirs_exist_ok=True)
            return subprocess.CompletedProcess(args, 0, "", "")
        with patch.object(beta, "tests", return_value=found), patch.object(beta, "api", return_value={"sha": SOURCE}), \
                patch.object(beta, "pages", return_value=[artifact]), patch.object(beta, "github", side_effect=download), \
                patch.object(rc, "command", return_value=subprocess.CompletedProcess([], 0, SOURCE, "")), \
                patch.object(rc, "input_hash", return_value="f" * 64):
            output = Path(self.outer.name) / "candidate"
            beta.prepare(output, SOURCE, 0)
            self.assertEqual(beta.bundle_hash(output), beta.bundle_hash(self.base))
            receipt = json.loads((output / "test-certification.json").read_text())
            self.assertEqual(receipt["tag_run_attempt"], 2)
            self.assertEqual(receipt["artifact"]["id"], 9)
            (self.base / "connector-evidence.json").write_text('{"changed":true}')
            with self.assertRaises(ValueError): beta.prepare(Path(self.outer.name) / "tampered", SOURCE, 0)

    def test_successful_promotion_never_rebuilds_and_only_pushes_two_version_aliases(self):
        digest = "sha256:" + "c" * 64
        shim = Path(self.outer.name) / "git-bins" / "gh"
        shim.parent.mkdir()
        shim.write_text("#!/bin/sh\nexit 99\n")
        shim.chmod(0o755)
        expected_assets = {self.base / a["path"]: a["sha256"] for a in self.data["archives"]}
        expected_assets[self.base / self.data["checksum_file"]["path"]] = self.data["checksum_file"]["sha256"]
        for name in ("candidate-bundle.tar.gz", "candidate-bundle.sha256", "candidate.json",
                     "certification.json", "connector-evidence.json"):
            expected_assets[self.base / name] = rc.sha(self.base / name)
        saved_bundle_sha = beta.bundle_hash(self.base)
        def command(args, **kwargs):
            commands.append(args)
            if args[:2] == ["git", "rev-parse"]: output = SOURCE
            elif "push" in args:
                if "--digestfile" in args:
                    Path(args[args.index("--digestfile") + 1]).write_text(digest)
                output = "digest: " + digest
            elif "run" in args: output = self.data["image"]["binary_sha256"] + "  /app/openetl-go"
            elif "inspect" in args: output = json.dumps([{"Id": self.data["image"]["engine_id"]}])
            else: output = ""
            return subprocess.CompletedProcess(args, 0, output, "")
        for runtime in ("docker", "podman"):
            for gh, bins in (("gh", ""), (str(shim), str(shim.parent))):
                with self.subTest(runtime=runtime, gh=gh):
                    commands = []
                    with patch.dict(os.environ, {"AGENTFLOW_WORKSPACE_GIT_BINS": bins}), \
                            patch.object(rc, "command", side_effect=command), patch.object(rc, "input_hash", return_value="f" * 64), \
                            patch.object(beta, "require_tests"), patch.object(rc, "cli", return_value=runtime), \
                            patch.object(rc, "load", return_value={"id": self.data["image"]["engine_id"]}), \
                            patch.object(rc, "config_of_image", return_value={"id": self.data["image"]["id"]}):
                        rc.promote(self.base, beta.ALIASES[0], release_tag=beta.TAG)
                    self.assertEqual([c[-1] for c in commands if c[:2] == [runtime, "push"]], list(beta.ALIASES))
                    publications = [c for c in commands if c[1:3] == ["release", "create"]]
                    self.assertEqual(len(publications), 1)
                    publication = publications[0]
                    prefix = [gh, "release", "create", beta.TAG, "--verify-tag", "--title", "OpenETL-Go " + beta.VERSION]
                    if beta.PRERELEASE:
                        prefix += ["--generate-notes", "--prerelease"]
                    else:
                        prefix += ["--notes-file", str(rc.ROOT / "docs/release-notes-0.2.13.md"), "--latest"]
                    self.assertEqual(publication[:len(prefix)], prefix)
                    # Only positional assets count; an existing gh shim must
                    # never hide a missing checksum or another missing file.
                    assets = [Path(value) for value in publication[len(prefix):]]
                    expected_assets[self.base / "promotion.json"] = rc.sha(self.base / "promotion.json")
                    self.assertEqual(len(assets), 17)
                    self.assertCountEqual(assets, expected_assets)
                    for path in assets:
                        self.assertTrue(path.is_file(), str(path))
                        self.assertEqual(rc.sha(path), expected_assets[path], str(path))
                    self.assertFalse(any("build" in c or "goreleaser" in c for c in commands))
                    self.assertEqual(beta.bundle_hash(self.base), saved_bundle_sha)
        with self.assertRaisesRegex(ValueError, "release tag"):
            rc.promote(self.base, beta.ALIASES[0])


class StableSavedBytesTest(SavedBytesTest):
    def setUp(self):
        original = beta.TAG
        beta.configure_tag("v0.2.13")
        self.addCleanup(beta.configure_tag, original)
        super().setUp()


class ReleaseProfileTest(unittest.TestCase):
    def test_only_wired_beta_and_stable_tags_are_allowed(self):
        original = beta.TAG
        self.addCleanup(beta.configure_tag, original)
        for tag in beta.CERTIFIED_TAGS:
            beta.configure_tag(tag)
            self.assertEqual(beta.VERSION, tag[1:])
            self.assertEqual(beta.PRERELEASE, "-" in tag)
            self.assertEqual(beta.ALIASES, (beta.REGISTRY + ":" + tag[1:], beta.REGISTRY + ":" + tag))
        for tag in ("v0.2.12", "v0.2.14", "v0.2.12-rc.1", "0.2.13", "latest", "../bad"):
            with self.assertRaises(ValueError): beta.configure_tag(tag)


class FixtureResponse(io.BytesIO):
    def __init__(self, body):
        super().__init__(body)
        self.headers = {"Docker-Content-Digest": "sha256:" + hashlib.sha256(body).hexdigest()}


class FixtureRegistry(beta.Registry):
    def __init__(self, paths):
        self.paths, self.requests = paths, []

    def get(self, path):
        self.requests.append(path)
        return FixtureResponse(self.paths[path])


def registry_fixture(*, content=b"certified executable", diff=None, index=False, whiteout=False):
    paths = {}
    def descriptor(body, media):
        identity = "sha256:" + hashlib.sha256(body).hexdigest()
        paths["blobs/" + identity] = body
        return {"digest": identity, "size": len(body), "mediaType": media}
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as archive:
        name = "app/.wh.openetl-go" if whiteout else "app/openetl-go"
        member = tarfile.TarInfo(name); member.size = 0 if whiteout else len(content)
        archive.addfile(member, io.BytesIO(b"" if whiteout else content))
    layer = descriptor(gzip.compress(raw.getvalue()), "application/vnd.oci.image.layer.v1.tar+gzip")
    diff_id = diff or "sha256:" + hashlib.sha256(raw.getvalue()).hexdigest()
    config = {"architecture": "amd64", "os": "linux", "config": {"Labels": {
        "org.opencontainers.image.revision": SOURCE, "org.opencontainers.image.version": beta.VERSION}},
        "rootfs": {"type": "layers", "diff_ids": [diff_id]}}
    cfg = descriptor(json.dumps(config).encode(), "application/vnd.oci.image.config.v1+json")
    manifest = json.dumps({"schemaVersion": 2, "config": cfg, "layers": [layer]}).encode()
    identity = "sha256:" + hashlib.sha256(manifest).hexdigest()
    paths["manifests/" + identity] = manifest
    if index:
        body = json.dumps({"schemaVersion": 2, "manifests": [{"digest": identity, "size": len(manifest),
            "platform": {"os": "linux", "architecture": "amd64"}}]}).encode()
        identity = "sha256:" + hashlib.sha256(body).hexdigest()
        paths["manifests/" + identity] = body
    else:
        body = manifest
    for alias in beta.ALIASES: paths["manifests/" + alias.rsplit(":", 1)[1]] = body
    data = {"source": {"commit": SOURCE}, "image": {"id": cfg["digest"], "architecture": "amd64",
            "binary_path": "/app/openetl-go", "binary_sha256": hashlib.sha256(b"certified executable").hexdigest()}}
    return data, {"registry_digests": [beta.REGISTRY + "@" + identity]}, FixtureRegistry(paths)


class RegistryReadbackTest(unittest.TestCase):
    def run_fixture(self, data, promotion, registry):
        with tempfile.TemporaryDirectory() as directory:
            return beta.registry_readback(data, directory, promotion, registry)

    def test_raw_immutable_manifest_config_layers_and_executable_match(self):
        for index in (False, True):
            data, promotion, registry = registry_fixture(index=index)
            result = self.run_fixture(data, promotion, registry)
            self.assertEqual(result["config_id"], data["image"]["id"])
            self.assertEqual(result["executable_sha256"], data["image"]["binary_sha256"])
            self.assertIn("manifests/" + promotion["registry_digests"][0].split("@", 1)[1], registry.requests)
            self.assertTrue(any(p.startswith("blobs/") for p in registry.requests))

    def test_alias_drift_config_blob_layer_and_executable_tampering_reject(self):
        data, promotion, registry = registry_fixture()
        registry.paths["manifests/" + beta.TAG] = b"different alias"
        with self.assertRaisesRegex(ValueError, "aliases"): self.run_fixture(data, promotion, registry)
        data, promotion, registry = registry_fixture()
        data["image"]["id"] = "sha256:" + "0" * 64
        with self.assertRaisesRegex(ValueError, "config differs"): self.run_fixture(data, promotion, registry)
        data, promotion, registry = registry_fixture()
        key = next(k for k in registry.paths if k.startswith("blobs/"))
        registry.paths[key] += b"changed"
        with self.assertRaisesRegex(ValueError, "blob hash"): self.run_fixture(data, promotion, registry)
        data, promotion, registry = registry_fixture(diff="sha256:" + "0" * 64)
        with self.assertRaisesRegex(ValueError, "rootfs layer"): self.run_fixture(data, promotion, registry)
        for kwargs in ({"content": b"different executable"}, {"whiteout": True}):
            data, promotion, registry = registry_fixture(**kwargs)
            with self.assertRaisesRegex(ValueError, "executable differs"): self.run_fixture(data, promotion, registry)
        data, promotion, registry = registry_fixture()
        promotion["registry_digests"] = [beta.REGISTRY + "@sha256:" + "0" * 64]
        with self.assertRaisesRegex(ValueError, "differs from promotion"): self.run_fixture(data, promotion, registry)

    def test_whiteout_removes_old_executable_and_current_layer_can_replace_it(self):
        for names, expected in ((["app/.wh.openetl-go"], None), (["app/.wh..wh..opq"], None),
                                ([".wh.app"], None), (["app/.wh.openetl-go", "app/openetl-go"], hashlib.sha256(b"new").hexdigest())):
            raw = io.BytesIO()
            with tarfile.open(fileobj=raw, mode="w") as archive:
                for name in names:
                    body = b"new" if name == "app/openetl-go" else b""
                    member = tarfile.TarInfo(name); member.size = len(body); archive.addfile(member, io.BytesIO(body))
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "layer.gz"; path.write_bytes(gzip.compress(raw.getvalue()))
                result = beta.verify_layer(path, {"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip"},
                    "sha256:" + hashlib.sha256(raw.getvalue()).hexdigest(), "/app/openetl-go", "old")
                self.assertEqual(result, expected)

    def test_registry_digest_header_and_redirect_credentials(self):
        response = FixtureResponse(b"manifest"); response.headers["Docker-Content-Digest"] = "sha256:" + "0" * 64
        registry = beta.Registry()
        with patch.object(registry, "get", return_value=response):
            with self.assertRaisesRegex(ValueError, "manifest digest"): registry.manifest(beta.TAG)
        request = urllib.request.Request("https://ghcr.io/v2/repo/blob", headers={"Authorization": "Bearer fixture"})
        redirect = beta.RegistryRedirect().redirect_request(request, None, 307, "redirect", {}, "https://storage.example/blob")
        self.assertIsNone(redirect.get_header("Authorization"))
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            beta.RegistryRedirect().redirect_request(request, None, 307, "redirect", {}, "http://storage.example/blob")


if __name__ == "__main__":
    unittest.main()
