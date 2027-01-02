#!/usr/bin/env python3
"""Consume an independently certified beta.28 or v0.2.13 tag bundle and read published bytes back."""
import argparse
import base64
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

import release_candidate as rc

REPO = "a8851625/openetl-go"
TAG = "v0.2.12-beta.28"
VERSION = TAG[1:]
CERTIFIED_TAGS = (TAG, "v0.2.13")
PRERELEASE = True
REGISTRY = "ghcr.io/" + REPO
ALIASES = (REGISTRY + ":" + VERSION, REGISTRY + ":" + TAG)
AGGREGATES = {"Gate / Gate Passed (aggregated)", "Candidate / certified", "Delivery Passed (aggregated)"}
ACCEPT = ", ".join(("application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
                    "application/vnd.docker.distribution.manifest.list.v2+json", "application/vnd.docker.distribution.manifest.v2+json"))


def configure_tag(tag):
    """Select only an explicitly wired release; arbitrary future tags stay rejected."""
    if tag not in CERTIFIED_TAGS:
        raise ValueError("unsupported independently certified release tag")
    global TAG, VERSION, ALIASES, PRERELEASE
    TAG, VERSION = tag, tag[1:]
    ALIASES = (REGISTRY + ":" + VERSION, REGISTRY + ":" + TAG)
    PRERELEASE = "-" in VERSION


def gh():
    bins = os.environ.get("AGENTFLOW_WORKSPACE_GIT_BINS")
    return str(Path(bins) / "gh") if bins else "gh"


def github(args):
    return rc.command([gh(), *args], env={**os.environ, "GH_HOST": "github.com"})


def api(path):
    return json.loads(github(["api", "repos/" + REPO + "/" + path]).stdout)


def pages(path, key=None):
    result = json.loads(github(["api", "--paginate", "--slurp", "repos/" + REPO + "/" + path]).stdout)
    return [row for page in result for row in (page[key] if key else page)]


def validate_test(run, jobs, source, branch):
    if run.get("name") != "Test" or run.get("path") != ".github/workflows/test.yml" \
            or run.get("event") != "push" or run.get("head_sha") != source or run.get("head_branch") != branch \
            or run.get("status") != "completed" or run.get("conclusion") != "success":
        raise ValueError("complete exact-source Test required for " + branch)
    attempt = run["run_attempt"]
    if not jobs or len({j["id"] for j in jobs}) != len(jobs) \
            or any(j.get("status") != "completed" or j.get("conclusion") != "success"
                   or j.get("head_sha") != source or j.get("run_id") != run["id"]
                   or j.get("run_attempt") != attempt for j in jobs) \
            or not AGGREGATES.issubset({j["name"] for j in jobs}):
        raise ValueError("every Test job and all three aggregates must complete successfully")


def tests(source, *, timeout=0):
    if not re.fullmatch(r"[a-f0-9]{40}", source):
        raise ValueError("full source SHA required")
    if api("commits/" + TAG)["sha"] != source:
        raise ValueError("independent tag differs from final source")
    deadline = time.monotonic() + timeout
    while True:
        runs = pages("actions/workflows/test.yml/runs?event=push&head_sha=" + source + "&per_page=100", "workflow_runs")
        found = {}
        for branch in ("main", TAG):
            matching = [r for r in runs if r["head_sha"] == source and r["head_branch"] == branch]
            if not matching:
                continue
            run = max(matching, key=lambda r: r["id"])
            # Never select an older green attempt/run behind a newer failed one.
            if run["status"] != "completed":
                continue
            jobs = pages(f'actions/runs/{run["id"]}/attempts/{run["run_attempt"]}/jobs?per_page=100', "jobs")
            validate_test(run, jobs, source, branch)
            current = api(f'actions/runs/{run["id"]}')
            if current["run_attempt"] != run["run_attempt"] or current["status"] != "completed" \
                    or current["conclusion"] != "success":
                continue
            found[branch] = {"run": run, "jobs": jobs}
        if len(found) == 2:
            return found
        if time.monotonic() >= deadline:
            raise ValueError("final main and independent tag Test are not both complete; publication blocked")
        print("Waiting for final main and independent tag Test", flush=True)
        time.sleep(min(30, max(0, deadline - time.monotonic())))


def extract_bundle(path, output):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("bundle extraction requires a new empty directory")
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
        rc.safe_members(m.name for m in members)
        if len({m.name for m in members}) != len(members) or any(not (m.isfile() or m.isdir()) for m in members):
            raise ValueError("bundle contains links, special files or duplicate members")
        for member in members:
            target = rc.owned_path(output, member.name)
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as source, target.open("wb") as dest:
                    shutil.copyfileobj(source, dest)
                target.chmod(member.mode & 0o777)


def bundle_hash(base):
    base = Path(base)
    expected = rc.sha(base / "candidate-bundle.tar.gz")
    if (base / "candidate-bundle.sha256").read_text() != expected + "  candidate-bundle.tar.gz\n":
        raise ValueError("saved candidate bundle checksum mismatch")
    return expected


def verify_saved(base, source, *, frozen=True):
    base = Path(base)
    data = rc.verify(base, expected_source=source, expected_version=VERSION)
    if frozen and (rc.command(["git", "rev-parse", "HEAD"]).stdout.strip() != source
                   or rc.input_hash() != data["source"]["input_sha256"]):
        raise ValueError("publication checkout differs from frozen candidate source")
    if json.loads((base / "dist/metadata.json").read_text())["version"] != VERSION:
        raise ValueError("saved build metadata version mismatch")
    manifest = json.loads((base / "connector-evidence.json").read_text())
    contract = json.loads((rc.ROOT / "internal/etl/server/evidence/connector-evidence.json").read_text())
    keys = lambda m: {(r["kind"], r["type"]): (r["scripts"], r["cases"]) for r in m["records"]}
    if len(manifest["records"]) != 16 or keys(manifest) != keys(contract) or manifest["policy"] != contract["policy"] \
            or manifest["certified_commit"] != source or manifest["certified_image"] != data["image"]["id"] \
            or manifest["certified_binary_sha256"] != data["image"]["binary_sha256"]:
        raise ValueError("published connector matrix/policy/identity differs from certified source")
    for record in manifest["records"]:
        if record["verified"] is not True or record["commit"] != source or record["image"] != data["image"]["id"] \
                or record["binary_sha256"] != data["image"]["binary_sha256"]:
            raise ValueError("published connector record is not bound to certified bytes")
    paths = rc.case_dir(base, "tagged") / "paths"
    if {p.name for p in paths.glob("*.json")} != {p + ".json" for p in rc.PATHS}:
        raise ValueError("published bundle must contain exactly seven tagged paths")
    for path_id in rc.PATHS:
        evidence = json.loads((paths / (path_id + ".json")).read_text())
        if evidence["commit"] != source or evidence["result"] != "passed" or not evidence["checks"] \
                or any(c["result"] != "passed" for c in evidence["checks"]) \
                or evidence.get("asset", {}).get("binary_sha256") != data["image"]["binary_sha256"]:
            raise ValueError("published tagged path differs from certified source/executable")
    for binary in data["binaries"]:
        body = rc.archive_binary(rc.owned_path(base, binary["archive"]), binary["member"])
        if VERSION.encode() not in body or source.encode() not in body or (VERSION + "-SNAPSHOT").encode() in body:
            raise ValueError("archive executable version/BuildCommit mismatch")
    rc.command(["bash", str(rc.ROOT / "hack/check-connector-evidence.sh"), "-strict", "-commit", source,
                "-image", data["image"]["id"], "-manifest", str(base / "connector-evidence.json"),
                "-path-evidence", str(rc.case_dir(base, "tagged") / "paths")], log=base / "publication-strict.log")
    return data


def require_tests(base, source, *, initial=True):
    """Requery authority immediately before mutation; bind to the downloaded tag artifact."""
    found = tests(source)
    if initial and api("commits/main")["sha"] != source:
        raise ValueError("main advanced before publication; certify the final source again")
    base = Path(base)
    receipt = json.loads((base / "test-certification.json").read_text())
    tag = found[TAG]["run"]
    expected = f'candidate-certified-{tag["id"]}-{tag["run_attempt"]}'
    artifacts = pages(f'actions/runs/{tag["id"]}/artifacts?per_page=100', "artifacts")
    matching = [a for a in artifacts if a["name"] == expected and a.get("expired") is False]
    if len(matching) != 1 or receipt["artifact"] != matching[0] \
            or receipt["source_commit"] != source or receipt["tag_run_id"] != tag["id"] \
            or receipt["tag_run_attempt"] != tag["run_attempt"] \
            or receipt["main_run_id"] != found["main"]["run"]["id"] \
            or receipt["main_run_attempt"] != found["main"]["run"]["run_attempt"] \
            or receipt["candidate_sha256"] != rc.sha(base / "candidate.json") \
            or receipt["bundle_sha256"] != bundle_hash(base):
        raise ValueError("saved bundle no longer matches the authoritative tag Test artifact")
    return found


def prepare(base, source, timeout, *, initial=True):
    base = Path(base).resolve()
    if base.exists() and any(base.iterdir()):
        raise ValueError("candidate download requires a new empty directory")
    if initial and api("commits/main")["sha"] != source:
        raise ValueError("tag must name the current final main source")
    found = tests(source, timeout=timeout)
    run = found[TAG]["run"]
    name = f'candidate-certified-{run["id"]}-{run["run_attempt"]}'
    matching = [a for a in pages(f'actions/runs/{run["id"]}/artifacts?per_page=100', "artifacts")
                if a["name"] == name and a.get("expired") is False]
    if len(matching) != 1:
        raise ValueError("one unexpired certified tag Test artifact required")
    base.mkdir(parents=True, exist_ok=True)
    github(["run", "download", str(run["id"]), "--repo", REPO, "--name", name, "--dir", str(base)])
    checksum = bundle_hash(base)
    # Validate the bundled bytes separately; the outer artifact must contain
    # exactly the same candidate/certificate as its saved publication bundle.
    with tempfile.TemporaryDirectory(prefix="beta28-bundle-") as folder:
        extract_bundle(base / "candidate-bundle.tar.gz", folder)
        verify_saved(folder, source)
        for relative in ("candidate.json", "certification.json", "connector-evidence.json"):
            if rc.sha(Path(folder) / relative) != rc.sha(base / relative):
                raise ValueError("outer artifact and saved bundle disagree")
    verify_saved(base, source)
    for branch, evidence in found.items():
        rc.save(base / "test-evidence" / (branch + ".json"), evidence)
    rc.save(base / "test-certification.json", {"source_commit": source, "main_run_id": found["main"]["run"]["id"],
            "main_run_attempt": found["main"]["run"]["run_attempt"], "tag_run_id": run["id"],
            "tag_run_attempt": run["run_attempt"], "artifact": matching[0],
            "candidate_sha256": rc.sha(base / "candidate.json"), "bundle_sha256": checksum, "checked_at": rc.utc()})
    require_tests(base, source, initial=initial)
    print("Preserved independent tag Test bundle:", name, checksum)


def certify_retry(base):
    base = Path(base)
    source = rc.candidate(base)["source"]["commit"]
    with tempfile.TemporaryDirectory(prefix="beta28-retry-authority-") as folder:
        prepare(folder, source, 0, initial=False)
        if bundle_hash(base) != bundle_hash(folder):
            raise ValueError("Release retry bundle differs from independent tag Test artifact")
        for name in ("candidate.json", "certification.json", "connector-evidence.json"):
            if rc.sha(base / name) != rc.sha(Path(folder) / name):
                raise ValueError("Release retry certificate differs from independent tag Test artifact")
        shutil.copyfile(Path(folder) / "test-certification.json", base / "test-certification.json")
        shutil.copytree(Path(folder) / "test-evidence", base / "test-evidence")


def release_assets(base, data):
    base = Path(base)
    assets = {Path(a["path"]).name: rc.owned_path(base, a["path"]) for a in data["archives"]}
    assets["checksums.txt"] = rc.owned_path(base, data["checksum_file"]["path"])
    for name in ("candidate-bundle.tar.gz", "candidate-bundle.sha256", "candidate.json", "certification.json",
                 "connector-evidence.json", "promotion.json"):
        assets[name] = base / name
    if len(assets) != 17:
        raise ValueError("exactly 17 distinct Release assets required")
    return assets


def verify_download(base, download, release, remote_assets):
    """Compare independently downloaded Release bytes with the preserved input."""
    base, download = Path(base), Path(download)
    data = rc.candidate(base)
    if release.get("tag_name") != TAG or release.get("draft") is not False or release.get("prerelease") is not PRERELEASE:
        raise ValueError("published release tag/draft/prerelease state differs from certified version")
    expected = release_assets(base, data)
    if len(remote_assets) != 17 or {a["name"] for a in remote_assets} != set(expected) \
            or {p.name for p in download.iterdir()} != set(expected):
        raise ValueError("published/downloaded asset inventory must contain exactly 17 assets")
    hashes = {}
    for name, original in expected.items():
        path = download / name
        hashes[name] = rc.sha(path)
        asset = next(a for a in remote_assets if a["name"] == name)
        if hashes[name] != rc.sha(original) or asset["size"] != path.stat().st_size \
                or (asset.get("digest") and asset["digest"] != "sha256:" + hashes[name]):
            raise ValueError("independent Release asset hash/size mismatch: " + name)
    bundle_hash(download)
    with tempfile.TemporaryDirectory(prefix="beta28-release-readback-") as folder:
        extract_bundle(download / "candidate-bundle.tar.gz", folder)
        restored = verify_saved(folder, data["source"]["commit"], frozen=False)
        for name in ("candidate.json", "certification.json", "connector-evidence.json"):
            if rc.sha(Path(folder) / name) != hashes[name]:
                raise ValueError("Release certificate differs from the downloaded bundle")
        for binary in restored["binaries"]:
            published = download / Path(binary["archive"]).name
            body = rc.archive_binary(published, binary["member"])
            if hashlib.sha256(body).hexdigest() != binary["sha256"]:
                raise ValueError("independent Release executable mismatch")
        if rc.sha(download / "checksums.txt") != restored["checksum_file"]["sha256"]:
            raise ValueError("independent Release checksum mismatch")
    return hashes


class RegistryRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, newurl):
        if urllib.parse.urlsplit(newurl).scheme != "https":
            raise ValueError("registry redirect must remain HTTPS")
        result = super().redirect_request(request, response, code, message, headers, newurl)
        if urllib.parse.urlsplit(request.full_url).netloc != urllib.parse.urlsplit(newurl).netloc:
            result.remove_header("Authorization")
        return result


class Registry:
    """Read GHCR over HTTPS without consulting a container engine or local cache."""
    def __init__(self):
        self.token = None
        self.opener = urllib.request.build_opener(RegistryRedirect())

    def get(self, path):
        url = "https://ghcr.io/v2/" + REPO + "/" + path
        headers = {"Accept": ACCEPT, "Cache-Control": "no-cache"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        try:
            return self.opener.open(urllib.request.Request(url, headers=headers), timeout=120)
        except urllib.error.HTTPError as error:
            if error.code != 401 or self.token:
                raise
            challenge = error.headers.get("WWW-Authenticate", "")
            values = dict(re.findall(r'(\w+)="([^"]*)"', challenge))
            if not challenge.startswith("Bearer ") or values.get("realm") != "https://ghcr.io/token" \
                    or values.get("service") != "ghcr.io" or values.get("scope") != "repository:" + REPO + ":pull":
                raise ValueError("unexpected GHCR authentication challenge") from None
            query = urllib.parse.urlencode({k: values[k] for k in ("service", "scope")})
            auth = {}
            credential = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
            if credential:
                raw = (os.environ.get("GITHUB_ACTOR", "openetl") + ":" + credential).encode()
                auth["Authorization"] = "Basic " + base64.b64encode(raw).decode()
            with self.opener.open(urllib.request.Request(values["realm"] + "?" + query, headers=auth), timeout=120) as response:
                self.token = json.load(response)["token"]
            return self.get(path)

    def manifest(self, reference):
        with self.get("manifests/" + reference) as response:
            body = response.read()
            identity = "sha256:" + hashlib.sha256(body).hexdigest()
            if response.headers.get("Docker-Content-Digest") != identity:
                raise ValueError("registry manifest digest mismatch")
        return identity, body

    def blob(self, descriptor, output):
        identity = rc.digest(descriptor["digest"])
        with self.get("blobs/" + identity) as source, Path(output).open("wb") as dest:
            shutil.copyfileobj(source, dest)
        if "sha256:" + rc.sha(output) != identity or Path(output).stat().st_size != descriptor["size"]:
            raise ValueError("registry blob hash/size mismatch")


def verify_layer(path, descriptor, diff_id, binary_path, previous):
    media = descriptor["mediaType"]
    compressed = media in {"application/vnd.oci.image.layer.v1.tar+gzip", "application/vnd.docker.image.rootfs.diff.tar.gzip"}
    if not compressed and media != "application/vnd.oci.image.layer.v1.tar":
        raise ValueError("unsupported registry layer format")
    with (gzip.open(path, "rb") if compressed else Path(path).open("rb")) as source, tempfile.TemporaryFile() as raw:
        h = hashlib.sha256()
        for block in iter(lambda: source.read(1024 * 1024), b""):
            h.update(block)
            raw.write(block)
        if "sha256:" + h.hexdigest() != diff_id:
            raise ValueError("registry rootfs layer differs from certified config")
        raw.seek(0)
        with tarfile.open(fileobj=raw, mode="r:") as layer:
            members = layer.getmembers()
            rc.safe_members(m.name for m in members)
            # Whiteouts in this layer remove files from earlier layers only.
            parts = Path(binary_path.lstrip("/")).parts
            targets = {str(Path(*parts[:i]) / (".wh." + parts[i])) for i in range(len(parts))}
            targets |= {str(Path(*parts[:i]) / ".wh..wh..opq") for i in range(len(parts))}
            if any(str(Path(m.name)) in targets for m in members):
                previous = None
            matching = [m for m in members if str(Path(m.name)) == binary_path.lstrip("/")]
            if len(matching) > 1 or (matching and not matching[0].isfile()):
                raise ValueError("registry executable must be one regular layer member")
            if matching:
                previous = hashlib.sha256(layer.extractfile(matching[0]).read()).hexdigest()
    return previous


def registry_readback(data, output, promotion, registry=None):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    registry = registry or Registry()
    resolved = {}
    for alias in ALIASES:
        identity, body = registry.manifest(alias.rsplit(":", 1)[1])
        (output / (alias.rsplit(":", 1)[1] + ".json")).write_bytes(body)
        resolved[alias] = identity
    if len(set(resolved.values())) != 1:
        raise ValueError("both GHCR aliases must resolve to the same immutable digest")
    identity = next(iter(resolved.values()))
    if {v.rsplit("@", 1)[-1] for v in promotion["registry_digests"]} != {identity}:
        raise ValueError("independent registry digest differs from promotion")
    if "aliases" in promotion and promotion["aliases"] != resolved:
        raise ValueError("independent registry aliases differ from promotion")
    actual, body = registry.manifest(identity)
    if actual != identity:
        raise ValueError("immutable manifest identity mismatch")
    (output / "immutable-manifest.json").write_bytes(body)
    manifest = json.loads(body)
    if "manifests" in manifest:
        matching = [m for m in manifest["manifests"] if m.get("platform", {}).get("os") == "linux"
                    and m.get("platform", {}).get("architecture") == data["image"]["architecture"]]
        if len(matching) != 1:
            raise ValueError("one certified execution platform required in registry index")
        descriptor = matching[0]
        selected, body = registry.manifest(descriptor["digest"])
        if selected != descriptor["digest"] or len(body) != descriptor["size"]:
            raise ValueError("registry index child mismatch")
        (output / "execution-manifest.json").write_bytes(body)
        manifest = json.loads(body)
    if manifest["config"]["digest"] != data["image"]["id"]:
        raise ValueError("independent registry config differs from certified image")
    config_path = output / "config.json"
    registry.blob(manifest["config"], config_path)
    config = json.loads(config_path.read_bytes())
    if config["architecture"] != data["image"]["architecture"] or config.get("os") != "linux" \
            or config.get("config", {}).get("Labels", {}).get("org.opencontainers.image.revision") != data["source"]["commit"] \
            or config.get("config", {}).get("Labels", {}).get("org.opencontainers.image.version") != VERSION:
        raise ValueError("independent registry platform/source/version mismatch")
    diffs = config["rootfs"]["diff_ids"]
    if config["rootfs"]["type"] != "layers" or len(diffs) != len(manifest["layers"]):
        raise ValueError("registry layer inventory mismatch")
    binary = None
    for index, (descriptor, diff_id) in enumerate(zip(manifest["layers"], diffs)):
        path = output / f"layer-{index}.blob"
        registry.blob(descriptor, path)
        binary = verify_layer(path, descriptor, diff_id, data["image"]["binary_path"], binary)
    if binary != data["image"]["binary_sha256"]:
        raise ValueError("independent registry executable differs from certified archive")
    return {"aliases": resolved, "config_id": data["image"]["id"], "rootfs_diff_ids": diffs, "executable_sha256": binary}


def readback(base, output, *, image_only=False):
    base, output = Path(base).resolve(), Path(output).resolve()
    if output.exists() and any(output.iterdir()):
        raise ValueError("independent readback requires a new empty directory")
    if output == base or output.is_relative_to(base) or base.is_relative_to(output):
        raise ValueError("readback must be separate from the preserved input")
    data = rc.verify(base, expected_version=VERSION)
    promotion = json.loads((base / "promotion.json").read_text())
    if promotion["source_commit"] != data["source"]["commit"] \
            or promotion["candidate_sha256"] != rc.sha(base / "candidate.json") \
            or promotion["image_id"] != data["image"]["id"] or promotion["binary_sha256"] != data["image"]["binary_sha256"]:
        raise ValueError("promotion receipt differs from preserved candidate")
    output.mkdir(parents=True, exist_ok=True)
    receipt = {"source_commit": data["source"]["commit"], "tag": TAG, "checked_at": rc.utc()}
    if not image_only:
        release = api("releases/tags/" + TAG)
        assets = pages(f'releases/{release["id"]}/assets?per_page=100')
        rc.save(output / "release.json", release)
        rc.save(output / "release-assets.json", assets)
        download = output / "release-assets"
        download.mkdir()
        github(["release", "download", TAG, "--repo", REPO, "--dir", str(download)])
        receipt["release_assets_sha256"] = verify_download(base, download, release, assets)
    receipt["registry"] = registry_readback(data, output / "registry", promotion)
    receipt["result"] = "passed"
    rc.save(output / "readback.json", receipt)
    print("Independent published-byte readback passed:", TAG, receipt["registry"]["aliases"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    prepare_parser = sub.add_parser("prepare")
    prepare_parser.add_argument("--dir", required=True)
    prepare_parser.add_argument("--source", required=True)
    prepare_parser.add_argument("--timeout", type=int, default=0)
    retry_parser = sub.add_parser("certify-retry")
    retry_parser.add_argument("--dir", required=True)
    readback_parser = sub.add_parser("readback")
    readback_parser.add_argument("--dir", required=True)
    readback_parser.add_argument("--output", required=True)
    readback_parser.add_argument("--image-only", action="store_true")
    for command_parser in (prepare_parser, retry_parser, readback_parser):
        command_parser.add_argument("--tag", choices=CERTIFIED_TAGS, default=CERTIFIED_TAGS[0])
    args = parser.parse_args()
    configure_tag(args.tag)
    if args.action == "prepare":
        prepare(args.dir, args.source, args.timeout)
    elif args.action == "certify-retry":
        certify_retry(args.dir)
    else:
        readback(args.dir, args.output, image_only=args.image_only)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("certified publication/readback blocked:", error, file=sys.stderr)
        sys.exit(1)
