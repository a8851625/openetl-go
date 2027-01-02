#!/usr/bin/env python3
"""Build once, certify preserved assets, and promote those same bytes."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import uuid
import zipfile

from candidate_prepublication import build_assets

ROOT = Path(__file__).resolve().parents[1]
MATRIX = (
    "hack/e2e.sh", "hack/e2e-http-source.sh", "hack/e2e-mysql-postgres.sh",
    "hack/e2e-cdc-mysql.sh", "hack/e2e-cdc-postgres.sh", "hack/e2e-snapshot-cdc.sh",
    "hack/e2e-clickhouse.sh", "hack/e2e-snapshot-cdc-clickhouse.sh",
    "hack/e2e-kafka.sh", "hack/e2e-kafka-raw-ods.sh",
    "hack/e2e-kafka-multitable-clickhouse.sh", "hack/e2e-debezium-mysql.sh",
    "hack/e2e-postgres-cdc.sh", "hack/e2e-s3-minio.sh",
    "hack/e2e-doris.sh", "hack/e2e-doris-source-order.sh",
)
PRIMARY = ("hack/e2e-path-mysql-cdc-mysql.sh", "hack/e2e-clickhouse-replay-ordering.sh")
P1 = {
    "p1-health": "hack/health_ui_e2e.py",
    "p1-references": "hack/connection_reference_ui_e2e.py",
    "p1-recovery": "hack/recovery_ui_e2e.py",
    "first-sync": "hack/first_sync_ui_e2e.py",
    "multi-table": "hack/multi_table_ui_e2e.py",
}
RUN_HISTORY_CHECKS = {
    "run_history_start_failure_persisted", "run_history_success_preserves_failure",
    "run_history_restart_error_fidelity", "run_history_ui_expands_error_and_remediation",
    "run_history_ui_refresh_keeps_error", "run_history_exact_link_refresh_unknown_association",
}
DIAGNOSTIC_PATH_CHECKS = {
    "ch_dedup_crash_window": {"native_diagnostic_timeline", "http_diagnostic_timeline"},
    "ch_dedup_crash_window_multitable": {"native_multitable_diagnostic_timeline", "http_multitable_diagnostic_timeline"},
}
MULTI_TABLE_CHECKS = (
    "three_real_tables_and_distinct_primary_keys", "one_normal_spec_per_table_target_metadata_keys",
    "three_concrete_preflight_targets_keys_snapshot_and_ddl", "actual_target_collision_blocks",
    "missing_primary_key_blocks_history_skip", "actual_source_select_permission_blocks",
    "actual_old_target_version_blocks", "actual_wrong_target_sorting_key_blocks",
    "actual_target_insert_permission_blocks", "enabled_role_grant_restores_write_permission",
    "actual_target_create_permission_blocks", "unreachable_tables_remain_unknown",
    "preflight_does_not_execute_ddl", "each_table_has_common_digest_and_current_final_read",
    "empty_selection_disables_run_and_clears_previous_report", "single_table_content_difference_is_not_count_mismatch",
    "count_only_scope_remains_unverified", "unsupported_type_does_not_certify_other_table_or_whole_task",
    "unreachable_target_clears_old_match_in_ui", "refresh_preserves_id_and_requires_current_verification",
    "direct_link_resolves_same_id_and_tables", "waiting_for_this_run_never_claims_existing_content_verified",
    "one_table_fault_keeps_users_identity", "mixed_dlq_has_exact_table_and_key_identity",
    "mixed_dry_run_writes_no_data_and_deletes_no_dlq", "mixed_partial_replay_has_real_completed_prefix_and_remaining",
    "mixed_partial_outcome_reports_real_backlog", "mixed_replay_drains_real_remaining_record",
    "resync_running_task_is_disabled_and_shared_impact_visible", "backend_resync_requires_quiescent_whole_pipeline",
    "resync_preserves_other_table_data_and_shared_anchor", "multi_sink_ack_precedes_checkpoint_commit",
    "multi_dlq_save_failure_cannot_advance_checkpoint", "multi_final_current_content_matches_after_recovery",
    "rr1_queue_overflow_is_visible_failure", "rr1_overflow_keeps_original_durable_position",
    "rr1_overflow_restart_recovers_1037_business_keys", "rr1_overflow_replayed_range_is_durable",
    "rr1_overflow_restart_has_no_loss_or_pending_dlq",
    *tuple(prefix + table for prefix in (
        "initial_snapshot_", "insert_update_delete_", "mixed_replay_returns_each_record_to_its_target_",
        "selected_resync_recovers_table_and_paused_changes_", "multi_ack_checkpoint_crash_replay_no_loss_",
        "multi_undurable_failure_restart_no_loss_", "multi_checkpoint_reset_replay_absorbed_",
    ) for table in ("orders", "order_items", "users")),
)
FIRST_SYNC_CHECKS = (
    "same_candidate_complete_first_run_smoke", "initial_demo_stops_before_user_task", "created_task_route_uses_server_id",
    "shared_method_current_read_and_full_scope", "actual_checkpoint_reset_replay_absorbed",
    "unselected_source_rows_never_reach_primary_target", "unselected_source_tables_create_no_primary_dlq", "twenty_dlq_rows_are_exact_selected_orders",
    "twenty_failures_have_one_durable_fault_identity", "dry_run_keeps_all_rows_and_writes_no_target_data",
    "fault_context_survives_reload", "same_fault_connection_is_validated", "open_same_fault_replay_confirmation",
    "partial_replay_reports_nineteen_completed_and_one_retained", "same_fault_is_resolved_with_twenty_replayed",
    "partial_outcome_uses_real_completion_and_remaining", "confirmed_replay_drains_remaining_record",
    "twenty_failed_rows_recovered_without_resnapshot", "replay_metric_includes_partial_completed_prefix",
    "resolved_fact_survives_refresh", "recovery_rechecks_same_pipeline_current_data",
    "sink_acked_while_checkpoint_is_still_old", "ack_checkpoint_crash_replays_without_loss",
    "normal_cdc_checkpoint_matches_acknowledged_row", "crash_replayed_row_has_durable_checkpoint",
    "stop_start_preserves_last_durable_source_position", "recovered_undurable_row_has_durable_checkpoint",
    "dlq_persistence_failure_does_not_advance_checkpoint", "source_restart_recovers_undurable_failure_without_loss",
    "final_current_business_data_matches_after_all_recovery_scenarios",
)
FIRST_SYNC_CORE_CHECKS = (
    "token_authentication", "100_rows_preexist", "initial_full_snapshot_matches_all_fields",
    "insert_update_delete_matches_all_fields", "same_key_restart_preserves_data",
    "wrong_key_not_reported_ready", "wrong_key_preserves_encrypted_spec",
    "original_key_recovers_existing_state", "correct_credentials_recover_preserved_state",
    "running_process_matches_preserved_complete_app",
)
PATHS = (
    "mysql_cdc__mysql_upsert", "mysql_snap_cdc__ch_rmt",
    "mysql_snap_cdc__ch_rmt_composite_pk", "ch_dedup_crash_window",
    "ch_dedup_crash_window_multitable", "kafka_envelope_roundtrip",
    "schema_contract_enforcement",
)
BETA_UPGRADE = tuple("beta27-" + backend for backend in ("sqlite", "mysql", "postgres"))
STABLE_UPGRADE = tuple("stable09-" + backend for backend in ("sqlite", "mysql", "postgres"))
REQUIRED = (*BETA_UPGRADE, *STABLE_UPGRADE, *MATRIX, *PRIMARY, "tagged", *P1, "readiness")
PLATFORMS = {("linux", "amd64"), ("linux", "arm64"), ("darwin", "amd64"),
             ("darwin", "arm64"), ("windows", "amd64")}
FIXTURE_IMAGES = (
    "docker.io/library/mysql:8.0", "docker.io/library/postgres:16-alpine",
    "docker.io/library/redis:7-alpine", "docker.io/redpandadata/redpanda:v24.1.1",
    "docker.io/clickhouse/clickhouse-server:24.3",
    "docker.io/clickhouse/clickhouse-server:24.3-alpine",
    "quay.io/minio/minio:RELEASE.2024-07-16T23-46-41Z",
    "docker.io/apache/doris:fe-2.1.11", "docker.io/apache/doris:be-2.1.11",
)


def utc():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def digest(value):
    value = value.removeprefix("sha256:")
    if not re.fullmatch(r"[a-f0-9]{64}", value):
        raise ValueError("invalid image identity")
    return "sha256:" + value


def command(args, *, env=None, log=None, cwd=ROOT, check=True):
    if log is None:
        r = subprocess.run(args, cwd=cwd, env=env, text=True, capture_output=True)
    else:
        with Path(log).open("w") as f:
            r = subprocess.run(args, cwd=cwd, env=env, text=True, stdout=f, stderr=subprocess.STDOUT)
    if check and r.returncode:
        raise RuntimeError(f"command failed ({r.returncode}): {args[0]} {args[1:3]} "
                           + (f"(see {log})" if log else r.stderr[-4000:]))
    return r


def cli():
    # Keep the repository's docker-first selection, unless explicitly forced.
    value = os.environ.get("CONTAINER_CLI") or shutil.which("docker") or shutil.which("podman")
    if not value:
        raise RuntimeError("container CLI unavailable")
    return value


def inspect_image(image):
    body = command([cli(), "image", "inspect", image]).stdout
    info = json.loads(body)[0]
    return {"id": digest(info["Id"]), "architecture": info["Architecture"],
            "labels": info.get("Config", {}).get("Labels") or {}}


def save_image(reference, path):
    args = [cli(), "save", "-o", str(path)]
    if Path(cli()).name == "podman":
        args += ["--format", "docker-archive"]
    command([*args, reference])


def image_archive_config(path):
    # Docker 29's inspect Id can name an OCI index, whereas Podman's Id names
    # the configuration. The preserved configuration is portable and includes
    # rootfs diff IDs, binding every uncompressed filesystem layer.
    with tarfile.open(path, "r:*") as archive:
        manifest = json.load(archive.extractfile("manifest.json"))
        if len(manifest) != 1:
            raise ValueError("candidate image archive must contain one execution image")
        name = manifest[0]["Config"]
        safe_members([name])
        member = archive.getmember(name)
        if not member.isfile():
            raise ValueError("candidate image config is not a regular file")
        body = archive.extractfile(member).read()
    config = json.loads(body)
    return {"id": "sha256:" + hashlib.sha256(body).hexdigest(),
            "architecture": config["architecture"], "labels": config.get("config", {}).get("Labels") or {}}


def config_of_image(reference):
    with tempfile.TemporaryDirectory(prefix="openetl-image-config-") as folder:
        path = Path(folder) / "image.tar"
        save_image(reference, path)
        return image_archive_config(path)


def input_hash(root=ROOT):
    # Pack/UI outputs are generated from these frozen source inputs.
    names = command(["git", "ls-files", "-z"], cwd=root).stdout.split("\0")
    h = hashlib.sha256()
    for name in sorted(filter(None, names)):
        if name == "internal/packed/packed.go" or name.startswith("resource/public/"):
            continue
        path = root / name
        if path.is_file():
            h.update(name.encode() + b"\0" + bytes.fromhex(sha(path)))
    return h.hexdigest()


def save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, indent=2) + "\n")
    tmp.replace(path)


def owned_path(base, relative):
    path = (Path(base) / relative).resolve()
    if not path.is_relative_to(Path(base).resolve()):
        raise ValueError("candidate path escapes its directory")
    return path


def safe_members(names):
    for name in names:
        p = PurePosixPath(name)
        if p.is_absolute() or ".." in p.parts:
            raise ValueError("unsafe archive member")


def binary_header(body, goos, goarch):
    if goos == "linux":
        if body[:4] != b"\x7fELF" or len(body) < 20:
            return False
        endian = "<" if body[5] == 1 else ">"
        return struct.unpack(endian + "H", body[18:20])[0] == {"amd64": 62, "arm64": 183}[goarch]
    if goos == "darwin":
        if body[:4] not in (b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf") or len(body) < 8:
            return False
        endian = "<" if body[:4] == b"\xcf\xfa\xed\xfe" else ">"
        return struct.unpack(endian + "I", body[4:8])[0] == {"amd64": 0x1000007, "arm64": 0x100000C}[goarch]
    if goos == "windows" and body[:2] == b"MZ" and len(body) >= 64:
        offset = struct.unpack("<I", body[60:64])[0]
        return len(body) >= offset + 6 and body[offset:offset + 4] == b"PE\0\0" \
            and struct.unpack("<H", body[offset + 4:offset + 6])[0] == 0x8664
    return False


def archive_binary(path, member, *, destination=None):
    if str(path).endswith(".zip"):
        with zipfile.ZipFile(path) as z:
            names = z.namelist()
            safe_members(names)
            if any(stat.S_ISLNK(info.external_attr >> 16) for info in z.infolist()):
                raise ValueError("candidate archive must not contain links")
            matches = [n for n in names if PurePosixPath(n).name == member]
            if len(matches) != 1:
                raise ValueError("archive must contain one matching executable")
            data = z.read(matches[0])
            configs = [n for n in names if n.endswith("manifest/config/config.yaml")]
            config_data = z.read(configs[0]) if destination and len(configs) == 1 else None
    else:
        with tarfile.open(path, "r:*") as t:
            members = t.getmembers()
            safe_members(m.name for m in members)
            if any(m.issym() or m.islnk() for m in members):
                raise ValueError("candidate archive must not contain links")
            matches = [m for m in members if m.isfile() and PurePosixPath(m.name).name == member]
            if len(matches) != 1:
                raise ValueError("archive must contain one matching executable")
            data = t.extractfile(matches[0]).read()
            names = [m.name for m in members]
            configs = [m for m in members if m.isfile() and m.name.endswith("manifest/config/config.yaml")]
            config_data = t.extractfile(configs[0]).read() if destination and len(configs) == 1 else None
    if len(configs) != 1 \
            or not any(PurePosixPath(n).name == "LICENSE" for n in names):
        raise ValueError("archive is missing its runtime config or license")
    if destination:
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
        destination.chmod(0o755)
        # The packed release executable still reads its distribution config.
        # Preserve the config from this same archive, never from the checkout.
        config_path = destination.parent / "manifest/config/config.yaml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_bytes(config_data)
    return data


def candidate(base, *, files=True):
    base = Path(base).resolve()
    data = json.loads((base / "candidate.json").read_text())
    if data.get("format") != "openetl-candidate/v1" \
            or not re.fullmatch(r"[a-f0-9]{40}", data.get("source", {}).get("commit", "")):
        raise ValueError("invalid candidate source/format")
    if data["source"].get("dirty") is not False:
        raise ValueError("dirty source cannot certify a release candidate")
    expected = {(variant, goos, arch) for variant in ("default", "extism") for goos, arch in PLATFORMS}
    keys = {(b["variant"], b["goos"], b["goarch"]) for b in data["binaries"]}
    if keys != expected or len(data["binaries"]) != len(expected) or len(data["archives"]) != len(expected):
        raise ValueError("candidate platform/variant matrix is incomplete")
    digest(data["image"]["id"])
    selected = next(b for b in data["binaries"] if (b["variant"], b["goos"], b["goarch"]) ==
                    ("default", "linux", data["image"]["architecture"]))
    if selected["sha256"] != data["image"]["binary_sha256"]:
        raise ValueError("image and archive executable identities disagree")
    if files:
        for asset in data["archives"]:
            if sha(owned_path(base, asset["path"])) != asset["sha256"]:
                raise ValueError("archive hash changed")
        checksum = owned_path(base, data["checksum_file"]["path"])
        if sha(checksum) != data["checksum_file"]["sha256"]:
            raise ValueError("checksum file hash changed")
        rows = [line.split("  ", 1) for line in checksum.read_text().splitlines()]
        expected_sums = {Path(a["path"]).name: a["sha256"] for a in data["archives"]}
        if len(rows) != len(expected_sums) or any(len(row) != 2 for row in rows) \
                or {row[1]: row[0] for row in rows} != expected_sums:
            raise ValueError("checksum file does not match the preserved archives")
        if sha(owned_path(base, data["image"]["archive"])) != data["image"]["archive_sha256"]:
            raise ValueError("image archive hash changed")
        config = image_archive_config(owned_path(base, data["image"]["archive"]))
        if config["id"] != data["image"]["id"] or config["architecture"] != data["image"]["architecture"] \
                or config["labels"].get("org.opencontainers.image.revision") != data["source"]["commit"]:
            raise ValueError("saved image configuration/source identity mismatch")
        if data["build"].get("snapshot") is False \
                and config["labels"].get("org.opencontainers.image.version") != data.get("version"):
            raise ValueError("saved non-snapshot image version mismatch")
        for binary in data["binaries"]:
            body = archive_binary(owned_path(base, binary["archive"]), binary["member"])
            if hashlib.sha256(body).hexdigest() != binary["sha256"] \
                    or not binary_header(body[:4096], binary["goos"], binary["goarch"]):
                raise ValueError("archive executable identity/platform mismatch")
    return data


def runtime_binary(base, data, *, image=False):
    goos = "linux" if image else {"Darwin": "darwin", "Linux": "linux", "Windows": "windows"}[platform.system()]
    arch = data["image"]["architecture"] if image else {"x86_64": "amd64", "AMD64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[platform.machine()]
    binary = next(b for b in data["binaries"] if (b["variant"], b["goos"], b["goarch"]) == ("default", goos, arch))
    path = Path(base) / "runtime" / (goos + "_" + arch) / binary["member"]
    archive_binary(owned_path(base, binary["archive"]), binary["member"], destination=path)
    if sha(path) != binary["sha256"]:
        raise ValueError("extracted executable hash mismatch")
    return path, binary["sha256"]


def load(base, data):
    command([cli(), "load", "-i", str(owned_path(base, data["image"]["archive"]))])
    info = None
    for reference in (data["image"].get("reference"), data["image"]["id"], data["image"].get("engine_id")):
        if reference:
            try:
                info = inspect_image(reference)
                break
            except RuntimeError:
                pass
    if info is None:
        raise ValueError("saved candidate image cannot be resolved after load")
    if info["architecture"] != data["image"]["architecture"] \
            or info["labels"].get("org.opencontainers.image.revision") != data["source"]["commit"]:
        raise ValueError("loaded image source/identity mismatch")
    if config_of_image(info["id"])["id"] != data["image"]["id"]:
        raise ValueError("loaded image configuration hash mismatch")
    r = command([cli(), "run", "--rm", "--entrypoint", "sha256sum", info["id"],
                 data["image"]["binary_path"]])
    if r.stdout.split()[0] != data["image"]["binary_sha256"]:
        raise ValueError("image executable hash mismatch")
    return info


def build(base, snapshot, arch, version=None):
    if version is not None and snapshot:
        raise ValueError("an explicit prepublication version cannot be built as a snapshot")
    base = Path(base).resolve()
    if base.exists() and any(base.iterdir()):
        raise ValueError("candidate output must be a new empty directory; existing bytes are never rebuilt in place")
    base.mkdir(parents=True, exist_ok=True)
    if command(["git", "status", "--porcelain"]).stdout:
        raise ValueError("candidate build requires a clean isolated source checkout")
    revision = command(["git", "rev-parse", "HEAD"]).stdout.strip()
    frozen = input_hash()
    started = utc()
    command(["npm", "ci", "--no-audit", "--no-fund"], cwd=ROOT / "web", log=base / "npm-ci.log")
    command(["npm", "run", "build"], cwd=ROOT / "web", log=base / "ui-build.log")
    node = "const fs=require('node:fs'),YAML=require(process.argv[1]);process.stdout.write(JSON.stringify(YAML.parse(fs.readFileSync(process.argv[2],'utf8'))));"
    cfg = json.loads(command(["node", "-e", node, str(ROOT / "web/node_modules/yaml"),
                              str(ROOT / ".goreleaser.yml")]).stdout)
    cfg["dist"] = str(base / "dist")
    for item in cfg.get("dockers", []):
        item["goarch"] = arch
        item["image_templates"] = ["openetl-candidate:" + uuid.uuid4().hex[:16]]
        item["build_flag_templates"] = ["--platform=linux/" + arch,
            "--label=org.opencontainers.image.revision=" + revision,
            "--label=org.opencontainers.image.version={{.Version}}"]
    config = base / "goreleaser.json"
    save(config, cfg)  # JSON is a YAML subset; no second configuration authority.
    env = {**os.environ, "SKIP_UI": "1", "GOTOOLCHAIN": "go1.24.13"}
    tool = os.environ.get("GORELEASER", "goreleaser")
    args = [tool, "release", "--skip=publish", "--clean", "--parallelism=2",
            "--timeout=45m", "--config", str(config)]
    if snapshot:
        args.append("--snapshot")
    if version is None:
        command(args, env=env, log=base / "build.log")
    else:
        build_assets(ROOT, base, cfg, version, revision, arch, command, cli)
    if input_hash() != frozen:
        raise ValueError("source inputs changed during candidate generation")
    metadata = json.loads((base / "dist/metadata.json").read_text())
    artifacts = json.loads((base / "dist/artifacts.json").read_text())
    binaries, archives = [], []
    for item in artifacts:
        if item.get("type") not in ("Binary", "Archive"):
            continue
        path = Path(item["path"])
        if not path.is_absolute():
            path = ROOT / path
        relative = str(path.resolve().relative_to(base))
        variant = "extism" if "extism" in item["name"] else "default"
        record = {"variant": variant, "goos": item["goos"], "goarch": item["goarch"],
                  "path": relative, "sha256": sha(path), "name": item["name"]}
        (binaries if item["type"] == "Binary" else archives).append(record)
    for binary in binaries:
        matching = next(a for a in archives if (a["variant"], a["goos"], a["goarch"]) ==
                        (binary["variant"], binary["goos"], binary["goarch"]))
        binary["archive"], binary["member"] = matching["path"], Path(binary["path"]).name
    if version is not None:
        (base / "dist/checksums.txt").write_text("".join(a["sha256"] + "  " + Path(a["path"]).name + "\n"
                                                       for a in archives))
    image_record = next(a for a in artifacts if a.get("type") == "Docker Image")
    image = inspect_image(image_record["name"])
    image_binary = next(b for b in binaries if (b["variant"], b["goos"], b["goarch"]) == ("default", "linux", arch))
    image.update({"archive": "candidate-image.tar", "binary_path": "/app/openetl-go",
                  "binary_sha256": image_binary["sha256"]})
    image["engine_id"], image["reference"] = image["id"], image_record["name"]
    save_image(image["reference"], base / image["archive"])
    image["id"] = image_archive_config(base / image["archive"])["id"]
    image["archive_sha256"] = sha(base / image["archive"])
    data = {"format": "openetl-candidate/v1", "source": {"commit": revision, "dirty": False, "input_sha256": frozen},
            "version": metadata["version"], "build": {"started_at": started, "finished_at": utc(),
            "snapshot": snapshot, "mode": "prepublication" if version is not None else "goreleaser",
            "go": command(["go", "version"], env=env).stdout.strip(),
            "goreleaser": command([tool, "--version"]).stdout.strip()},
            "image": image, "binaries": binaries, "archives": archives,
            "checksum_file": {"path": "dist/checksums.txt", "sha256": sha(base / "dist/checksums.txt")}}
    save(base / "candidate.json", data)
    candidate(base)
    load(base, data)
    print("Candidate captured:", revision, image["id"], "10 archives; build/publish separated")


def case_dir(base, name):
    return Path(base) / "results" / name.replace("/", "__")


def case_artifact_hashes(folder, name):
    folder = Path(folder)
    paths = []
    if name == "tagged":
        paths = [folder / "paths" / (path_id + ".json") for path_id in PATHS]
    elif name in P1 or name == "readiness":
        paths = [folder / "probe/result.json"]
        paths += [p for p in (folder / "probe").iterdir()
                  if p.is_file() and p.suffix in (".json", ".log", ".js", ".png") and p not in paths]
        if name == "first-sync":
            paths += [p for p in (folder / "probe/core").iterdir()
                      if p.is_file() and p.suffix in (".json", ".log")]
    return {str(p.relative_to(folder)): sha(p) for p in sorted(paths)}


def verify_runtime_operations(folder, name):
    if name == "p1-health":
        required = {Path(folder) / "probe/result.json": RUN_HISTORY_CHECKS}
    elif name == "tagged":
        required = {Path(folder) / "paths" / (path + ".json"): checks
                    for path, checks in DIAGNOSTIC_PATH_CHECKS.items()}
    else:
        return
    for path, names in required.items():
        probe = json.loads(path.read_text())
        checks = probe.get("checks", [])
        if probe.get("result") != "passed" or not names.issubset({c.get("name") for c in checks}) \
                or any(c.get("result") != "passed" for c in checks):
            raise ValueError("runtime operations evidence is incomplete: " + name)


def verify_first_sync_probe(folder, data, *, execution_image_id=None):
    folder = Path(folder) / "probe"
    probe = json.loads((folder / "result.json").read_text())
    core_path = folder / "core/result.json"
    core = json.loads(core_path.read_text())
    provider_id = digest(execution_image_id or core.get("image_id", ""))
    for value, required, key in ((probe, FIRST_SYNC_CHECKS, "result"), (core, FIRST_SYNC_CORE_CHECKS, "passed")):
        checks = value.get("checks", [])
        names = {check.get("name") for check in checks}
        if value.get("result") != "passed" or value.get("cleanup_passed") is not True \
                or not set(required).issubset(names) or any(check.get(key) != ("passed" if key == "result" else True) for check in checks) \
                or digest(value.get("image_id", "")) != provider_id \
                or digest(value.get("image_config_digest", "")) != digest(data["image"]["id"]) \
                or value.get("executable_sha256") != data["image"]["binary_sha256"]:
            raise ValueError("first-sync evidence does not cover the complete preserved app")
    if probe.get("phase") != "all" or probe.get("core_smoke_sha256") != sha(core_path):
        raise ValueError("partial or mismatched first-sync evidence cannot certify delivery")


def verify_multi_table_probe(folder, data, *, execution_image_id=None):
    probe = json.loads((Path(folder) / "probe/result.json").read_text())
    checks = probe.get("checks", [])
    names = {check.get("name") for check in checks}
    if probe.get("format") != "openetl-multi-table-ui/v1" or probe.get("phase") != "all" \
            or probe.get("result") != "passed" or probe.get("cleanup_passed") is not True \
            or not set(MULTI_TABLE_CHECKS).issubset(names) or any(check.get("passed") is not True or check.get("result") != "passed" for check in checks) \
            or digest(probe.get("image_id", "")) != digest(execution_image_id or probe.get("image_id", "")) \
            or digest(probe.get("image_config_digest", "")) != digest(data["image"]["id"]) \
            or probe.get("executable_sha256") != data["image"]["binary_sha256"]:
        raise ValueError("multi-table evidence does not cover the complete preserved app")


def test_env(base, data, execution_image=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("ETL_")}
    for key in ("MYSQL_DSN", "POSTGRES_DSN", "MYSQL_HOST", "PGHOST", "POSTGRES_HOST"):
        env.pop(key, None)
    binary, expected = runtime_binary(base, data)
    env.update({"IMAGE": execution_image or data["image"]["id"], "E2E_SKIP_BUILD": "1",
                "OPENETL_IMAGE_BINARY": data["image"]["binary_path"],
                "OPENETL_BIN": str(binary), "E2E_EXPECTED_BINARY_SHA256": expected,
                "E2E_CANDIDATE_REQUIRED": "1", "TESTCONTAINERS_RYUK_DISABLED": "true",
                "GOTOOLCHAIN": "go1.24.13"})
    return env, expected


def dependency_images():
    result = {}
    for name in FIXTURE_IMAGES:
        r = command([cli(), "image", "inspect", name], check=False)
        if r.returncode == 0:
            result[name] = digest(json.loads(r.stdout)[0]["Id"])
    return result


def run_case(base, name):
    if name not in REQUIRED:
        raise ValueError("unknown mandatory candidate case")
    data = candidate(base)
    if command(["git", "rev-parse", "HEAD"]).stdout.strip() != data["source"]["commit"] \
            or input_hash() != data["source"]["input_sha256"]:
        raise ValueError("test source differs from the candidate's frozen inputs")
    loaded = load(base, data)
    env, expected = test_env(base, data, loaded["id"])
    folder = case_dir(base, name)
    if folder.exists():
        raise ValueError("case output already exists; preserve it and use a new run directory")
    folder.mkdir(parents=True)
    source = folder / "source"
    command(["git", "worktree", "add", "--detach", str(source), data["source"]["commit"]])
    env["E2E_EVIDENCE_ROOT"] = str(folder / "paths")
    started, result, error, code = utc(), "failed", "", None
    try:
        if name in BETA_UPGRADE:
            args = ["bash", str(source / "hack/e2e-beta27-upgrade.sh"), name.removeprefix("beta27-")]
        elif name in STABLE_UPGRADE:
            args = ["bash", str(source / "hack/e2e-previous-stable-upgrade.sh"), name.removeprefix("stable09-")]
        elif name in MATRIX + PRIMARY:
            args = ["bash", str(source / name)]
        elif name == "tagged":
            env.update({"E2E_DIAGNOSTICS": "1", "ETL_DIAGNOSTICS_SAMPLE_EVERY": "1"})
            args = ["go", "test", "-tags=e2e", "-count=1", "-p=1", "-timeout=40m",
                    "./internal/etl/e2e/...", "-e2e.strict", "-v"]
        elif name in P1:
            args = [sys.executable, str(source / P1[name]), "--cli", cli(),
                    "--image", loaded["id"], "--out", str(folder / "probe")]
            if name in {"first-sync", "multi-table"}: args += ["--phase", "all"]
        else:
            args = [sys.executable, str(source / "hack/candidate_readiness_e2e.py"),
                    "--cli", cli(), "--image", loaded["id"], "--out", str(folder / "probe"),
                    "--manifest", str(Path(base) / "connector-evidence.json")]
        completed = command(args, env=env, log=folder / "command.log", cwd=source, check=False)
        code = completed.returncode
        if code != 0:
            raise RuntimeError("mandatory case exited " + str(code))
        text = (folder / "command.log").read_text()
        if re.search(r"(?m)^\s*(?:SKIP:|\[SKIP\]|=== SKIPPED)", text):
            result = "skipped"
            raise RuntimeError("mandatory case reported a skip")
        if name == "tagged":
            for path_id in PATHS:
                evidence = json.loads((folder / "paths" / (path_id + ".json")).read_text())
                if evidence.get("result") != "passed" or not evidence.get("checks") \
                        or any(c["result"] != "passed" for c in evidence["checks"]) \
                        or evidence["commit"] != data["source"]["commit"] \
                        or evidence.get("asset", {}).get("binary_sha256") != expected:
                    raise ValueError("tagged path did not certify this candidate: " + path_id)
        if name in P1 or name == "readiness":
            probe = json.loads((folder / "probe/result.json").read_text())
            if probe["result"] != "passed" or not probe["checks"] \
                    or any(c["result"] != "passed" for c in probe["checks"]) \
                    or digest(probe["image_id"]) != loaded["id"]:
                raise ValueError("browser/readiness evidence did not certify this image")
        if name == "first-sync": verify_first_sync_probe(folder, data, execution_image_id=loaded["id"])
        if name == "multi-table": verify_multi_table_probe(folder, data, execution_image_id=loaded["id"])
        verify_runtime_operations(folder, name)
        if config_of_image(loaded["id"])["id"] != data["image"]["id"]:
            raise ValueError("candidate image changed during certification")
        candidate(base)
        result = "passed"
    except Exception as exc:
        error = str(exc)
    finally:
        # The detached test checkout is task-owned; preserve logs and generated
        # path evidence outside it. User checkouts are never reset or cleaned.
        command(["git", "worktree", "remove", "--force", str(source)], check=False)
    report = {"name": name, "source_commit": data["source"]["commit"], "image_id": data["image"]["id"],
              "execution_image_id": loaded["id"], "execution_config_id": data["image"]["id"],
              "binary_sha256": expected if name == "tagged" else data["image"]["binary_sha256"],
              "started_at": started, "finished_at": utc(),
              "result": result, "exit_code": code, "error": error,
              "log_sha256": sha(folder / "command.log") if (folder / "command.log").exists() else None,
              "artifact_sha256": case_artifact_hashes(folder, name) if result == "passed" else {},
              "container_runtime": command([cli(), "--version"]).stdout.strip(),
              "dependency_images": dependency_images()}
    save(folder / "result.json", report)
    print(name, result, error)
    if result != "passed":
        raise RuntimeError("candidate certification failed: " + name)


def reports(base, names):
    data = candidate(base)
    out = []
    for name in names:
        folder = case_dir(base, name)
        value = json.loads((folder / "result.json").read_text())
        digest(value.get("execution_image_id", ""))
        if value["name"] != name or value["source_commit"] != data["source"]["commit"] \
                or value["image_id"] != data["image"]["id"] or value["result"] != "passed" \
                or value.get("execution_config_id") != data["image"]["id"] \
                or value["binary_sha256"] not in ({b["sha256"] for b in data["binaries"] if b["variant"] == "default"}
                                                  if name == "tagged" else {data["image"]["binary_sha256"]}) \
                or value["exit_code"] != 0 or sha(folder / "command.log") != value["log_sha256"] \
                or value.get("artifact_sha256") != case_artifact_hashes(folder, name):
            raise ValueError("missing, failed or mismatched mandatory evidence: " + name)
        start = dt.datetime.fromisoformat(value["started_at"].replace("Z", "+00:00"))
        end = dt.datetime.fromisoformat(value["finished_at"].replace("Z", "+00:00"))
        if end < start or start < dt.datetime.fromisoformat(data["build"]["finished_at"].replace("Z", "+00:00")) \
                or end > dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=5):
            raise ValueError("invalid candidate evidence execution window")
        if dt.datetime.now(dt.timezone.utc) - end > dt.timedelta(days=30):
            raise ValueError("mandatory candidate evidence expired; rerun the case on the same bytes")
        if name == "first-sync": verify_first_sync_probe(folder, data, execution_image_id=value["execution_image_id"])
        if name == "multi-table": verify_multi_table_probe(folder, data, execution_image_id=value["execution_image_id"])
        verify_runtime_operations(folder, name)
        out.append(value)
    return out


def emit_evidence(base):
    data = candidate(base)
    runs = {r["name"]: r for r in reports(base, MATRIX)}
    manifest = json.loads((ROOT / "internal/etl/server/evidence/connector-evidence.json").read_text())
    manifest["certified_commit"] = data["source"]["commit"]
    manifest["certified_image"] = data["image"]["id"]
    manifest["certified_binary_sha256"] = data["image"]["binary_sha256"]
    for record in manifest["records"]:
        executed = [runs[name] for name in record["scripts"]]
        record.update({"commit": manifest["certified_commit"], "image": manifest["certified_image"],
                       "binary_sha256": manifest["certified_binary_sha256"],
                       "started_at": min(r["started_at"] for r in executed),
                       "finished_at": max(r["finished_at"] for r in executed), "verified": True})
        finish = dt.datetime.fromisoformat(record["finished_at"].replace("Z", "+00:00"))
        record["expires_at"] = (finish + dt.timedelta(hours=manifest["policy"]["max_age_hours"])).isoformat().replace("+00:00", "Z")
        record["dependencies"] = {"go": data["build"]["go"], "container_runtime": executed[0]["container_runtime"],
                                  "fixture_images": json.dumps({k: v for r in executed for k, v in r["dependency_images"].items()}, sort_keys=True)}
        record["note"] = "Executed on this preserved candidate; raw per-script logs and image identities are retained in its certification bundle."
    save(Path(base) / "connector-evidence.json", manifest)


def collect(base):
    data = candidate(base)
    values = reports(base, REQUIRED)
    emit_evidence(base)
    tagged = case_dir(base, "tagged") / "paths"
    command(["bash", str(ROOT / "hack/check-connector-evidence.sh"), "-strict",
             "-manifest", str(Path(base) / "connector-evidence.json"), "-path-evidence", str(tagged),
             "-commit", data["source"]["commit"], "-image", data["image"]["id"]],
            log=Path(base) / "strict-evidence.log")
    report = {"format": "openetl-candidate-certification/v1", "source_commit": data["source"]["commit"],
              "candidate_sha256": sha(Path(base) / "candidate.json"), "image_id": data["image"]["id"],
              "image_binary_sha256": data["image"]["binary_sha256"], "result": "passed",
              "started_at": min(v["started_at"] for v in values), "finished_at": utc(),
              "cases": values, "connector_evidence_sha256": sha(Path(base) / "connector-evidence.json")}
    save(Path(base) / "certification.json", report)
    verify(base)
    print("Candidate certification passed:", len(values), "mandatory cases; seven tagged path artifacts")


def verify(base, *, expected_source=None, expected_version=None):
    data = candidate(base)
    if expected_source is not None and (not re.fullmatch(r"[a-f0-9]{40}", expected_source)
                                       or data["source"]["commit"] != expected_source):
        raise ValueError("candidate source differs from expected exact source")
    if expected_version is not None and data.get("version") != expected_version:
        raise ValueError("candidate version differs from expected non-snapshot release version")
    if expected_version is not None and data["build"].get("snapshot") is not False:
        raise ValueError("candidate build is not explicitly non-snapshot")
    report = json.loads((Path(base) / "certification.json").read_text())
    if report.get("format") != "openetl-candidate-certification/v1" or report.get("result") != "passed" \
            or report["source_commit"] != data["source"]["commit"] \
            or report["candidate_sha256"] != sha(Path(base) / "candidate.json") \
            or report["image_id"] != data["image"]["id"] \
            or report["image_binary_sha256"] != data["image"]["binary_sha256"] \
            or report["connector_evidence_sha256"] != sha(Path(base) / "connector-evidence.json"):
        raise ValueError("candidate/report identity mismatch")
    if {v["name"] for v in report["cases"]} != set(REQUIRED) or len(report["cases"]) != len(REQUIRED):
        raise ValueError("mandatory certification matrix is incomplete")
    if reports(base, REQUIRED) != report["cases"]:
        raise ValueError("certification case evidence changed")
    finish = dt.datetime.fromisoformat(report["finished_at"].replace("Z", "+00:00"))
    if dt.datetime.now(dt.timezone.utc) - finish > dt.timedelta(days=30):
        raise ValueError("candidate certification expired; recertify the same bytes")
    return data


def stage_evidence(base, *, expected_source, expected_version=None):
    """Verify the complete preserved candidate before staging its exact bytes."""
    data = verify(base, expected_source=expected_source, expected_version=expected_version)
    if command(["git", "rev-parse", "HEAD"]).stdout.strip() != expected_source \
            or input_hash() != data["source"]["input_sha256"]:
        raise ValueError("evidence target differs from the candidate's frozen exact source")
    manifest_path = ROOT / "internal/etl/server/evidence/connector-evidence.json"
    expected = json.loads(manifest_path.read_text())
    manifest_file = Path(base) / "connector-evidence.json"
    manifest = json.loads(manifest_file.read_text())
    keys = lambda m: {(r["kind"], r["type"]): (r["scripts"], r["cases"]) for r in m["records"]}
    if len(manifest["records"]) != 16 or keys(manifest) != keys(expected) or manifest["policy"] != expected["policy"]:
        raise ValueError("candidate connector records or policy differ from the source contract")
    if manifest["certified_commit"] != expected_source or manifest["certified_image"] != data["image"]["id"] \
            or manifest["certified_binary_sha256"] != data["image"]["binary_sha256"]:
        raise ValueError("candidate connector manifest source/image/binary mismatch")
    for record in manifest["records"]:
        if record["commit"] != expected_source or record["image"] != data["image"]["id"] \
                or record["binary_sha256"] != data["image"]["binary_sha256"] or record["verified"] is not True:
            raise ValueError("candidate connector record source/image/binary mismatch")
    paths = case_dir(base, "tagged") / "paths"
    if {p.name for p in paths.glob("*.json")} != {p + ".json" for p in PATHS}:
        raise ValueError("candidate must contain exactly seven tagged paths")
    for path_id in PATHS:
        evidence = json.loads((paths / (path_id + ".json")).read_text())
        if evidence["commit"] != expected_source or evidence["result"] != "passed" or not evidence["checks"] \
                or any(c["result"] != "passed" for c in evidence["checks"]) \
                or evidence.get("asset", {}).get("binary_sha256") != data["image"]["binary_sha256"]:
            raise ValueError("tagged evidence is not bound to the candidate's exact source/binary")
    command(["bash", str(ROOT / "hack/check-connector-evidence.sh"), "-strict", "-commit", expected_source,
             "-image", data["image"]["id"], "-manifest", str(manifest_file), "-path-evidence", str(paths)],
            log=Path(base) / "stage-strict-evidence.log")
    # These files are generated in the disposable CI checkout only. The source
    # certificate remains in Git and the full new evidence in the run artifact.
    manifest_path.write_bytes(manifest_file.read_bytes())
    for path_id in PATHS:
        (ROOT / "docs/evidence" / (path_id + ".json")).write_bytes((paths / (path_id + ".json")).read_bytes())
    print("Staged 16 connector records and seven exact-source candidate paths:", expected_source, data["image"]["id"])


def bundle(base):
    verify(base)
    base = Path(base).resolve()
    path = base / "candidate-bundle.tar.gz"
    with tarfile.open(path, "w:gz") as t:
        for child in sorted(base.iterdir()):
            if child.name not in ("candidate-bundle.tar.gz", "candidate-bundle.sha256"):
                t.add(child, arcname=child.name, recursive=True)
    (base / "candidate-bundle.sha256").write_text(sha(path) + "  candidate-bundle.tar.gz\n")


def promote(base, destination, *, release_tag=None, insecure=False, image_only=False):
    data = verify(base)
    import beta28_release as certified
    protected = {certified.REGISTRY + ":" + version for tag in certified.CERTIFIED_TAGS for version in (tag, tag[1:])}
    if destination in protected and destination not in {certified.REGISTRY + ":" + str(release_tag),
                                                       certified.REGISTRY + ":" + str(release_tag).removeprefix("v")}:
        raise ValueError("publication requires its independently certified release tag")
    independent = release_tag in certified.CERTIFIED_TAGS
    notes = ROOT / "docs/release-notes-0.2.13.md" if release_tag == "v0.2.13" else None
    if notes is not None and not image_only and not notes.is_file():
        raise ValueError("frozen v0.2.13 release notes required")
    if "@" in destination or ":" not in destination.rsplit("/", 1)[-1]:
        raise ValueError("promotion destination requires an explicit tag")
    if release_tag:
        tag_commit = command(["git", "rev-parse", release_tag + "^{commit}"]).stdout.strip()
        if tag_commit != data["source"]["commit"]:
            raise ValueError("release tag does not name the certified candidate source")
    if independent:
        certified.configure_tag(release_tag)
        from beta28_release import ALIASES, bundle_hash, extract_bundle, require_tests, verify_saved
        verify(base, expected_source=tag_commit, expected_version=release_tag.removeprefix("v"))
        if destination != ALIASES[0] or insecure:
            raise ValueError("certified promotion permits only its two version GHCR aliases over TLS")
        bundle_hash(base)
        with tempfile.TemporaryDirectory(prefix="beta28-promotion-") as folder:
            extract_bundle(Path(base) / "candidate-bundle.tar.gz", folder)
            verify_saved(folder, data["source"]["commit"])
            for name in ("candidate.json", "certification.json", "connector-evidence.json"):
                if sha(Path(folder) / name) != sha(Path(base) / name):
                    raise ValueError("promotion inputs differ from the saved certified bundle")
        verify_saved(base, data["source"]["commit"])
        require_tests(base, data["source"]["commit"], initial=not image_only)
    loaded = load(base, data)
    before = data["image"]["id"]
    command([cli(), "tag", loaded["id"], destination])
    args = [cli(), "push"]
    digest_path = Path(base) / "pushed-image.digest"
    podman = Path(cli()).name == "podman"
    if podman:
        args += ["--digestfile", str(digest_path)]
    if insecure and Path(cli()).name == "podman":
        args += ["--tls-verify=false"]
    pushed = command([*args, destination])
    if podman:
        pushed_digest = digest(digest_path.read_text().strip())
    else:
        matches = re.findall(r"\bdigest:\s+(sha256:[a-f0-9]{64})\b", pushed.stdout + pushed.stderr)
        if len(matches) != 1:
            raise ValueError("registry push did not return one immutable digest")
        pushed_digest = matches[0]
    immutable = destination.rsplit(":", 1)[0] + "@" + pushed_digest
    pull = [cli(), "pull"]
    if insecure and Path(cli()).name == "podman":
        pull += ["--tls-verify=false"]
    command([*pull, immutable])
    info = json.loads(command([cli(), "image", "inspect", immutable]).stdout)[0]
    if config_of_image(immutable)["id"] != before:
        raise ValueError("registry promotion changed candidate image bytes")
    actual = command([cli(), "run", "--rm", "--entrypoint", "sha256sum", immutable,
                      data["image"]["binary_path"]]).stdout.split()[0]
    if actual != data["image"]["binary_sha256"]:
        raise ValueError("promoted executable hash mismatch")
    registry_digests = [immutable]
    if independent:
        command([cli(), "tag", loaded["id"], ALIASES[1]])
        second_args = [cli(), "push"]
        second_digest_path = Path(base) / "pushed-second-image.digest"
        if podman:
            second_args += ["--digestfile", str(second_digest_path)]
        second = command([*second_args, ALIASES[1]])
        second_digests = [digest(second_digest_path.read_text().strip())] if podman else \
            re.findall(r"\bdigest:\s+(sha256:[a-f0-9]{64})\b", second.stdout + second.stderr)
        if second_digests != [pushed_digest]:
            raise ValueError("second certified alias did not publish the same immutable digest")
        registry_digests.append(ALIASES[1].rsplit(":", 1)[0] + "@" + pushed_digest)
    receipt = {"source_commit": data["source"]["commit"], "candidate_sha256": sha(Path(base) / "candidate.json"),
               "image_id": before, "destination": destination, "registry_digests": registry_digests,
               "source_engine_id": data["image"].get("engine_id"), "loaded_image_id": loaded["id"],
               "promoted_image_id": digest(info["Id"]),
               "binary_sha256": actual, "promoted_at": utc(), "result": "passed"}
    if independent:
        receipt["aliases"] = {alias: pushed_digest for alias in ALIASES}
    if not receipt["registry_digests"]:
        raise ValueError("registry did not return an immutable digest")
    save(Path(base) / "promotion.json", receipt)
    if release_tag and not image_only:
        assets = [str(owned_path(base, a["path"])) for a in data["archives"]]
        assets += [str(Path(base) / n) for n in ("candidate-bundle.tar.gz", "candidate-bundle.sha256",
                   "candidate.json", "certification.json", "connector-evidence.json", "promotion.json")]
        assets += [str(owned_path(base, data["checksum_file"]["path"]))]
        bins = os.environ.get("AGENTFLOW_WORKSPACE_GIT_BINS")
        gh = str(Path(bins) / "gh") if bins else "gh"
        args = [gh, "release", "create", release_tag, "--verify-tag", "--title", "OpenETL-Go " + data["version"],
                "--generate-notes"]
        if independent and release_tag == "v0.2.13":
            args = args[:-1] + ["--notes-file", str(notes), "--latest"]
        if "-" in data["version"]:
            args.append("--prerelease")
        command([*args, *assets], env={**os.environ, "GH_HOST": "github.com"})
    print("Promoted preserved bytes:", before, receipt["registry_digests"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    for action in ("build", "load", "run", "emit-evidence", "collect", "verify", "stage-evidence", "bundle", "promote"):
        s = sub.add_parser(action)
        s.add_argument("--dir", required=True)
        if action == "build":
            s.add_argument("--snapshot", action="store_true")
            s.add_argument("--version", help="compile a fresh non-snapshot prepublication release candidate without a tag")
            s.add_argument("--arch", choices=("amd64", "arm64"), default="amd64")
        if action in {"verify", "stage-evidence"}:
            s.add_argument("--expected-source", required=action == "stage-evidence")
            s.add_argument("--expected-version")
        if action == "run":
            s.add_argument("--name", required=True, choices=REQUIRED)
        if action == "promote":
            s.add_argument("--destination", required=True)
            s.add_argument("--release-tag")
            s.add_argument("--insecure", action="store_true")
            s.add_argument("--image-only", action="store_true")
    args = p.parse_args()
    if args.action == "build":
        build(args.dir, args.snapshot, args.arch, args.version)
    elif args.action == "load":
        load(args.dir, candidate(args.dir))
    elif args.action == "run":
        run_case(args.dir, args.name)
    elif args.action == "emit-evidence":
        emit_evidence(args.dir)
    elif args.action == "collect":
        collect(args.dir)
    elif args.action == "verify":
        verify(args.dir, expected_source=args.expected_source, expected_version=args.expected_version)
        print("Candidate assets and mandatory results verified")
    elif args.action == "bundle":
        bundle(args.dir)
    elif args.action == "stage-evidence":
        stage_evidence(args.dir, expected_source=args.expected_source, expected_version=args.expected_version)
    elif args.action == "promote":
        promote(args.dir, args.destination, release_tag=args.release_tag, insecure=args.insecure, image_only=args.image_only)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("Candidate gate failed:", error, file=sys.stderr)
        sys.exit(1)
