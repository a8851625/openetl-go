"""Compile versioned engineering candidates without tags or release operations."""
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import tarfile
import uuid
import zipfile


def render(value, fields):
    # The checked-in GoReleaser build/archive templates use only these fields.
    # Fail closed if the configuration grows a template this builder cannot honor.
    value = re.sub(r"\s+({{-)", r"\1", value)
    value = re.sub(r"(-}})\s+", r"\1", value)
    value = re.sub(r"{{-?\s*\.(\w+)\s*-?}}", lambda m: fields[m[1]], value)
    if "{{" in value or "}}" in value:
        raise ValueError("unsupported prepublication build template")
    return value


def build_assets(root, base, cfg, version, revision, arch, command, cli):
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-beta\.\d+)?", version):
        raise ValueError("prepublication version must be an explicit non-snapshot release version")
    if {b["id"] for b in cfg["builds"]} != {"default", "extism"}:
        raise ValueError("unsupported prepublication build variants")
    env = {**os.environ, "SKIP_UI": "1", "GOTOOLCHAIN": "go1.24.13"}
    for index, hook in enumerate(cfg["before"]["hooks"]):
        command(shlex.split(hook), env=env, log=base / f"pack-{index}.log")
    artifacts = []
    for build in cfg["builds"]:
        fields = {"Version": version, "FullCommit": revision}
        for goos in build["goos"]:
            for goarch in build["goarch"]:
                if any(all({"goos": goos, "goarch": goarch}.get(k) == v for k, v in row.items())
                       for row in build.get("ignore", [])):
                    continue
                name = build["binary"] + (".exe" if goos == "windows" else "")
                folder = base / "dist" / f'{build["id"]}_{goos}_{goarch}'
                folder.mkdir(parents=True)
                binary = folder / name
                target_env = {**env, **dict(v.split("=", 1) for v in build.get("env", [])),
                              "GOOS": goos, "GOARCH": goarch}
                args = ["go", "build", *build.get("flags", []), "-ldflags",
                        " ".join(render(v, fields) for v in build["ldflags"]), "-o", str(binary), build["main"]]
                command(args, env=target_env, log=base / f'build-{build["id"]}-{goos}-{goarch}.log')
                artifacts.append({"type": "Binary", "name": name, "path": str(binary), "goos": goos, "goarch": goarch})
                archive_cfg = next(a for a in cfg["archives"] if a["builds"] == [build["id"]])
                archive_name = render(archive_cfg["name_template"], {**fields, "Os": goos, "Arch": goarch})
                if Path(archive_name).name != archive_name:
                    raise ValueError("unsafe prepublication archive name")
                fmt = next((v["format"] for v in archive_cfg.get("format_overrides", []) if v["goos"] == goos), "tar.gz")
                archive = base / "dist" / (archive_name + "." + fmt)
                files = {name: binary}
                for pattern in archive_cfg["files"]:
                    for path in root.glob(pattern):
                        for member in path.rglob("*") if path.is_dir() else [path]:
                            if member.is_symlink():
                                raise ValueError("candidate archive must not contain links")
                            if member.is_file():
                                files[str(member.relative_to(root))] = member
                if fmt == "zip":
                    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
                        for member, path in sorted(files.items()):
                            output.write(path, member)
                elif fmt == "tar.gz":
                    with tarfile.open(archive, "w:gz") as output:
                        for member, path in sorted(files.items()):
                            output.add(path, arcname=member, recursive=False)
                else:
                    raise ValueError("unsupported prepublication archive format")
                artifacts.append({"type": "Archive", "name": archive.name, "path": str(archive), "goos": goos, "goarch": goarch})
    context = base / "image-context"
    context.mkdir()
    selected = next(a for a in artifacts if a["type"] == "Binary" and a["name"] == "openetl-go"
                    and a["goos"] == "linux" and a["goarch"] == arch)
    shutil.copyfile(selected["path"], context / "openetl-go")
    shutil.copytree(root / "manifest", context / "manifest")
    docker = cfg["dockers"]
    if len(docker) != 1 or docker[0]["ids"] != ["default"] or docker[0]["extra_files"] != ["manifest"]:
        raise ValueError("unsupported prepublication image configuration")
    shutil.copyfile(root / docker[0]["dockerfile"], context / "Dockerfile")
    reference = "openetl-candidate:" + uuid.uuid4().hex[:16]
    command([cli(), "build", "--platform=linux/" + arch, "--label=org.opencontainers.image.revision=" + revision,
             "--label=org.opencontainers.image.version=" + version, "-t", reference, str(context)], log=base / "build.log")
    artifacts.append({"type": "Docker Image", "name": reference})
    (base / "dist/metadata.json").write_text(json.dumps({"version": version}) + "\n")
    (base / "dist/artifacts.json").write_text(json.dumps(artifacts) + "\n")
