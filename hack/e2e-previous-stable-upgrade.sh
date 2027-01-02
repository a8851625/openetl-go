#!/usr/bin/env bash
# Official previous stable bytes initialize metadata; candidate upgrades/restores;
# old bytes reopen a PRE-upgrade physical dump. No business tables are touched.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
backend="${1:?backend is required}"
case "$backend" in sqlite|mysql|postgres) ;; *) exit 2 ;; esac
command -v go >/dev/null || { echo "native Go test driver is required" >&2; exit 2; }
: "${OPENETL_BIN:?preserved candidate executable is required}"
: "${E2E_EXPECTED_BINARY_SHA256:?candidate hash is required}"
work="$(mktemp -d "${TMPDIR:-/tmp}/openetl-stable09.XXXXXX")"
trap 'rm -rf "$work"' EXIT
case "$(uname -s)" in Linux) os=linux ;; Darwin) os=darwin ;; *) exit 2 ;; esac
case "$(uname -m)" in x86_64) arch=amd64 ;; arm64|aarch64) arch=arm64 ;; *) exit 2 ;; esac
archive="openetl-go_0.2.9_${os}_${arch}.tar.gz"
gh_bin="${GH_BIN:-${AGENTFLOW_WORKSPACE_GIT_BINS:+$AGENTFLOW_WORKSPACE_GIT_BINS/gh}}"
gh_bin="${gh_bin:-gh}"
GH_HOST=github.com "$gh_bin" release download v0.2.9 --repo a8851625/openetl-go \
  --pattern "$archive" --pattern checksums.txt --dir "$work"
GH_HOST=github.com "$gh_bin" api repos/a8851625/openetl-go/commits/v0.2.9 --jq '.sha'
python3 - "$work" "$archive" "$OPENETL_BIN" "$E2E_EXPECTED_BINARY_SHA256" <<'PY'
import hashlib, pathlib, sys, tarfile
folder, name, candidate, expected = pathlib.Path(sys.argv[1]), sys.argv[2], pathlib.Path(sys.argv[3]), sys.argv[4]
assert hashlib.sha256(candidate.read_bytes()).hexdigest() == expected, 'candidate executable checksum mismatch'
checksums = {name.strip().lstrip('*'): value for value, name in
             (line.split(None, 1) for line in (folder / 'checksums.txt').read_text().splitlines() if line.strip())}
actual = hashlib.sha256((folder / name).read_bytes()).hexdigest()
assert checksums[name] == actual, 'previous stable archive checksum mismatch'
with tarfile.open(folder / name) as archive:
    members = [m for m in archive.getmembers() if pathlib.PurePosixPath(m.name).name == 'openetl-go' and m.isfile()]
    assert len(members) == 1, 'ambiguous previous stable executable'
    content = archive.extractfile(members[0]).read()
binary = folder / 'old-openetl-go'
binary.write_bytes(content)
binary.chmod(0o700)
print('v0.2.9 archive sha256:', actual)
print('v0.2.9 executable sha256:', hashlib.sha256(content).hexdigest())
print('candidate executable sha256:', expected)
PY
export BACKUP_PREVIOUS_STABLE_BINARY="$work/old-openetl-go"
export E2E_CANDIDATE_REQUIRED=1
bash "$ROOT/hack/backup-restore-e2e.sh" "$backend"
