#!/usr/bin/env bash
# BETA-NEXT-R1: released old bytes -> preserved candidate -> old backup rollback.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
backend="${1:?backend is required}"
case "$backend" in sqlite|mysql|postgres) ;; *) exit 2 ;; esac
command -v go >/dev/null || { echo "native Go test driver is required" >&2; exit 2; }
: "${OPENETL_BIN:?preserved candidate executable is required}"
: "${E2E_EXPECTED_BINARY_SHA256:?candidate hash is required}"
python3 - "$OPENETL_BIN" "$E2E_EXPECTED_BINARY_SHA256" <<'PYTHON'
import hashlib, pathlib, sys
assert hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest() == sys.argv[2], 'candidate executable checksum mismatch'
PYTHON
work="$(mktemp -d "${TMPDIR:-/tmp}/openetl-beta27.XXXXXX")"
trap 'rm -rf "$work"' EXIT
case "$(uname -s)" in Linux) os=linux ;; Darwin) os=darwin ;; *) exit 2 ;; esac
case "$(uname -m)" in x86_64) arch=amd64 ;; arm64|aarch64) arch=arm64 ;; *) exit 2 ;; esac
archive="openetl-go_0.2.12-beta.27_${os}_${arch}.tar.gz"
gh_bin="${GH_BIN:-${AGENTFLOW_WORKSPACE_GIT_BINS:+$AGENTFLOW_WORKSPACE_GIT_BINS/gh}}"
gh_bin="${gh_bin:-gh}"
echo "candidate platform: $os/$arch; executable sha256: $E2E_EXPECTED_BINARY_SHA256"
GH_HOST=github.com "$gh_bin" release download v0.2.12-beta.27 \
  --repo a8851625/openetl-go --pattern "$archive" --pattern checksums.txt \
  --pattern candidate.json --dir "$work"
python3 - "$work" "$archive" <<'PY'
import hashlib, json, pathlib, sys, tarfile
folder, name = pathlib.Path(sys.argv[1]), sys.argv[2]
checksums = dict(line.split(None, 1)[::-1] for line in (folder / 'checksums.txt').read_text().splitlines() if line.strip())
checksums = {key.strip().lstrip('*'): value for key, value in checksums.items()}
actual = hashlib.sha256((folder / name).read_bytes()).hexdigest()
assert checksums[name] == actual, 'beta.27 archive checksum mismatch'
with tarfile.open(folder / name) as archive:
    members = [m for m in archive.getmembers() if pathlib.PurePosixPath(m.name).name == 'openetl-go' and m.isfile()]
    assert len(members) == 1, 'ambiguous beta.27 executable'
    content = archive.extractfile(members[0]).read()
(folder / 'old-openetl-go').write_bytes(content)
(folder / 'old-openetl-go').chmod(0o700)
ledger = json.loads((folder / 'candidate.json').read_text())
print('beta.27 source:', ledger['source']['commit'])
print('beta.27 archive sha256:', actual)
print('beta.27 executable sha256:', hashlib.sha256(content).hexdigest())
PY
export BACKUP_OLD_BINARY="$work/old-openetl-go"
export E2E_CANDIDATE_REQUIRED=1
bash "$ROOT/hack/backup-restore-e2e.sh" "$backend"
