#!/usr/bin/env bash
# Shared PR-1.3 / IT-3 restore drill. Called by e2e-backup-restore-{backend}.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
backend="${1:?backend is required}"
case "$backend" in sqlite|mysql|postgres) ;; *) echo "unknown backend: $backend" >&2; exit 2 ;; esac
. "$ROOT/hack/container-cli.sh"

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/openetl-backup-${backend}.XXXXXX")"
created_container=""
created_network=""
network_args=()
cleanup() {
  status=$?
  cleanup_failed=0
  if [ -n "$created_container" ]; then
    "$CONTAINER_CLI" rm -f "$created_container" >/dev/null || cleanup_failed=1
  fi
  if [ -n "$created_network" ]; then
    "$CONTAINER_CLI" network rm "$created_network" >/dev/null || cleanup_failed=1
  fi
  rm -rf "$work_dir" || cleanup_failed=1
  if [ "$cleanup_failed" = 1 ]; then
    echo "backup drill cleanup failed (original exit $status)" >&2
    if [ "$status" = 0 ]; then status=1; fi
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

use_host_go=false
backup_host="host.docker.internal"
if command -v go >/dev/null 2>&1; then
  use_host_go=true
  backup_host="127.0.0.1"
else
  detect_container_cli
fi
run_go() {
  if "$use_host_go"; then
    go "$@"
  else
    "$CONTAINER_CLI" run --rm ${network_args[@]+"${network_args[@]}"} \
      -v "$ROOT:/workspace" -v "$work_dir:$work_dir" \
      -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build \
      -w /workspace -e CGO_ENABLED -e MYSQL_DSN -e POSTGRES_DSN \
      -e BACKUP_TEST_MYSQL_DSN -e BACKUP_TEST_POSTGRES_DSN -e BACKUP_TEST_REQUIRED \
      -e BACKUP_CLI_BINARY -e BACKUP_CLI_BACKEND -e BACKUP_CLI_DSN \
      -e BACKUP_OLD_BINARY -e BACKUP_CLI_RESTORE_DSN -e BACKUP_CLI_ROLLBACK_DSN \
      -e BACKUP_PREVIOUS_STABLE_BINARY -e BACKUP_CONTAINER -e CONTAINER_CLI \
      "${GO_TEST_IMAGE:-etl-go-dev:latest}" go "$@"
  fi
}

# Never borrow an ambient test/production DSN. The optional backend tests below
# can only reach the service created by this invocation.
unset MYSQL_DSN POSTGRES_DSN BACKUP_TEST_MYSQL_DSN BACKUP_TEST_POSTGRES_DSN BACKUP_CLI_DSN BACKUP_CLI_RESTORE_DSN BACKUP_CLI_ROLLBACK_DSN
if [ "$backend" != "sqlite" ]; then
  detect_container_cli
  name="openetl-backup-${backend}-$(date +%s)-$$"
  if ! "$use_host_go"; then
    created_network="$("$CONTAINER_CLI" network create "$name-net")"
    network_args=(--network "$created_network")
    backup_host="$name"
  fi
  if [ "$backend" = "mysql" ]; then
    created_container="$("$CONTAINER_CLI" run -d --name "$name" ${network_args[@]+"${network_args[@]}"} \
      -e MYSQL_ROOT_PASSWORD=backup-drill-only -e MYSQL_DATABASE=openetl_backup \
      -p 127.0.0.1::3306 docker.io/library/mysql:8.0)"
    port="$("$CONTAINER_CLI" port "$created_container" 3306 | head -n 1 | sed 's/.*://')"
    if ! "$use_host_go"; then port=3306; fi
    ready_command=("$CONTAINER_CLI" exec "$created_container" mysql --protocol=TCP -h127.0.0.1 -uroot -pbackup-drill-only -N -B -D openetl_backup -e 'SELECT DATABASE(), 1')
    export MYSQL_DSN="root:backup-drill-only@tcp(${backup_host}:${port})/openetl_backup?parseTime=true&multiStatements=true"
    export BACKUP_TEST_MYSQL_DSN="$MYSQL_DSN" BACKUP_CLI_DSN="$MYSQL_DSN"
  else
    created_container="$("$CONTAINER_CLI" run -d --name "$name" ${network_args[@]+"${network_args[@]}"} \
      -e POSTGRES_PASSWORD=backup-drill-only -e POSTGRES_DB=openetl_backup \
      -p 127.0.0.1::5432 docker.io/library/postgres:16-alpine)"
    port="$("$CONTAINER_CLI" port "$created_container" 5432 | head -n 1 | sed 's/.*://')"
    if ! "$use_host_go"; then port=5432; fi
    ready_command=("$CONTAINER_CLI" exec -e PGPASSWORD=backup-drill-only "$created_container" psql -h127.0.0.1 -U postgres -d openetl_backup -X -A -t -F $'\t' -v ON_ERROR_STOP=1 -c 'SELECT current_database(), 1')
    export POSTGRES_DSN="postgres://postgres:backup-drill-only@${backup_host}:${port}/openetl_backup?sslmode=disable"
    export BACKUP_TEST_POSTGRES_DSN="$POSTGRES_DSN" BACKUP_CLI_DSN="$POSTGRES_DSN"
  fi
  # TCP excludes the image entrypoint's temporary socket-only server. An
  # authenticated query must acknowledge the intended database, not an empty
  # successful exec or pg_isready's connection-only result.
  python3 "$ROOT/hack/container-readiness.py" --timeout "${BACKUP_READY_TIMEOUT:-180}" \
    --expected $'openetl_backup\t1' -- "${ready_command[@]}"
fi

export BACKUP_TEST_REQUIRED="$backend"
echo "==> $backend: exact row fidelity, v1/v2, SQL failure rollback, artifact relocation, next IDs"
run_go test -race -count=1 -timeout=180s -v -run "^TestBackupRestoreConformance$/${backend}$" ./internal/etl/storage/backup

echo "==> $backend: fresh executable offline backup/restore and failed restore recovery"
export BACKUP_CLI_BINARY="$work_dir/openetl-go" BACKUP_CLI_BACKEND="$backend"
if [ "$backend" = "postgres" ]; then export BACKUP_CLI_BACKEND=postgresql; fi
if [ -n "${OPENETL_BIN:-}" ]; then
  test -f "$OPENETL_BIN"
  actual="$(shasum -a 256 "$OPENETL_BIN" | awk '{print $1}')"
  test "$actual" = "${E2E_EXPECTED_BINARY_SHA256:?candidate hash is required}"
  export BACKUP_CLI_BINARY="$OPENETL_BIN"
else
  if [ "${E2E_CANDIDATE_REQUIRED:-0}" = 1 ]; then echo "candidate executable is required" >&2; exit 2; fi
  CGO_ENABLED=0 run_go build -o "$BACKUP_CLI_BINARY" .
fi
if [ -n "${BACKUP_OLD_BINARY:-}${BACKUP_PREVIOUS_STABLE_BINARY:-}" ]; then
  if [ "$backend" = mysql ]; then
    "$CONTAINER_CLI" exec "$created_container" mysql --protocol=TCP -h127.0.0.1 -uroot -pbackup-drill-only -e 'CREATE DATABASE openetl_restore; CREATE DATABASE openetl_rollback;'
    export BACKUP_CLI_RESTORE_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_restore}"
    export BACKUP_CLI_ROLLBACK_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_rollback}"
  elif [ "$backend" = postgres ]; then
    "$CONTAINER_CLI" exec -e PGPASSWORD=backup-drill-only "$created_container" createdb -h127.0.0.1 -U postgres openetl_restore
    "$CONTAINER_CLI" exec -e PGPASSWORD=backup-drill-only "$created_container" createdb -h127.0.0.1 -U postgres openetl_rollback
    export BACKUP_CLI_RESTORE_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_restore}"
    export BACKUP_CLI_ROLLBACK_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_rollback}"
  fi
  if [ -n "${BACKUP_PREVIOUS_STABLE_BINARY:-}" ]; then
    # The conformance suite already migrated openetl_backup. Initialize the
    # previous stable in its own EMPTY database, never that current schema.
    if [ "$backend" = mysql ]; then
      "$CONTAINER_CLI" exec "$created_container" mysql --protocol=TCP -h127.0.0.1 -uroot -pbackup-drill-only -e 'CREATE DATABASE openetl_previous_stable;'
      export BACKUP_CLI_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_previous_stable}"
    elif [ "$backend" = postgres ]; then
      "$CONTAINER_CLI" exec -e PGPASSWORD=backup-drill-only "$created_container" createdb -h127.0.0.1 -U postgres openetl_previous_stable
      export BACKUP_CLI_DSN="${BACKUP_CLI_DSN/openetl_backup/openetl_previous_stable}"
    fi
    export BACKUP_CONTAINER="$created_container" CONTAINER_CLI
    run_go test -race -count=1 -timeout=300s -v -run '^TestPreviousStableUpgradeCLI$' ./internal/cmd
  else
    run_go test -count=1 -timeout=300s -v -run '^TestBeta27UpgradeMaintenanceCLI$' ./internal/cmd
  fi
fi
run_go test -count=1 -timeout=180s -v -run '^TestBackupMaintenanceCLI$' ./internal/cmd

echo "==> $backend: existing backup/restore and retention regression"
run_go test -count=1 -timeout=120s -v -run "^TestBackupRestoreUpgradePath$/${backend}$" ./internal/etl/storage
run_go test -count=1 -timeout=120s -run 'BackupSQLStore|ApplyRetention' ./internal/etl/storage
if [ "$backend" != "sqlite" ]; then
  run_go run "./hack/cmd/${backend}-backup-smoke" "$work_dir/logical"
fi
echo "PR-1.3 $backend backup/restore e2e PASS"
