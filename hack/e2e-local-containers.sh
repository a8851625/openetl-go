#!/usr/bin/env bash
# Native cross-process suite. CLI availability is not Docker API readiness.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
. "$ROOT/hack/container-cli.sh"
detect_container_cli
case "${CONTAINER_CLI##*/}" in
  podman)
    if [ -z "${DOCKER_HOST:-}" ]; then
      echo 'Podman requires DOCKER_HOST pointing to its forwarded Docker-compatible API; see docs/local-maintenance-repro.md' >&2
      exit 2
    fi
    export TESTCONTAINERS_RYUK_DISABLED=true
    ;;
esac
# Query the engine, not the socket filesystem or a cached health state.
# Preserve the CLI diagnostic and original nonzero status.
"$CONTAINER_CLI" info >/dev/null
export CONTAINER_CLI
go test -tags=e2e -count=1 -p=1 -timeout=40m ./internal/etl/e2e/... -e2e.strict -v "$@"
