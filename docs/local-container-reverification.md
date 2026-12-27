# Local container and SQL maintenance reverification (#12)

This engineering slice preserves the beta.27 → beta.28 offline maintenance,
isolated restore and old-backup rollback assertions and the existing candidate
identity checks. It does not certify a release or change storage/data semantics.

## Runtime and fixture readiness

Use the same running engine for the CLI and the Go testcontainers Docker API.
For Podman, the harness inherits `CONTAINER_HOST` into `DOCKER_HOST`. Explicit
values that select different endpoints fail. If neither is set on macOS, the
harness reads `podman machine inspect`'s `ConnectionInfo.PodmanSocket.Path`.
Native Linux Podman requires an explicitly reachable Docker API endpoint.
An SSH CLI connection is not a Docker API URL: supply the forwarded Unix/TCP
API endpoint. The harness contacts the real API before each new dependency;
a socket file or a previous successful probe is insufficient. It does not
create machines, choose another engine on failure, or alter host configuration.

Podman defaults `TESTCONTAINERS_RYUK_DISABLED=true` only when unset; an explicit
setting is preserved. TestMain owns all created MySQL/ClickHouse/Redpanda
containers, including partially initialized fixtures. Cleanup attempts every
container, reports failures, and fails the test process if cleanup fails. Bind
data is retained when termination fails, so a live fixture is not stripped of
its files. Each maintenance invocation owns a fresh container and databases;
ambient DSNs are cleared. Only that invocation's resources are removed.

MySQL and PostgreSQL maintenance readiness requires an authenticated TCP query
returning exactly `openetl_backup<TAB>1` from the intended database. This excludes
the image's temporary socket-only initialization service, empty successful execs
and `pg_isready`'s connection-only result. `BACKUP_READY_TIMEOUT` defaults to 180
seconds and each probe is bounded by the remaining time (at most 10 seconds).
Timeouts retain the last exit code, stdout and stderr; cleanup failures remain
visible and do not replace the original failing exit code. MySQL harness SQL
probes also receive a bounded/cancellable context and select the bootstrap DB.

## Repeatable commands

Run from the repository with native Go/Python and a preserved executable for the
host platform. Record its build source, version, platform and SHA256; a local
test build is not an authoritative certified candidate. Do not rebuild between
the two attempts. The beta.27 wrapper downloads the official platform archive,
checks `checksums.txt`, and records the release source and binary/archive hashes;
it never builds a substitute old executable. In LoopForge the wrapper uses the
platform gh shim (`AGENTFLOW_WORKSPACE_GIT_BINS/gh`), or an explicit `GH_BIN`.

```sh
export CONTAINER_CLI=podman
export CONTAINER_HOST=unix:///path/to/running/podman-api.sock
export OPENETL_BIN=/path/to/preserved/openetl-go
export E2E_EXPECTED_BINARY_SHA256=<actual-executable-sha256>
export E2E_CANDIDATE_REQUIRED=1
export E2E_EVIDENCE_ROOT=/path/to/new/run-evidence
for attempt in 1 2; do
  bash hack/e2e-beta27-upgrade.sh sqlite
  bash hack/e2e-beta27-upgrade.sh mysql
  bash hack/e2e-beta27-upgrade.sh postgres
  go test -tags=e2e -count=1 -p=1 -timeout=40m ./internal/etl/e2e/... -e2e.strict -v
done
go test -tags=e2e -race -count=1 ./internal/etl/e2e/harness
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s hack -p test_container_readiness.py -v
```

Capture each command's actual exit code/log separately, continuing to collect
other results after a failure. Strict e2e treats missing dependencies/skips as
failures. Backend coverage requires the complete drill, including the old
binary reading its pre-upgrade backup; readiness regressions alone are not SQL
or cross-process certification. CI retains all original jobs and adds the new
failure regressions to the existing unit job. PR Test must certify the exact
head, with every job and all three aggregate checks completed+success.

## Current local limitation

On the 2026-12-27 run, the maintenance command actually returned exit 125:
the injected `/private/tmp/loopforge-openetl/podman.sock` did not exist. Targeted
inspection found no configured connection and `podman-machine-default: VM does
not exist` in the isolated configuration. `CONTAINER_HOST` was set but
`DOCKER_HOST` was empty. Address inheritance is repaired in the harness; it
cannot supply a missing VM/socket. The runner owner must expose a reachable
Podman Docker API endpoint to this isolated run before container acceptance can
be repeated. Do not substitute historical CI successes for local results.
Per-attempt final results and current-head CI status belong in the run-scoped
`test-report.md` and `delivery.md`; the historical limitation remains in
[beta.28 certification](beta28-certification.md).
