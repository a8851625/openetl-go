# Local maintenance reproduction

Choose `CONTAINER_CLI` explicitly when Docker and Podman coexist. The CLI
must reach its running engine; `hack/e2e-local-containers.sh` queries the engine
and requires an explicit Podman API endpoint before starting native tests; a socket pathname or cached health is not proof.
For Go testcontainers with Podman, set `DOCKER_HOST` to the machine's forwarded
Docker-compatible API socket and `TESTCONTAINERS_RYUK_DISABLED=true`; the Go
suite owns cleanup. Do not point native Go clients at a socket inside the VM.

Maintenance fixtures use isolated containers and loopback published ports for
native Go. Both MySQL and PostgreSQL must return exactly `1` from authenticated
TCP `SELECT 1` against the created database. PostgreSQL uses `psql` instead of
`pg_isready`; temporary socket-only initialization cannot satisfy either probe.
The Go suite also terminates its shared Redpanda broker so the fixed advertised
port 19092 is released between processes; failed broker initialization is cleaned
up and reports the last health probe. A timeout reports the final query exit status, stdout and stderr. Subsequent
Go tests still verify the actual client path and all original fidelity assertions.

Use a separate `GOMODCACHE`/`GOCACHE` if a previous workspace cache has missing
source files; do not edit module requirements to compensate for damaged caches.
Build a native candidate once, save its SHA256, then run each backend twice:

```sh
export CONTAINER_CLI=podman
export GH_BIN="$AGENTFLOW_WORKSPACE_GIT_BINS/gh" GH_HOST=github.com
export OPENETL_BIN=/absolute/path/to/saved/native/openetl-go
export E2E_EXPECTED_BINARY_SHA256=$(shasum -a 256 "$OPENETL_BIN" | awk '{print $1}')
bash hack/e2e-beta27-upgrade.sh sqlite
bash hack/e2e-beta27-upgrade.sh mysql
bash hack/e2e-beta27-upgrade.sh postgres
bash hack/e2e-local-containers.sh
```

The beta.27 script downloads official assets and checks their checksum. A local
build is a new candidate, never an inherited release certificate. Record failures
and unverified cases separately from exact-head Actions evidence. This change
does not certify beta.28 or change the existing CI gates.
