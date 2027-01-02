# Candidate build, certification and promotion

## v0.2.13 formal release

The final main and independent `v0.2.13` tag each run the complete Test. All
31 mandatory cases include the original 28 plus `stable09-sqlite/mysql/postgres`.
Those new cases use official v0.2.9 bytes, verify the old archive checksum,
initialize the old schema, compare old-column content across 11 metadata tables,
upgrade/reopen, restore independently and reopen a PRE-upgrade physical copy/dump
with the old binary. Empty versus nil label maps and JSON encoding follow the
Storage contract; nonempty selectors, business payload, IDs, timestamps and
plugin bytes remain checked. This maintenance evidence is separate from
business-pipeline and deployment RTO/RPO certification.

The settings contract persists key/value content; an explicit isolated restore
sets its SQL `updated_at` to the restore operation, which the drill checks against
the actual bounded restore window. Upgrade and physical rollback preserve the
original column; no checkpoint, DLQ or other historical timestamp is exempted.

`release-stable.yml` consumes the tag Test's saved bundle. The existing helper
accepts `--tag v0.2.13`, checks exact-source authority again before mutation,
publishes the two fixed version aliases and frozen release notes, and requires
prerelease=false plus all 17 asset and GHCR-byte readbacks. No image latest,
rebuild, historical relabel or weakened gate is permitted. See
[the release record](./stable-0.2.13-certification.md).

The release path is build → certify → promote. Tag builds use GoReleaser 1.26.2
with `release --skip=publish`, preserving default/extism binaries and all ten
platform archives. PR/main Test compiles explicit non-snapshot v0.2.13 bytes from
the same frozen configuration without a tag. GoReleaser does not support a publish-only
`--skip-build` release; the publishing job therefore loads the saved image and
uploads the saved archives directly.

`hack/release_candidate.py` captures source commit/input hashes, compiler/tool
versions, binary/archive SHA256 values and the actual image config ID. The image's
`/app/openetl-go` hash must equal its Linux archive executable. Reports live outside
the image, so adding a digest to a report cannot require another image build.

The ledger's image ID is the SHA256 of the configuration saved in the image
archive. Docker 29 can expose an OCI index as `inspect.Id`; that provider ID and
the saved reference are retained separately for execution. Load and registry
pull compare the actual configuration bytes and executable. The configuration
also binds all uncompressed rootfs layer digests. Receipts retain provider IDs
and immutable registry digests, including across Docker/Podman transport changes.

The saved `checksums.txt` is also hashed and checked against every preserved
archive. Tagged JSON and browser/API probe artifacts retain their own hashes;
changing either the reported result or its raw evidence blocks promotion.

Every candidate consumes the two primary path scripts, all seven tagged path
artifacts, the complete 16-script connector matrix, the three P1 browser probes
and the external-readiness binding probe. Tagged tests use `OPENETL_BIN`,
`E2E_EXPECTED_BINARY_SHA256` and `E2E_CANDIDATE_REQUIRED=1`; a missing or changed
binary is an error, not permission to compile a substitute. Shell tests consume
the explicit immutable `IMAGE` with `E2E_SKIP_BUILD=1`. Each test source checkout is
isolated at the candidate commit.

Subprocess tests extract the executable and its runtime configuration from the
same preserved archive; no configuration is borrowed from the source checkout.

For the S3 case, `hack/ensure-minio-fixture.sh` validates the MinIO/mc source
commits in a cached or pulled 2024 fixture. When public image access is unavailable,
it builds those exact public commits with Go 1.24.13 using
`hack/Dockerfile.minio-fixture`. Licenses and source-build labels remain in the
fixture; its actual image identity is recorded with the case. This dependency
build leaves the preserved application candidate unchanged.

The candidate ledger, command logs, per-case execution windows, fixture image
identities, connector manifest and tagged JSON artifacts are retained as CI
artifacts. Missing/failed/skipped/cancelled cases, expired evidence, changed
archives/logs, mismatched source or wrong executable hashes block promotion.
Both the existing source gate and exact-candidate gate must pass the PR aggregate.

IT-12 keeps all 25 mandatory cases. The existing `p1-health` probe also checks
persisted run errors, separate successful history, application restart and the
Schedules error/remediation UI after refresh. The tagged native/HTTP single/multi-table
ClickHouse paths enable diagnostic sampling1 and require retained timeline assertions.
Collection rejects missing or failed history/diagnostic checks; default sampling10,
retention and observer-failure semantics remain covered by source/storage tests.

The publication job contains no Go/frontend/container build. It loads the saved
Docker archive, tags and pushes that image, pulls the pushed reference and checks
its config ID and executable SHA256. Its receipt records immutable registry
digests. GitHub release archives are the same files checked during certification.
The beta workflow is a manual retry of an existing certified bundle; beta tag
pushes are handled once by the main release workflow.

## Runtime evidence without image rebuilding

Candidate builds stamp `internal/consts.BuildCommit` alongside Version. Embedded
connector records remain historical: they cannot certify another source or
executable. Set `ETL_CONNECTOR_EVIDENCE_FILE` to a read-only copy of the generated
`connector-evidence.json`, typically mounted outside the image. Its source and
`certified_binary_sha256` must match the running candidate; every record carries
the same binary SHA. Invalid/unreadable/mismatched external evidence is a missing
readiness gate and never falls back to a verified embedded record.

Legacy builds without a source stamp remain readable. An explicitly supplied
external certificate still must match their actual executable hash. This changes
readiness facts only; connector maturity, checkpoint, DLQ and runtime delivery
semantics are unchanged.

## Local verification

Use an isolated, clean source worktree, Go 1.24.13, Node/npm and the repository's
container selection. GoReleaser must be 1.26.2. On Podman hosts its Docker CLI calls
can use a task-owned shim that forwards to the selected CLI; all asset operations
still use `CONTAINER_CLI`.

    GORELEASER=/path/to/goreleaser CONTAINER_CLI=podman python3 hack/release_candidate.py build --dir /tmp/owned-candidate --snapshot --arch arm64
    python3 hack/release_candidate.py run --dir /tmp/owned-candidate --name hack/e2e.sh

Run every mandatory case, then:

    python3 hack/release_candidate.py emit-evidence --dir /tmp/owned-candidate
    python3 hack/release_candidate.py run --dir /tmp/owned-candidate --name readiness
    python3 hack/release_candidate.py collect --dir /tmp/owned-candidate
    python3 hack/release_candidate.py bundle --dir /tmp/owned-candidate

The promotion function can be verified against a task-owned local registry with
`--insecure` on Podman; it requires the same complete certificate as public
promotion. No public tag/release is necessary to verify this technical contract.

Actual candidate execution and promotion evidence for this P1 window is recorded
in the iteration's GA acceptance matrix. This document is the implementation
contract and does not claim that pending certification has passed.

## beta.27 → beta.28 candidate maintenance slice (BETA-NEXT-R1)

The mandatory ledger now adds `beta27-sqlite`, `beta27-mysql` and
`beta27-postgres` without removing any connector, tagged path, browser or readiness
case. Each uses the preserved candidate archive executable selected by the ledger.
`hack/e2e-beta27-upgrade.sh` downloads the official default beta.27 archive for the
native host, checks its release checksum and records its source and executable
hashes. It fails if candidate bytes are missing or changed; it never rebuilds
application bytes. Go only compiles the test driver.

The maintenance driver writes a populated store through the released old CLI,
exports it, opens and reopens it with the candidate, restores into a separate
empty store, and rolls back into another empty store using the old CLI and the
pre-upgrade backup. Comparisons retain pipeline versions/generation, checkpoint
position/time, DLQ identity/attempt, plugin enablement/configuration/version and
actual artifact bytes, connections/settings and the rest of the backup inventory.
Only the export timestamp, relocated plugin paths and migration application times
in newly created stores differ. Migration versions/descriptions still must match.
SQL failure and corrupt artifact restore must preserve the destination; repaired
input must subsequently restore successfully.

This is an offline control-plane fidelity case, not an execution certificate for
plugin processing, checkpoint continuation, DLQ replay, or wrong-key startup.
Those runtime checks and full default/extism platform certification remain required
by the release checklist. Its measured rollback duration covers maintenance
commands only, with no concurrent writes; it is not a deployment RTO/RPO claim.
PR snapshot success cannot authorize publication. Final non-snapshot certification
and independent readback must use the same archives and immutable image digest.

## beta.28 prepublication reconciliation

See [the exact-head evidence, identity differences and executable checks](./beta28-certification.md).
PR #24/#25 acceptance is merged; final non-snapshot publication certification
is outstanding. Historical snapshot bundles must not be relabeled as beta.28.
