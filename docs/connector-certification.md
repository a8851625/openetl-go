# Connector And Plugin Certification Test Kit

This kit turns connector and plugin maturity claims into executable checks. It covers every built-in source or sink currently marked `production`; adding an unknown production connector without a certification target fails the suite. Plugin ABI checks cover the extension boundary; each third-party plugin still needs its own evidence before it can be called production-certified.

Cross-connector crash, replay, DLQ, state, and sink-commit evidence is tracked in [reliability-certification.md](./reliability-certification.md).

## Current reconciliation — 2026-12-28

GitHub main is `9567a9de843bc61be38ed2b4e7469d7d65d866df` (merged PR #34).
Its [Test 52140993302](https://github.com/a8851625/openetl-go/actions/runs/52140993302)
completed with 41 successful and three failed jobs: Connector Evidence Manifest,
Gate Passed and Delivery Passed. Strict binding correctly rejected changes to
`.github/workflows/_gate.yml` after certified source `221efa49f3cecd0fcc8fb963efecb3f8c28fbbf5`.
No old certificate is inherited by the current main or a different PR source.

This bounded repair keeps the checked-in certificate and seven path reports as
historical evidence. On each Test PR/main run, Candidate builds fresh non-snapshot
`0.2.12-beta.28` engineering bytes from the exact source, executes every mandatory
case, and retains the 16 connector records and seven tagged paths in that run's
`candidate-certified-<run>-<attempt>` artifact. Gate still executes its original
tagged suite, then verifies the complete candidate, exact source, frozen inputs,
image configuration, executable, record policy and scripts/cases before staging
the candidate's unchanged evidence bytes in its disposable checkout. The existing
strict checker runs on both PR and main. All binding exemptions, existing jobs,
permissions and tag-release callers remain in force. Runtime evidence is mounted
externally on the preserved candidate; it is not embedded by rebuilding that image.

The new no-tag prepublication builder compiles fresh versioned binaries using the
existing GoReleaser build flags, packs the UI and creates all ten default/extism
archives and a local image. It does not run a snapshot and relabel its bytes.
This mode performs no tag, Release, registry push or deployment, and does not
replace the existing tagged-release validation/promotion path. Full certification
of this repair remains pending its exact-head Test and the subsequent merge-main
Test; local checks alone do not certify connectors or publication.

PR #32/#33/#34 are merged. PR #29 was closed as superseded by #34/current main,
without merging it. Platform work items #12/#13/#14/#16/#17 are delivered per the
current task input (these are LoopForge items; GitHub issues are disabled).
Beta.28 remains unpublished, UI-E `blocked_external`, remote/distributed drain
uncertified and MaxCompute `deferred`. See [beta.28 reconciliation](./beta28-certification.md).

## Scope

The current kit checks:

- connector descriptor exists and is registered
- maturity is `production`
- typed config schema is present
- descriptor fields, required markers, secret flags, defaults, and connection/behavior scopes come from the same config schema
- legacy `/api/v2/plugins.metadata.required` values are derived from schema instead of authored separately
- expected secret fields are marked secret
- readiness gates have the expected status
- partial gates include evidence and remediation
- descriptor evidence references exact e2e scripts
- component docs contain an `Evidence` section with the same script references
- referenced `hack/e2e-*.sh` scripts exist
- Plugin ABI v1 constants, manifest requirements, compatibility matrix, and TypeScript SDK helpers are documented

## Evidence Freshness Manifest

Production source/sink evidence is recorded in
`internal/etl/server/evidence/connector-evidence.json`. Each record carries the
certified commit and image, dependency versions, execution window, expiry,
scripts, and named cases. The descriptor API exposes the same metadata in the
`evidence_metadata` object on the `e2e_evidence` readiness gate.

The checked-in records are `verified: true` only because every listed script
and required case was executed against the recorded commit and image. An
unverified record is reported as `partial` / `production_with_review` without
changing connector maturity. Missing or malformed records are `missing`, and
an expired verified record is `partial`.

### Current candidate evidence — 2026-11-30 (IT-11)

[Run 46297027791](https://github.com/a8851625/openetl-go/actions/runs/46297027791)
certified source `a5282193c0da8ce2e564920ba883f6b379199d0a` on native Linux amd64:
all 25 mandatory cases, seven tagged paths / 28 checks and readiness passed.
The existing 24 cases remain; the added complete-app multi-table probe passed
130 checks, and first-sync passed 108 + core17. Both probes and the running
executable bind to the same saved image configuration and report successful cleanup.

The saved configuration is
`sha256:dd6216dde5741e5134c4d3ce11fa47dc5aabd420a66e1e9d0a79edadabad2a39`;
the executable read directly from its saved layers hashes to
`7a03c0077b1e81b6138060278c17a65f8efa0f018d14d08e434719968a712b58`.
The actual execution provider ID is separately recorded as
`sha256:f28f07467c2ce906a716571223a978dd2de6acdcac404856fcf0d169663730a1`.
All ten platform archives, checksums, raw case/probe/log hashes and image executable
bytes were verified from artifact `candidate-certified-46297027791-1`.
The root manifest and seven path files were copied from that artifact without
changing their certification window or identity. Connector maturity is unchanged.

This first CI run finished 35 successful / 3 failed jobs: the old root manifest
was stale, causing the source and Delivery aggregates to fail. Its actual
source/race, three storage matrices, frontend, resource and candidate checks
passed. Final current-branch Delivery remains required after this evidence refresh;
IT-11/T11.4 remained active until that gate passed.

Final [run 46300079932](https://github.com/a8851625/openetl-go/actions/runs/46300079932)
on `3d944c8993c069a5b50e110e7639f43bdbd21e62` completed 38/38 jobs successfully,
including source/race, all three storage matrices, frontend, resource, preserved
candidate and Delivery. Its original candidate again certified all 25 cases,
multi130 / first108 + core17, seven paths / 28 checks and readiness.
The final saved configuration is
`sha256:0122baa4e983bd5b4363b0da7c3720dc614865b0746c6c5c697ec52b51f3eb5a`,
with actual executable
`a572eec5d31ad2dbe6cd9772ac45168e6e03fae2969d0e8793228735d6ab0c28`;
the final archives, all raw hashes and executable bytes were verified separately.
See the [IT-11 final record](./iterations/IT-11-multi-table-usability/evidence/t11.4.md).
The checked-in root remains the byte-for-byte first-run certificate; the final
source is its evidence-only descendant accepted by the unchanged strict gate.
This final status and iteration evidence are local post-CI bookkeeping.

### 2026-11-26 candidate evidence

[GA-C1 evidence](./iterations/P1-technical-closure-20261126/ga-evidence.md) records
candidate `898af75d1f90a954154d74eb53c3737f38e51b8f` from
[run 45711062461](https://github.com/a8851625/openetl-go/actions/runs/45711062461):
all 16 connector scripts, two primary scripts, seven tagged path artifacts,
three P1 browser probes and the external-readiness probe passed (23 case reports).
The ten preserved default/extism archives retain their original checksums.

The actual image configuration SHA is
`sha256:5ce9794ad47c434b5b2dd61a045125929bfe2f8477f196d5ceb11bcdcc333f4e`;
its executable SHA is
`992c42142c64eb83ff3b65e8f220185dd7a3e3e4b8cf8668b2ce4971be3bb6ab`.
These are measured from preserved bytes. Provider image IDs and registry manifest
digests are separate identities; see [candidate release](./candidate-release.md).
An externally mounted certificate must also match the running source and binary.

The S3 fixture was built on the cold runner from pinned MinIO/mc public commits
when both public image repositories denied access. Its source-build labels and
actual image ID remain in the report. Runtime connector maturity is unchanged.
All 36 jobs, including the source and exact-candidate aggregates, passed on the
frozen implementation. The preserved assets also passed a local-registry
push/immutable-pull comparison. Research and distributed profiles remain outside
this certification; final bookkeeping HEAD checks are linked in PR #13.

### Historical first attempt — 2026-11-09 (13 of 16 scripts passed)


The previous record in this section claimed a 2026-11-03 re-run of all 16 scripts on
commit `fe8692d`. That claim did not hold up and has been retracted — see
[EV-1 in the roadmap](./ROADMAP.zh.md) for the four independent contradictions
(the scripts did not exist at `fe8692d`; no commit exists inside the claimed window;
the claimed image was built 84 minutes after the window closed; two named scripts
were modified four days later).

The first attempt was re-executed on **2026-11-09**, working tree at `e28a740`, locally built image
`f4a97b460169a27cb1a87c0cf8bcfde4750d9c5c71b7adc8397e77c7448989da`
(built 2026-11-03T16:32:24Z), `CONTAINER_CLI=podman` 5.8.2:

| Script | Result |
| --- | --- |
| `hack/e2e.sh` | passed — file→file, MySQL batch→file, MySQL batch→MySQL |
| `hack/e2e-http-source.sh` | passed — HTTP pagination/auth headers |
| `hack/e2e-mysql-postgres.sh` | passed — MySQL batch JOIN→PostgreSQL upsert, preflight reject, checkpoint replay |
| `hack/e2e-cdc-mysql.sh` | passed — MySQL CDC→MySQL |
| `hack/e2e-cdc-postgres.sh` | passed — MySQL CDC→PostgreSQL insert/update/delete |
| `hack/e2e-snapshot-cdc.sh` | passed — integrated snapshot+CDC→MySQL |
| `hack/e2e-clickhouse.sh` | passed — MySQL CDC→ClickHouse |
| `hack/e2e-snapshot-cdc-clickhouse.sh` | passed — snapshot+CDC→ClickHouse incl. outage DLQ/replay |
| `hack/e2e-kafka.sh` | passed — file→Kafka, Kafka→file |
| `hack/e2e-kafka-raw-ods.sh` | passed — raw protocol → Lua flat_map → MySQL lookup → Kafka ODS |
| `hack/e2e-kafka-multitable-clickhouse.sh` | passed — Kafka multi-table→ClickHouse |
| `hack/e2e-debezium-mysql.sh` | passed — Debezium Kafka→MySQL ODS |
| `hack/e2e-postgres-cdc.sh` | passed — PostgreSQL 16 pgoutput: insert/update/delete, metadata PK upsert, idle keepalive, checkpoint restart, TRUNCATE fail-closed |
| `hack/e2e-s3-minio.sh` | **blocked** — needs `quay.io/minio/mc`; `quay.io` DNS failed and `docker.io/minio/mc` timed out |
| `hack/e2e-doris.sh` | **blocked** — needs `docker.io/apache/doris:fe-2.1.11`; registry TLS handshake timeout |
| `hack/e2e-doris-source-order.sh` | **blocked** — same Doris FE/BE dependency |

At that first attempt, `s3` and `doris` were `verified: false` / `partial`.
The same-day follow-through later passed all 16 scripts, as recorded in ROADMAP
EV-1. This historical output is retained; current candidate status is above:

```sh
$ ./hack/check-connector-evidence.sh -strict
sink/s3: partial (record is present but is not marked verified by the certification run)
sink/doris: partial (record is present but is not marked verified by the certification run)
check-connector-evidence: evidence check found 2 issue(s)
```

### Provenance is now machine-checked

`hack/check-connector-evidence.sh` previously only asked whether the certified commit
was an ancestor of HEAD. That is why the retracted claim above could sit in a
green gate: ancestry was true, provenance was not. `checkRecordProvenance` now also
requires that

1. the record commit resolves and is an ancestor of the certified commit;
2. every script the record names **existed at that commit**
   (`git cat-file -e <commit>:<script>`);
3. no named script was last modified **after** the record's `finished_at`.

Conditions 1 and 3 are what catch the retracted claim automatically:

```sh
$ ./hack/check-connector-evidence.sh        # before the 2026-11-09 rewrite
provenance sink/doris: script hack/e2e-doris-source-order.sh was last changed at
  2026-11-07T11:43:16Z, after the claimed certification window ended at 2026-11-03T15:08:00Z
provenance source/postgres_cdc: script hack/e2e-postgres-cdc.sh was last changed at ...
```

Editing only `certified_commit` no longer refreshes a record. Re-running the scripts
and rewriting the window is the only path that satisfies the gate.

Note on cadence: nothing schedules re-certification, so records go `partial` again
30 days after `finished_at`. Re-running the scripts and rebinding the manifest with
the real window and image digest is the whole refresh procedure.

### Rebind 2026-09-02 (IT-1/T1.12)

Manifest rebound from `d75600be` to `d30fee9` with image `sha256:d180c62c...`
(following the 2026-08-23 rebind procedure in commit c2ac396). The runtime
surface changed since `d75600be` is `internal/etl/sink/postgres.go` (GAP-3
auto-create PK fix, commit 1966a03) and `internal/etl/sink/elasticsearch.go`
(GAP-4 validation semantics; no manifest record). Affected records were
re-certified by rerunning both of their scripts on the fresh image, both green:

- `hack/e2e-mysql-postgres.sh` — `MySQL batch JOIN -> PostgreSQL E2E passed`
  (mysql-batch-join-to-postgres: completed, 9 written).
- `hack/e2e-cdc-postgres.sh` — `MySQL CDC -> PostgreSQL E2E passed`
  (mysql-cdc-to-postgres: checkpoint restart event recovered).

`hack/e2e-doris.sh` was NOT rerun: the `apache/doris:be-2.1.11` image could not
be pulled (three attempts, repeated blob EOF / TLS timeouts from
registry-1.docker.io; FE image pulled fine). The Doris record keeps its
2026-08-09 certification; its runtime file is unchanged since `d75600be`. The
strict checker passes with `-strict -commit d30fee9 -image <digest>`.

Run the structural checker from the repository root:

```sh
./hack/check-connector-evidence.sh
```

For a release gate, require every record to be verified and bind the manifest
to the exact build/image. The command exits non-zero for unverified or expired
records in strict mode:

```sh
./hack/check-connector-evidence.sh \
  -strict \
  -commit "$(git rev-parse HEAD)" \
  -image "$OPENETL_IMAGE_DIGEST"
```

Use `-now <RFC3339>` in tests or incident review to reproduce an expiry
decision deterministically. The manifest checker validates script paths and
does not treat the mere existence of an e2e script as a successful run.

Pull requests run the structural check so malformed or incomplete records are
reported without pretending that external connector services are available.
Pushes to `main` and both release workflows run the strict check against the
current source revision. A certified revision may have descendants only when
they change the evidence manifest or these certification documents; runtime,
connector, script, and workflow changes require a fresh certification run.
Image binding is checked when the release environment supplies a certified
image digest.

## Per-Path Evidence Artifacts (IT-1/T1.5)

The migrated primary-path e2e tests (`internal/etl/e2e/path_*.go`, tag `e2e`)
write a structured, committed artifact per path:

```sh
docs/evidence/<path_id>.json   # e.g. mysql_cdc__mysql_upsert.json
```

Each artifact carries `path_id`, the exact source `commit` the run happened
on, `run_started_at`, `runner`, dependency versions, one `checks[]` entry per
case assertion, and a derived total `result` (`passed` only when every check
passed; any skip or failure leaves the path uncertified). Skipped path tests
never produce a `passed` artifact.

`check-connector-evidence.sh` validates every committed artifact against the
current revision:

- the evidence `commit` must resolve and be an ancestor (or equal) of the
  current HEAD — regenerating evidence necessarily creates a descendant;
- the evidence must not be older than the newest commit touching the path's
  related source surface (`internal/etl/source`, `internal/etl/sink`,
  `internal/etl/core`, `internal/etl/transform`, `internal/etl/checkpoint`,
  `internal/etl/pipeline`, `internal/etl/server`, `internal/etl/e2e`,
  `internal/logic`, `manifest/config`, plus path-specific extras) — editing a
  connector and committing evidence without re-running the path test fails;
- the check list must be non-empty and fully passed, and the total `result`
  must agree — hand-editing a failed/skipped run into a pass fails.

The web/API path contracts serve `last_certified` derived from these
artifacts (`PathContract.LastCertified`), so CI runs automatically update it
to the run timestamp + source commit. No `last_certified` is ever filled
from hand-maintained metadata.

Latest checked-in certification (2026-09-22 UTC, v0.2.12-beta.20 release
certification; all 14 scripts re-run sequentially against the fresh image
`sha256:93e51d8a` on the release-candidate commit `a020ddf`):

- source commit: `a020ddff1667797f38449e81ee9f68610a2b573a` (v0.2.12-beta.20 release candidate; release cut `965b062` plus evidence bookkeeping only — no runtime change after `965b062`)
- image: `sha256:93e51d8a9c74e34c47fccbbd974a73d03245e348472c8b67660f30388ea464f3`
- environment: Linux/arm64 image, Podman `5.8.2`, Go `1.24.13`
- dependency set: MySQL `8.0.46`, PostgreSQL `16.14`, ClickHouse `24.3.18.7`, Redpanda `24.1.1`, Doris `2.1.11`, MinIO `RELEASE.2024-07-16T23-46-41Z`
- result: 14 unique scripts passed (window 2026-09-22 14:58-15:17 UTC); all 15 production source/sink records verified through their per-record `expires_at` (2026-10-22)

| Script | UTC window | Result |
| --- | --- | --- |
| `hack/e2e.sh` | 14:46:14-14:46:20 | passed |
| `hack/e2e-http-source.sh` | 14:40:14-14:40:20 | passed |
| `hack/e2e-mysql-postgres.sh` | 14:40:20-14:40:25 | passed |
| `hack/e2e-cdc-mysql.sh` | 14:40:25-14:40:26 | passed |
| `hack/e2e-cdc-postgres.sh` | 14:46:20-14:46:28 | passed |
| `hack/e2e-snapshot-cdc.sh` | 14:46:28-14:46:30 | passed |
| `hack/e2e-clickhouse.sh` | 14:46:30-14:46:33 | passed |
| `hack/e2e-snapshot-cdc-clickhouse.sh` | 14:49:53-14:50:13 | passed |
| `hack/e2e-kafka.sh` | 14:40:26-14:40:59 | passed |
| `hack/e2e-kafka-raw-ods.sh` | 14:40:59-14:41:30 | passed |
| `hack/e2e-debezium-mysql.sh` | 14:41:30-14:41:53 | passed |
| `hack/e2e-s3-minio.sh` | 14:41:53-14:43:18 | passed |
| `hack/e2e-doris.sh` | 14:50:13-14:51:55 | passed |
| `hack/e2e-kafka-multitable-clickhouse.sh` | 14:43:18-14:43:53 | passed |

Historical (superseded) — 2026-08-23 UTC record:, post-beta.17 evidence rebind;
image builds recovered via goproxy.cn + host module cache — fresh image
`sha256:9b887beb` ran container e2e on 2026-08-23:
e2e-kafka-multitable-clickhouse, e2e-snapshot-cdc-clickhouse and the new
e2e-bug1-varchar-pk all PASS; historical record e2e execution window remains
the 2026-08-11 run):

- source commit: `d30fee900f871627a43cbf44c8ae8faf9df96c1b` (rebound 2026-09-02, see Rebind 2026-09-02 above)
- image: `sha256:9b887beb2ed3d4f26aea3833478981f540151f3ab82943eef7e119928cfee2b5`
- environment: Linux/arm64 image, Podman `5.8.2`, Go `1.24.13`
- dependency set: MySQL `8.0.46`, PostgreSQL `16.14`, ClickHouse `24.3.18.7`, Redpanda `24.1.1`, Doris `2.1.11`, MinIO `RELEASE.2024-07-16T23-46-41Z`
- result: 13 unique scripts passed; all 14 production source/sink records are verified through their per-record `expires_at`

| Script | UTC window | Result |
| --- | --- | --- |
| `hack/e2e.sh` | 00:13:01-00:13:05 | passed |
| `hack/e2e-http-source.sh` | 00:13:05-00:13:18 | passed |
| `hack/e2e-mysql-postgres.sh` | 00:13:18-00:13:26 | passed |
| `hack/e2e-cdc-mysql.sh` | 00:13:26-00:13:30 | passed |
| `hack/e2e-cdc-postgres.sh` | 00:13:31-00:13:42 | passed |
| `hack/e2e-snapshot-cdc.sh` | 00:13:43-00:13:48 | passed |
| `hack/e2e-clickhouse.sh` | 00:13:49-00:13:53 | passed |
| `hack/e2e-snapshot-cdc-clickhouse.sh` | 00:13:54-00:14:17 | passed |
| `hack/e2e-kafka.sh` | 00:14:25-00:15:05 | passed |
| `hack/e2e-kafka-raw-ods.sh` | 00:15:05-00:15:18 | passed |
| `hack/e2e-debezium-mysql.sh` | 00:15:19-00:15:48 | passed |
| `hack/e2e-s3-minio.sh` | 00:15:49-00:16:32 | passed |
| `hack/e2e-doris.sh` | 00:18:40-00:20:36 | passed |

The certified production connector set is:

| Area | Connectors | Evidence |
| --- | --- | --- |
| MySQL | `mysql_batch`, `mysql_cdc`, `mysql_snapshot_cdc`, `mysql` sink | `hack/e2e.sh`, MySQL CDC/batch e2e, Debezium MySQL e2e |
| ClickHouse | `clickhouse` sink | ClickHouse CDC/autocreate/snapshot+CDC e2e |
| ClickHouse multi-table | `clickhouse` sink `table_template` + `pk_columns_from_metadata` | Kafka envelope multi-table fan-out e2e (`hack/e2e-kafka-multitable-clickhouse.sh`): heterogeneous ORDER BY, update absorption, delete mutation, schema drift, checkpoint reset replay |
| Kafka | `kafka` source/sink | Kafka source/sink, raw ODS, Debezium, wide-table e2e |
| S3/File | `file` source, `file_sink`, `s3` sink | file smoke e2e and S3 MinIO replay/outage e2e |
| HTTP | `http` source | pagination/auth-header e2e plus typed schema/sample preflight |
| PostgreSQL | `postgres` / `postgresql` sink aliases | MySQL batch and CDC to PostgreSQL e2e |
| Doris | `doris` sink | Stream Load/upsert, outage, DLQ, replay, and schema-drift e2e |

Plugin ABI v1 evidence:

| Area | Contract | Evidence |
| --- | --- | --- |
| WASM ABI | `openetl.plugin.abi/v1`, `openetl-runtime/v1`, required entrypoints per kind | `docs/plugin-abi-v1.md`, `internal/etl/plugin/pluginsystem/abi_test.go` |
| Install API | explicit manifest is validated before WASM load; legacy uploads are marked `manifest_validated=false` | `internal/etl/server/plugin_contract_test.go` |
| SDK | TypeScript SDK exports ABI constants, manifest types, and `definePluginManifest` | `web/plugin-sdk/src/index.ts`, `web/plugin-sdk/examples/vip-order-enricher.ts` |
| Source plugin sample | Feishu sheet source plugin with offline compile + install docs | `web/plugin-sdk/examples/feishu-sheet-source/`, `TestFeishuSheetSourcePluginSampleCertification` |
| Real transform runtime | real TypeScript→WASM, 0/1/N output, secret config, DLQ/replay, upgrade, restart reload | `hack/e2e-wasm-plugin.sh`, `hack/wasm-compiler.Dockerfile`, `web/plugin-sdk/examples/replay-matrix-transform/`, `TestWASMPluginCertificationFixture` |

## Running

Run the descriptor/doc certification checks:

```sh
go test ./internal/etl/server -run 'Test(ConnectorDescriptorConfigContractMatchesSchemaExactly|PluginMetadataRequiredFieldsAreDerivedFromSchema|ConnectorCertificationKitProductionSet)' -count=1
go test ./internal/etl/server -run TestPluginABIV1CertificationDocs -count=1
go test ./internal/etl/server -run TestFeishuSheetSourcePluginSampleCertification -count=1
go test ./internal/etl/server -run TestWASMPluginCertificationFixture -count=1
```


Run the main behavioral evidence used by this kit:

```sh
bash hack/e2e-s3-minio.sh
bash hack/e2e-kafka.sh
bash hack/e2e-clickhouse.sh
bash hack/e2e-cdc-mysql.sh
bash hack/e2e-wasm-plugin.sh
```

Use `E2E_SKIP_BUILD=1` only after rebuilding `openetl-go-etl:dev` from the current tree.

## Rules For New Production Connectors

A connector should not be marked `production` until it has descriptor metadata, typed schema, readiness gates, component docs, and at least one repeatable e2e or certification script. Partial gates are allowed only when the descriptor includes concrete remediation and the public maturity text describes the operator review boundary.

## Rules For Production Plugins

A plugin should not be marked production-certified until it has a validated ABI v1 manifest, typed config fields, docs, failure/restart evidence, and DLQ/replay/idempotency notes appropriate for its kind. The plugin runtime and install API can be production-ready while individual plugins remain `dev-only`, `experimental`, or `beta`.

## 2026-12-24 main strict binding refresh (pending merge verification)

The main Test [run 51470078052](https://github.com/a8851625/openetl-go/actions/runs/51470078052) executed all 16 connector scripts on source `221efa49f3cecd0fcc8fb963efecb3f8c28fbbf5`. Its `Candidate / certified` job succeeded. The overall run failed (38/41 successful jobs): the committed historical manifest caused the Connector Evidence Manifest strict binding failure and both aggregates failed. That overall failure is retained as a failure.

Use the unmodified generated manifest and seven tagged path artifacts from `candidate-certified-51470078052-1` (artifact ID `17720243923`). The local `release_candidate.py verify --expected-source` check validated the preserved archives, executable/image identities, complete mandatory cases, raw log/artifact hashes and certification report. This refresh does not rebuild or reuse older-source results.

- Certified image: `sha256:553de5a49461c5b348dbe50efec51453d4cf9a48ae1e6b405813a16a95b60055`.
- Executable SHA-256: `fd3922743ab8a9cc2423ab9404e8332b2d1ffd9ad596eecf2182deb87fa6bc50`.
- Downloaded connector manifest SHA-256: `9781c428bc7dbebd2ae480a9d2711490c9d823190272c238cd94708e99e4b5b7`.
- Candidate bundle SHA-256: `4bca4558e86c8945ab396bac3c062eacf4c610888812d7d1ecdf792e7554ae13`.
- Certification window: `2026-12-24T00:16:05Z` through `2026-12-24T00:23:22Z`.

| Record | Executed scripts | Finished (UTC) |
| --- | --- | --- |
| source/file | `hack/e2e.sh` | 2026-12-24T00:17:08Z |
| source/http | `hack/e2e-http-source.sh` | 2026-12-24T00:18:43Z |
| source/kafka | `hack/e2e-kafka.sh`, `hack/e2e-kafka-raw-ods.sh` | 2026-12-24T00:17:47Z |
| source/mysql_batch | `hack/e2e.sh`, `hack/e2e-mysql-postgres.sh` | 2026-12-24T00:17:08Z |
| source/mysql_cdc | `hack/e2e-cdc-mysql.sh`, `hack/e2e-cdc-postgres.sh` | 2026-12-24T00:19:31Z |
| source/mysql_snapshot_cdc | `hack/e2e-snapshot-cdc.sh`, `hack/e2e-snapshot-cdc-clickhouse.sh` | 2026-12-24T00:19:07Z |
| sink/file_sink | `hack/e2e.sh` | 2026-12-24T00:17:08Z |
| sink/s3 | `hack/e2e-s3-minio.sh` | 2026-12-24T00:19:38Z |
| sink/kafka | `hack/e2e-kafka.sh`, `hack/e2e-kafka-raw-ods.sh` | 2026-12-24T00:17:47Z |
| sink/mysql | `hack/e2e-cdc-mysql.sh`, `hack/e2e-debezium-mysql.sh` | 2026-12-24T00:19:15Z |
| sink/postgres | `hack/e2e-mysql-postgres.sh`, `hack/e2e-cdc-postgres.sh` | 2026-12-24T00:19:31Z |
| sink/postgresql | `hack/e2e-mysql-postgres.sh`, `hack/e2e-cdc-postgres.sh` | 2026-12-24T00:19:31Z |
| sink/clickhouse | `hack/e2e-clickhouse.sh`, `hack/e2e-snapshot-cdc-clickhouse.sh` | 2026-12-24T00:19:07Z |
| sink/doris | `hack/e2e-doris.sh`, `hack/e2e-doris-source-order.sh` | 2026-12-24T00:21:15Z |
| sink/clickhouse_multi_table | `hack/e2e-kafka-multitable-clickhouse.sh` | 2026-12-24T00:18:51Z |
| source/postgres_cdc | `hack/e2e-postgres-cdc.sh` | 2026-12-24T00:18:26Z |

All 16 unique scripts (including Debezium), the full Candidate matrix and seven tagged paths ran in GitHub Actions. A local attempt at `hack/e2e-http-source.sh` exited 125 because the platform Podman socket was missing; it is not recorded as passed. Existing Candidate CI already covers all scripts, so no workflow or binding allowlist changes are needed.

The historical PR required Test on its exact head. Under openetl-delivery rev20,
verify now judges the exact-head Test itself; PASS permits deliver to perform an
ordinary merge. The latest merge-main Test must independently complete every job
successfully, including strict `-commit HEAD`; a failed main requires a bounded
follow-up. Historical green runs do not satisfy that requirement. Protected source
changes require another real certification; binding exemptions remain unchanged.
No release, tag, GHCR promotion, maturity change or delivery-semantics change is included.
