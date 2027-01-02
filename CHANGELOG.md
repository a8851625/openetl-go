# OpenETL-Go Release Notes

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.2.13] - 2027-01-03

- Rebuild and commit the current frontend assets; CI checks tracked and untracked output after rebuilding, preserving the original GoReleaser clean-source check.
- Read legacy SQL NULL task error fields as no recorded error in task lookup/dispatch and paged backups. Preserve real historical errors and leave the SQL value unchanged; this closes the official v0.2.9 MySQL upgrade/export failure.

- Formal release scope is standalone and explicitly certified paths; YAML/API/UI share the Source → Transform → Sink spec and checkpointed at-least-once delivery.
- Recover first-submission identity and bounded verification summaries across refresh/restart; support real connection/table selection, snapshot+CDC, multi-table preflight and current-data verification.
- Preserve sink ACK/checkpoint and durable DLQ/replay boundaries through dependency outages and restart. Local drain, atomic rollout and encrypted historical cutover proofs remain generation-safe.
- Unify persistent run errors, health, audit, diagnostics, retention and calibrated resource budgets. Plugin ABI v1 preserves ordinary legacy compatibility while enforcing protected-path admission and per-call limits.
- Certify final main and an independent formal tag, retaining all existing cases and adding official v0.2.9 upgrade/isolated restore/physical old-backup rollback on all three SQL backends: 31 mandatory cases, seven paths, 16 connector records and ten platform archives. Promote saved bytes and independently verify all 17 Release assets and two GHCR version aliases.
- Fix invalid runner.temp context in publication job env. Stable build/promotion/readback requires exact 0.2.13/source/Release state; beta bytes cannot be relabelled and no floating image latest alias is pushed.

Back up metadata/plugin files and retain the original encryption key before upgrade. Rollback pairs the old binary with its PRE-upgrade backup: physical v0.2.9 copy/dump or beta.27 logical backup. Migration41/backup format7 limits remain; old binaries cannot read the newly migrated database or new-format backup. Maintenance fidelity does not certify deployment RTO/RPO or copy/delete business tables.

Container certification is Linux/amd64; default/extism archives provide the other platforms. Distributed/remote drain remain beta/unverified, MaxCompute remains writer-disabled/deferred, and third-party plugin/external UI research boundaries remain. Actual final source/tag, assets, GHCR identities and publication status are recorded in [the formal release record](./docs/stable-0.2.13-certification.md); pending evidence is not a pass.

## [0.2.12] - Unpublished

- PR/main passed 47/47, but the independent formal tag build rejected stale committed frontend assets. The immutable tag and failure evidence remain; no Release/GHCR publication occurred. Formal closeout continues as v0.2.13; see [the failure record](./docs/stable-0.2.12-certification.md).

## [0.2.12-beta.28] - Unpublished (superseded by the formal release)

- Align local Podman CLI/API endpoints and require authenticated target-database SQL readiness for maintenance fixtures. Preserve completed SQL probe errors alongside a later timeout, bound MySQL bootstrap cancellation, and fail visibly on owned-container cleanup errors. Give cross-process fixtures an explicit isolated config, reap early exits, and bound health waits; retain existing candidate identities and CI gates. See [local reverification](./docs/local-container-reverification.md) for historical failures and the restored API retry.

- Link retained runs to committed recovery capture identities, preserve run/recovery/row/operation context through repair, replay and verification, and show per-record durable delivery facts separately from business verification. Invalidate saved verification when recovery operations change, including unchanged backlog counts. Add bounded SQL-backend and real API/UI recovery regressions to the existing Test gate; no execution-model, migration or maturity change.
  Route the recovery fixture's source table explicitly to its isolated MySQL target; assert the selected replay HTTP result and identity before checking UI removal, remaining rows and checkpoint preservation.
  Define the mapping's retained source database/table columns in the pre-created fixture target, and verify their values per business key after restarted replay alongside the existing content comparison.
  Quote the exact operation UUID in both shared-context browser selectors so digit-leading IDs remain valid across refresh.
  Collect the recovery proof's executable SHA256 from the Dockerfile's actual `/app/main`; collection failure still fails the scenario.
  Wait for authenticated TCP SQL on the recovery fixture's final MySQL services and use that transport for subsequent setup, locking and comparison; the temporary bootstrap socket server cannot satisfy readiness. Add a bootstrap-race and failure-propagation regression to the existing recovery CI job.

- Check SELECT privileges for explicit MySQL snapshot/batch tables, retain unknown grant inspection, and locate connection/plugin declaration failures with correction steps.
- Clear outdated wizard checks after edits, preserve the draft while repairing connections, and explain that configuration checks do not confirm execution, writes or verification. Add real API/UI correction regressions to the existing CI gate.

- Fail visibly on missing/truncated file checkpoints and expired Kafka/WAL positions; preserve asynchronous source retention errors and retryable CDC disconnects. Add real process ACK-before-checkpoint and scoped DLQ recovery fixtures across SQL metadata backends, with source-order/upsert/append reconciliation and an incremental required CI job. See [retention and recovery conditions](./docs/source-retention-replay.md); external local tests and exact-head certification remain separately recorded.
  Retention/replay fixture recovery keeps legal binlog duplicates, routes every event to its isolated target, retains the checkpoint through stale replay, and rejects durable-DLQ fallback as sink ACK evidence.
  Close Kafka consumption sessions before draining residual consume errors and releasing group/client resources; retain genuine shutdown failures across repeated Close calls. Correct isolated TTL aging and compare persisted checkpoint semantics with legal timestamps across SQL metadata stores.

- Refresh connector certification binding and seven path artifacts from the real current-main Candidate run 51470078052; retain the failed overall Test result and require exact-head PR and post-merge main strict verification. No release or maturity change.

- Add persisted run-history inspection from schedule failures with shareable pipeline/run identity, explicit unknown association and links to current diagnostics, DLQ/replay and post-repair verification. Expired/mismatched runs never fall back to another run.

- Retry only `409 pipeline_stopping` within a bounded Debezium certification recovery check after broker restart; observe the target pipeline running and retain MySQL recovery/replay assertions. Other startup errors still fail.

- Merge the three SQL backend beta.27 → beta.28 offline upgrade, isolated restore and old-backup rollback drills in PR #24; exact-head Test 51088352519 completed successfully for all 41 jobs.
- Merge the CH-C8 acceptance slice in PR #25; exact-head Test 50848339723 completed successfully for all 38 jobs. Plugin ABI v1 optional determinism/entrypoint declarations and per-call timeout, guest pages and output limits enforce protected-path admission and reject unsafe upgrades before persistence, preserving terminal errors, DLQ/replay and ordinary legacy compatibility.
- beta.28 remains unpublished. Historical PR snapshot certificates cannot certify another source SHA or rebuilt bytes; main/current-head and final non-snapshot certification remain required. See [prepublication evidence and commands](./docs/beta28-certification.md), including unverified boundaries. No maturity upgrade.

## [0.2.12-beta.27] - 2026-12-12

- Retain first-submission identity across retries and recover an existing task before retrying startup; serialize the complete submission flow.
- Distinguish current-generation source progress, target acknowledgements, empty snapshots and DLQ facts when verifying first sync.
- Persist bounded verification summaries and submission receipts across refresh/restart and all three SQL backends/backups. New writes, spec changes and restart make prior results historical; read errors remain unknown.
- Support optional idempotent `submission_key` with atomic task/version/receipt persistence and visible conflicts, unknown and expired results; clients without a key remain compatible.
- Keep streaming source sessions open through the final durable checkpoint acknowledgement during pause/stop; startup cancellation/deadlines and genuine persistence/Close errors remain visible.

- Pause/stop waits for the captured runtime's sink acknowledgement, durable checkpoint/DLQ and resource closure. Expose `draining`, bounded timeout and visible persistence/Close failures; prevent restart/reset while drain remains active.

- Atomically commit drained spec/target rollouts and restore historical cutover checkpoints on rollback, including lifecycle fencing and private encrypted backup material. Preserve both targets; migration 41 and backup format 7 read legacy formats 1–6.

- Add zero-default unavailable-shard tolerance for local parallel runs. Share generation-safe decisions across drain, health, metrics and alerts; partial batches remain failed. Preserve failed shutdown state and handle concurrent alert queue closure.

- Validate each direct MySQL CDC/ClickHouse table target before a rollout drains the old run. Preserve shard availability through UI normalization and make PostgreSQL cutover checkpoint migration safe to resume.

- Preserve SQL NULL and empty cutover proof values in portable backups. Periodic checkpoint flushes survive read cancellation with the existing bounded durability policy and captured context values.

### Verification

The final [main](https://github.com/a8851625/openetl-go/actions/runs/48940809520) and independent beta.27 [tag certification/promotion](https://github.com/a8851625/openetl-go/actions/runs/48942571837) passed 38/38, retaining all 25 candidate cases and 7 tagged paths. Actual 17 prerelease assets, both GHCR aliases, registry layers/config and executable were independently downloaded and verified; promotion did not rebuild. Full identities and original failure records are in the [release checklist](./docs/release-checklist.md#v0212-beta27-publication).

### Upgrade and limits

Back up metadata and retain its encryption key before upgrading. Migration41 adds private cutover proofs; backup format7 reads formats1–6, while older binaries are not promised to read format7. Rollback requires retained source history and business-key/version replay absorption; neither target is copied or deleted automatically.

Delivery remains at-least-once. Drain/rollout certification covers standalone linear/local parallel runs and SQLite/MySQL/PostgreSQL metadata with MySQL CDC/snapshot+CDC → ClickHouse HTTP/native. Nonzero distributed shard tolerance is rejected; remote drain remains unproven. Connector maturity and the external-user research gates are unchanged.

## [0.2.12-beta.26] - 2026-12-06

- Require actual authenticated TCP SQL results and completed MySQL bootstrap grants before admitting release fixtures. PostgreSQL readiness excludes its temporary socket-only initialization server.

- Fix a concurrent parallel-pause completion race: claim the paused parent state before the last shard exits and cancel only the captured generation; shard failures remain visible.

- Add a bounded diagnostic timeline for sink ack/checkpoint/retry/DLQ/replay and pause/resume, with safe correlation IDs, cursor API, Prometheus, retention/sampling, visible observer errors and complete SQL backup fidelity.

- Explicit standalone pipeline record/batch budgets, shared shard backpressure and running-pipeline admission; expose resource limits/usage in API and Prometheus. DAG delivery bounds and fixed-profile capacity/recovery evidence are included.
- Freeze JSONL record byte checkpoints to prevent read-ahead from skipping unacknowledged rows on restart.

- Persist run errors, error codes and recovery guidance; expand historical errors on the Schedules page.
- Require run-start persistence, expose pending completion failures in API/health, and retry before restart/shutdown; preserve SQL migration and backup fidelity.

### Verification

Independent beta.26 [tag certification and promotion](https://github.com/a8851625/openetl-go/actions/runs/47572277722) passed38/38, including all25 preserved-candidate cases. Actual17 prerelease assets and both GHCR aliases were downloaded and verified against certified hashes; promotion did not rebuild. Containers are Linux/amd64; other platforms/arm64 use the supplied archives. Full receipts, inventory and limits are in the [release checklist](./docs/release-checklist.md#v0212-beta26-publication-handoff-2026-12-06-asiashanghai).

### Upgrade and limits

Back up metadata and keep the existing encryption key before upgrading. SQL migrations add run-error fields and the diagnostic event table. Logical backup format 4 preserves these rows and reads formats 1–3; older binaries cannot read format 4.

Delivery remains at-least-once. Diagnostics are sampled and best-effort; a crash can lose queued events or unsaved terminal history. Resource budgets bound retained-record charges, not arbitrary connector/plugin allocations or RSS. Connector maturity is unchanged.

## [0.2.12-beta.25] - not published

Two release attempts were blocked by SQL fixture initialization failures before the affected ETL cases launched. The immutable tag and failure records are retained; beta.26 includes the fixture readiness repair and IT-12 delivery.

## [0.2.12-beta.24] - not published

The tag source gate rejected a parallel-pause lifecycle race. No beta.24 release assets were published; the unchanged tag and failed run are retained. The repair and IT-12 features ship in beta.26.

## [0.2.12-beta.23] - 2026-12-05

### Recovery fixes

- A DLQ retry queue overflow now fails the run and keeps its missing-record gap fenced until source replay after restart. A later queue drain cannot silently advance past lost in-memory entries.
- Recovered writes use a fresh bounded checkpoint commit budget. Real storage and external acknowledgement failures remain visible and fail closed.
- ClickHouse checkpoints bind every successful write to an immutable receipt across isolation, throttling and delayed DLQ recovery. Non-Nullable NULL rejection stays a non-retryable schema error on both native and HTTP paths. Restart after target schema repair before replay.

### Improvements

- Select several real MySQL tables in the existing snapshot + CDC wizard. Each table keeps its own primary key and ClickHouse target; the normal flow does not require editing key maps or YAML.
- Review source access, target mapping, business keys, historical coverage, schema and DDL per table before starting. Target collisions and incompatible keys/permissions block the task; unavailable or unverified checks stay explicit.
- Check current content separately for each selected table. Same-count content differences, count-only checks and unsupported types stay distinct, and refresh/back navigation keeps the same task identity.
- Choose tables for re-snapshot from the task's actual table list, with a shared-pause confirmation. Preview and replay retained failures using their recorded table/key identity, then check the actual remaining backlog and current data.

### Validation and limits

The independent tag [certification and publication](https://github.com/a8851625/openetl-go/actions/runs/46705345325), attempt 2, passed all 38 jobs: source/race, SQLite/MySQL/PostgreSQL storage, frontend, resource and 25 preserved-candidate cases, retaining all 24 original cases. All 17 published asset hashes were independently downloaded and checked; registry config and executable hashes match the certificate. No rebuild followed certification. Original failure and Actions outage records are retained.

Delivery remains checkpointed at-least-once: use stable business keys/source versions, stop the whole pipeline for selected-table resync, and review extra target rows separately. Connector maturity is unchanged. The certified container is Linux/amd64; the registry has no arm64 entry. Arm64 executable archives are provided separately. Full evidence, resource measurement scope and limitations are in the [release checklist](./docs/release-checklist.md#v0212-beta23-publication-handoff-2026-12-03).

## [0.2.12-beta.22] - 2026-11-29

### Highlights

- Configure a first MySQL-to-ClickHouse sync through the connection/table wizard, import existing rows with snapshot + CDC, and keep later inserts, updates and deletes synchronized.
- Verify current business rows with a shared scalar encoding and digest. Counts, content verification, unsupported types and concrete row differences are shown separately.
- Repair a failed task, preview replay eligibility, explicitly replay retained records and verify recovery. Partial replay keeps confirmed completions and reports the real filtered backlog.
- Connection changes protect persisted pipeline references. Encrypted specs, recovery identities, replay outcomes and acknowledgements survive restart and backup/restore.
- Resource measurements use a reproducible v3 image-layer definition across Docker and Podman. Selected default binary/image sizes enforce explicit policies; timing and RSS remain observations.

### Release validation

Publication requires the source, SQLite/MySQL/PostgreSQL storage, frontend and exact-candidate gates. The candidate covers 24 mandatory scenarios, seven tagged paths, real first-sync/recovery UI and executable-bound readiness. The publisher promotes the saved image and uploads the same tested default/extism archives and checksum file.

### Upgrade guidance and limits

Back up metadata and keep the original `ETL_SPEC_ENCRYPTION_KEY` before upgrading. Keep stable business keys and sink upsert/source-order modes: delivery remains checkpointed at-least-once and replay may resend records. Follow the quickstart guide for the new snapshot + CDC example; it has its own pipeline identity.

This is a beta release. Distributed mode has separate beta boundaries; MaxCompute writing remains experimental/disabled. First-task user research is pending. MySQL-to-ClickHouse content verification is limited to the declared scalar types and raw single-table path.

### Delivery and historical audit details

The entries below preserve the original delivery notes and the dated 2026-11-09 audit state. Current path certification and size-policy decisions are recorded in the candidate artifacts and the IT-9/IT-10 acceptance documents.

### Fixed

- The first MySQL-to-ClickHouse task uses full snapshot plus CDC, real connection/schema defaults and stable task IDs. Verification reads current business rows with comparable scalar digests, reports unsupported/unknown scope, and distinguishes row counts from content checks. DLQ preview reports eligibility; replay retains confirmed partial completions and reads the complete filtered remaining count. Source selection excludes unrelated table row and DDL events. MySQL nullable ADD COLUMN definitions stay nullable in ClickHouse so resnapshot and replay preserve NULLs; quickstart waits for the final authenticated database server.

- Release candidates preserve the tested image, executable and ten default/extism archives through build, certification and promotion. Source/config/binary hashes, raw case results and execution windows gate publication; missing, failed, skipped, stale or mutated evidence blocks it. The publisher loads the saved assets and verifies the digest returned by the registry push. DLQ maintenance backups also preserve legacy SQL NULL and JSON shape.

- DLQ recovery now retains server-owned identities, captured endpoint/connection context and dry-run/replay outcomes across restart and row removal. Result persistence failures retain sink acknowledgements and return 503; discard/retention is recorded separately. Exact task links preserve scope and reject invalid or sensitive parameters. Verified on three SQL backends and 21 real-container API/UI checks.

- Saved connection deletion and kind/type changes now protect references in current persisted linear/DAG specs under a shared SQL transaction guard. The reference API and deletion dialog show stable affected pipeline/node IDs; encrypted or unreadable legacy specs block deletion. Verified across SQLite/MySQL/PostgreSQL, backup/restore, concurrent spec mutation and a nine-check real-container API/YAML/UI run.

- Running health now follows the server thresholds and current signals: an open write circuit, an unreadable DLQ count, and failed spec restoration appear consistently across the existing UI. Circuit cooldown precedes the batch commit deadline, so the default 30-second cooldown can recover without exhausting it. Verified with Go race tests, nine frontend contracts and 14 real-container API/UI checks.

- **The certification gate could not detect stale provenance.** `hack/check-connector-evidence.sh`
  only asked whether the certified commit was an ancestor of HEAD, so a manifest claiming a re-run on
  a commit that predates the scripts it names still passed. `checkRecordProvenance` now also requires
  every named script to exist at the record commit and to have been last modified no later than the
  record's `finished_at`. Verified against a reconstruction of the retracted manifest: the gate now
  reports `script hack/e2e-doris-source-order.sh did not exist at record commit fe8692d4` and exits
  non-zero.
- **The MySQL integration smoke failed at 170 ms on a shared runner.** The test now reconciles
  all 1000 committed fixture keys and business fields, and records write latency in its log.
  Go 1.24.13 with an isolated MySQL 8 instance passed the targeted race tests. PR run
  45652762125 also passed its integration job. The final release gate additionally requires
  fresh path and candidate-asset certification.
- **`bench-baseline` polluted its own provenance.** The job tees its log to `baseline-run.log` in the
  repository root, which was not ignored, so `git status --porcelain` was never empty and every
  recorded measurement carried `source.dirty: true`. `/baseline-run.log` is now in `.gitignore`.
- **The English changelog contained Chinese content.** 15 of the 34 beta.21 entries were
  Chinese-only, and the file's own intro line was Chinese; all are now English.

### Changed

- **The connector evidence manifest was rewritten from real re-runs.** 13 of 16 certification
  scripts were re-executed on 2026-11-09 and the manifest now carries the actual window and image
  digest. `s3` and `doris` could not run (registry unreachable) and are marked `verified: false` with
  `partial` readiness, so `-strict` fails until they run. This retracts an earlier record that
  claimed all 16 scripts had passed on commit `fe8692d`; see EV-1 in `docs/ROADMAP.zh.md`.
- **Distributed re-certification now covers a real multi-process topology.** `hack/e2e-distributed.sh`
  was previously run with the `OPENETL_BIN` branch skipped, so the "three or more independent
  processes" acceptance criterion had never actually executed. On 2026-11-09 it ran with one master
  plus two worker OS processes against shared MySQL: workers registered online, an unauthenticated
  register was rejected with 401, and reassignment/fencing cases passed.

## [0.2.12-beta.21] - 2026-11-09

### Added

- **postgres_cdc promoted to production** with a real-PostgreSQL 16 certification path
  (`hack/e2e-postgres-cdc.sh`): insert/update/delete propagation with metadata primary-key upsert,
  idle keepalive across `wal_sender_timeout`, checkpoint restart without duplicate replay, and
  TRUNCATE failing closed. The path uncovered and fixed four decoder bugs: the primary-key discovery
  query selected a non-existent alias (`rc.relname`) so records never carried `Metadata.Key`; a
  key-only old tuple (`K`) was decoded against the first N relation columns instead of the
  replica-identity columns; the default replica identity (`d`) publishes no old tuple for a
  key-unchanged UPDATE, so those updates were rejected as `update_before_image_missing` and DLQ'd;
  and the TRUNCATE parser read the relation count one byte late so TRUNCATE was silently ignored
  despite the safe-by-default policy.
- **Connector evidence re-run (13 of 16 green, 2 blocked)**: the certification scripts were
  re-executed against the current tree and image; 13 of 16 passed and the manifest was rewritten with
  the real window and image digest. Two paths could not run on the certifying host — `s3`
  (`quay.io/minio/mc` unreachable) and `doris` (both scripts need the Doris FE/BE images) — so their
  records are marked `verified: false` and report `partial`, and
  `hack/check-connector-evidence.sh -strict` fails until they run. This supersedes an earlier record
  that claimed all 16 scripts had passed on a commit that predates two of them; the checker now
  verifies script existence at the record commit and rejects scripts modified after the claimed
  window. See EV-1 in `docs/ROADMAP.zh.md`.
- **UI e2e coverage for the data-integrity tab** (N1-N9a in `hack/e2e-ui.sh`): the tab, reconcile form,
  resync form + disabled/guard states, and the honest rejection path when a pipeline's ends are not
  SQL-queryable. Also fixed `GET /pipelines/{id}/reconcile` returning 200 for an unknown pipeline
  (now 404) and made the reconcile rejection messages actionable English instead of Chinese-only.

- **Doris source-order write closure (IT-7 T7.3/T7.4)**: `version_mode: source_order` now really
  injects `core.SourceOrder()`'s source-side position into `sequence_column`, so a late-arriving old
  event no longer overwrites newer state; an UPDATE that changes the primary key additionally emits a
  delete of the old key, avoiding a leftover stale row. `sequence_type: bigint` rejects positions
  beyond `MaxInt64` instead of letting Doris BIGINT wrap silently. Preflight gains a Doris-side
  capability gate that shares `checkSourceOrderCapability` with ClickHouse: sources without a durable
  order, window transforms, `write_mode=insert`, `batch_mode!=upsert`, a sequence column colliding
  with the primary key, and the reserved column name `__DORIS_DELETE_SIGN` all fail closed.
- **Doris write acknowledgement and dedup boundary**: new `SinkCommitMetadata` writes each Stream Load
  batch's deterministic label (plus batch ordinal/row count/table distribution) into the checkpoint's
  `sink_commit.native`, so crash-window replay is absorbed by Doris label dedup;
  `dedup_mode=unique_key` also covers delete batches (native DELETE carries no label).
- **Doris `schema_drift: sync`**: beyond `add_columns`, type widening (`INT`→`BIGINT`,
  `VARCHAR(32)`→`VARCHAR(128)`) is supported via `ALTER ... MODIFY COLUMN`; narrowing requests are
  rejected outright rather than truncating data.
- **`pk_columns_from_metadata` extended to JDBC / Elasticsearch / Redis**: JDBC resolves each table's
  primary key per record to drive upsert/delete, ES uses it to generate a stable document `_id` (the
  same business row updating no longer produces duplicate documents), and Redis uses it to generate
  the key; MaxCompute/ODPS explicitly rejects the flag because it has no upsert/UNIQUE KEY contract.
- **Row-level reconcile differences**: `POST /pipelines/{id}/reconcile` gains `sample_rows`, which
  samples by key inside the first mismatching bucket and classifies rows by digest into
  `missing_in_target` / `extra_in_target` / `value_mismatch`, returning `row_diffs` +
  `row_diff_scope` + `row_diff_truncated`.
- **Reconcile/resync frontend**: the pipeline detail page gains a "Data integrity" tab that triggers a
  reconcile in the page (table, sample row count, whether to compare digests), shows per-table
  verdicts/buckets/row-level differences, and submits a single-table resync once the pipeline is
  stopped.
- **Object-output lakehouse convergence**: the manifest gains a content-level `batch_id` (a cross-day
  replay no longer produces a second commit record) plus `kind: compaction` / `replaces` /
  `source_batch_ids`; new `POST /api/v2/pipelines/{id}/output/compact` merges small files by day
  (dry-run supported, replaced objects are not deleted, re-runnable).
- **Beta connector hardening**: the REST family supports `next_url_field` (Salesforce
  `nextRecordsUrl` switches to URL pagination, breaking past the SOQL 2000-row offset limit), backs
  off and retries on `403 + x-ratelimit-remaining: 0` (GitHub primary rate limit) using
  `retry-after`/`x-ratelimit-reset`, and stops paginating when the cursor does not advance; the
  Feishu sheet source retries 429/5xx/rate-limit code 99991400 with backoff and force-refreshes once
  on token-invalid codes (99991663 et al.); Elasticsearch allows configuring only `index_template`
  (multi-table dispatch) and fails closed when a delete lacks a stable `_id`.
- **Dimension-table incremental refresh (lookup `incremental_column`)**: `lookup`'s `mode: cache` no
  longer only supports full-table reloads. With `incremental_column` (+ `incremental_query`)
  configured, the first full load establishes a high-water mark and subsequent loads only fetch rows
  updated on that monotonic column and merge them into the cache by key;
  `incremental_delete_column` supports soft deletes, and `full_refresh_interval_sec` acts as the
  fallback full refresh for hard deletes/rows whose mark did not move. Incremental failure falls back
  to a full reload automatically (never a half-updated cache), and the high-water mark is not
  persisted (the first load after restart is a full one). New metrics `incremental_merge` /
  `incremental_rows` / `incremental_deleted` / `incremental_skips`; spec validation requires
  `incremental_column` and `incremental_query` to appear together, the query to contain exactly one
  placeholder, and the feature to be used only with `mode=cache`.
- **Data-integrity closure (reconcile / object commit manifest / single-table resync / keyless-table
  snapshot)**:
  - **Data reconcile**: `POST /api/v2/pipelines/{id}/reconcile` compares source and target databases
    directly — per-table row counts, a whole-table content digest over the columns both ends share
    (skippable with `deep:false`), and, when they mismatch and a single numeric primary key exists, a
    bucketed digest that locates which key range drifted. Verdicts are
    `match`/`count_mismatch`/`content_mismatch`/`schema_mismatch`/`missing_target_table`/`error`, and
    the response always carries `limits` (including that NULL and a literal are indistinguishable,
    that only shared columns are compared, and that `transforms` pipelines are refused a verdict), so
    the result is never dressed up as an exactly-once proof. It supports
    `mysql_batch`/`mysql_cdc`/`mysql_snapshot_cdc`/`postgres_cdc` sources against
    `mysql`/`doris`/`clickhouse`/`postgres` targets, and refuses Kafka/file/object-storage ends
    outright. A `GET` on the same path returns the support matrix and limitations.
  - **S3/File commit manifest (manifest)**: `s3` and `file_sink` gain `manifest` / `manifest_prefix`.
    When enabled it commits in two steps — data object first, manifest object second — where the
    manifest records object key, sha256, byte count, row count and batch ordinal, is named from its
    content (replaying the same batch rewrites the same manifest), and is written into the checkpoint
    as `sink_commit.native.manifest_key`. Readers treat the `_manifests/` reference set as the
    committed view, so an unreferenced object is a crash-window leftover that can be safely deleted.
    New `sink.ReadLocalManifests` / `sink.CommittedObjectKeys` for readers to reuse; preflight
    recommends enabling it for every `s3`/`file_sink` pipeline.
  - **Single-table resync**: `POST /api/v2/pipelines/{id}/resync` re-runs the snapshot phase for the
    named tables only (deletes those tables' snapshot cursors, keeps the existing binlog position as
    the new handoff, and returns the phase to `snapshot`); unnamed tables keep their cursors and are
    not re-delivered. It requires the pipeline to be quiescent (409 `pipeline_not_quiescent`),
    supports `mysql_snapshot_cdc` only, and states in the response that the sink must upsert. Before
    this, recovering a single table required a whole-database `checkpoint/reset` replay.
  - **Keyless-table snapshot**: `mysql_snapshot_cdc` gains `no_pk_snapshot: skip|hash`. In `hash`
    mode a table with no usable primary key is no longer skipped: it is streamed inside a consistent
    snapshot transaction and written with a synthetic `_row_hash` (sha256 over sorted column values)
    as the primary key, passed to the sink via `Metadata.PrimaryKeyColumns`/`Key`, making replay and
    mid-run restarts idempotent. Spec validation requires
    `sink.config.pk_columns_from_metadata: true`; the preflight snapshot_coverage plan gains a
    `row_hash` category and suggests enabling it for skipped tables. The known costs (rows with
    identical column values collapse, the scan cannot resume mid-way, undo log is held for the
    duration) are documented.
- **DLQ semantics hardening (dedup / checkpoint invariant / replay state machine / metric
  definitions)**:
  - Idempotent DLQ writes: `dead_letters` gains a `(job_name, record_hash)` unique key, so a repeat
    capture (restart, rebalance, source replay) refreshes the original row and increments `attempt`
    (1 on first capture) instead of accumulating duplicate rows; the migration backfills historical
    `record_hash` values and dedupes them.
  - Checkpoint invariant alignment: once a failed record has durably reached the DLQ, a sink write
    failure is allowed to advance the checkpoint (consistent with the source/transform/identity
    paths), so a single poison record no longer pins the position at the last fully-successful batch
    and a restart no longer replays the whole span into the DLQ again. A DLQ write failure still
    blocks the checkpoint and puts the record into a bounded retry queue (≤1000); the block is lifted
    automatically once the DLQ recovers, without restarting the process.
  - A DLQ write failure no longer trips the circuit breaker of a healthy sink (circuit breaking
    belongs to sink dependencies).
  - Replay state machine: serialized per pipeline (concurrent replay returns 400), detached from the
    HTTP request context (10-minute cap, so a client disconnect no longer aborts a batch), drains the
    backlog oldest-first, and reuses the `allow_unsafe` duplicate-boundary gate; DAG replay reuses the
    metadata-PK identity gate, and legacy identity repair no longer rejects DAG rows.
  - A real dry-run: `POST /api/v2/dlq/{pipeline}/replay?dry_run=1` returns a per-row identity verdict
    (`replayable` / `blocked` + reason) without writing the sink or changing DLQ state.
  - Metric definitions: `GET /api/v2/pipelines` gains `dlq_backlog` / `dlq_backlog_known`, plus
    `etl_dlq_evicted_total`; health is no longer driven by cumulative `records_dlq`/`records_failed`
    or a sticky `last_error`, and the `etl_dlq_file_count` help text now describes the current
    backlog.
  - API truthfulness: delete-all returns the real count (no longer `-1`, so `dlq_delete_count` cannot
    go negative), DLQ listing gains `offset` / `error_class` filters, LIKE wildcards are escaped, and
    `DeleteDeadLetterByID` is scoped by job.
  - Retention: `ETL_DLQ_MAX_COUNT` becomes a deterministic oldest-first cleanup path with a new
    eviction alert; deleting a pipeline purges its DLQ rows in the same transaction.
  - Configuration-surface convergence: the unreferenced file-based DLQ implementation is removed;
    `dlq.enable` / `dlq.sink` are marked deprecated+ignored with a validation warning; the misleading
    "DLQ disabled" preflight/AI suggestion is gone.
  - UI: backlog consistently uses `dlq_backlog` (`records_dlq` is shown only as a cumulative write
    count); the DLQ page gains pagination, `error_class` filtering, input debounce, `replay_state`
    display with a blocking hint, and a real dry-run result panel.
- **restart_policy UI configuration and spec round-trip preservation (UI-G)**: both the wizard's
  Safety step and the DAG Designer's Advanced drawer offer a `restart_policy`
  (mode/max_restarts/initial_delay_ms/max_delay_ms/backoff_multiplier) progressively-disclosed form
  (EN/ZH; leaving it unconfigured is equivalent to `never` and does not change existing behaviour,
  and the help text explains checkpoint recovery and the at-least-once replay boundary); a spec
  containing `restart_policy` keeps every value through wizard YAML import → form edit → submit
  (fixing a defect where re-saving in the UI silently dropped that protection, and draft restore
  preserves it too); the Pipeline detail page truthfully shows either the configured policy or the
  "not configured (never)" state; `docs/etl-config-schema.md` documents this top-level field. Real
  container UI E2E 281/281 (G1.1–G4.3).
- **UI-F control-plane truthfulness and safety (UI-F.1–F.7)**: an invalid Pipeline Detail route
  fails closed instead of falling back to the selected/default pipeline; the Settings dialog route
  has a single source of truth; Worker/Connection/Plugin deletion requires an object-specific
  confirmation (cancel/Esc/overlay/Close perform zero DELETEs, confirm issues exactly one request for
  the target, and when connection reference relationships cannot be confirmed the UI says so instead
  of inventing impact); Audit/Connectors/Extensions read failures and empty states are mutually
  exclusive (503 shows an explainable error + retry); the Workers task area states honestly when
  telemetry is absent; key inputs get stable label associations; all control-plane pages avoid
  whole-page horizontal scroll at 390px (the DAG palette scrolls locally). Real container UI E2E
  265/265 (all F1–F6 assertions).
- **UI interaction and small-screen hardening (UI-D.1–D.6)**: batch start/stop confirmation and its
  results are localized (EN/ZH) and state the interruption/replay boundary for streaming pipelines
  honestly, with disabled + visible-reason states when there is no target; Connections/Schedules/My
  Plugins avoid whole-page horizontal scroll at 390px; the wizard step bar is discoverable on mobile
  (progress/aria-current/auto-scroll); the top-bar refresh state is truthful (first load / refresh
  keeping data / failure, with an accessible label on the icon button). Real container UI E2E 209/209
  (D1–D5).
- **mysql_snapshot_cdc composite primary-key snapshot (IT-6)**: the snapshot cursor supports
  composite PRIMARY KEYs. Auto-detection (`information_schema.KEY_COLUMN_USAGE`, ordered by
  `ORDINAL_POSITION`) paginates by row-value comparison
  (`WHERE (a, b) > (?, ?) ORDER BY a, b LIMIT n`, using the composite index) when every key column is
  `NOT NULL` and of a sortable type (integer family / `CHAR` / `VARCHAR` / `BINARY` / `VARBINARY` /
  `DATE` / `DATETIME` / `TIMESTAMP`); snapshot records carry full composite-key metadata (all columns
  in `PrimaryKeyColumns` plus a JSON-object `Metadata.Key`, the same format as CDC records), so
  ClickHouse `pk_columns_from_metadata` builds an `ORDER BY (a, b)` table and merges versions with
  zero changes. The checkpoint gains an optional `last_composite_cursors` field (byte-compatible with
  old checkpoints); crash/restart recovery from a composite cursor loses no rows and replays no
  prefix. `spec validate`/preflight gains `snapshot_coverage` visibility: before startup it prints
  each table's snapshot plan (numeric/ordered/composite cursor) and the skipped-table list (per-table
  WARN). The `mysql_snap_cdc__ch_rmt_composite_pk` e2e passes 5/5 cases and the full `-e2e.strict`
  regression passes. Composite keys do not participate in `shard_*` MOD sharding (degrades to no
  sharding, INFO); a composite key containing a nullable or unsortable column falls back to being
  skipped (same semantics as a keyless table).

### Changed

- Long connector schemas (>8 fields) are grouped into connection / task-behaviour sections with a
  scope legend.
- DAG toolbar groups are labelled for assistive tech, the empty state uses an icon instead of an
  emoji, and the minimap is hidden on an empty graph and on small screens (which now also state
  that graph editing needs a desktop).

### Fixed

- **DAG designer: the canvas could certify an unrunnable graph.** `validateAndCreate` only asked
  whether a node of kind `source` and one of kind `sink` existed anywhere, so a graph with two
  disconnected nodes produced `Validation passed` while the server preflight (which only inspects
  per-node config) found nothing to complain about. Topology is now checked before the server call:
  missing ends, sinks unreachable from any source, orphan nodes, self loops, duplicate edges and
  cycles. Cycle detection uses Tarjan SCC because a Kahn peel reported innocent nodes downstream of
  a loop. Offending nodes are outlined in red and the error is anchored to `dag.nodes.<id>` so
  "Open node" scrolls it into view.
- **Dragging a connection that would close a loop** is rejected at drag time with a message instead
  of silently producing a graph that fails later with no pointer to the bad edge.
- **The canvas lost everything on refresh** while the wizard kept a local draft. Drafts are now
  persisted per pipeline id, restored on mount, cleared after a successful create/update, and an
  unsaved canvas warns on unload.
- **Deleting a node was instant and irreversible.** It now goes through the shared confirmation
  dialog.
- **New nodes were placed outside the visible viewport** (hardcoded lane coordinates put a Sink
  ~500px down a graph that was shorter than that), which read as "the button did nothing". Nodes
  now land in the viewport centre with a spread so two consecutive adds never overlap.
- **DAG node properties covered the graph**; the panel is now a docked column and the canvas yields
  the width.
- **ConfigForm gave no feedback while typing.** Clearing a required field produced nothing until
  submit. Required fields now validate on blur, descriptions and errors are wired with
  `aria-describedby`, and an unparseable `map` value keeps the operator's text and is flagged
  instead of being silently swallowed.
- **Secrets could not be verified**: `password` fields had no reveal toggle, and no field carried an
  `autocomplete` token so password managers could not fill credentials.
- **Raw schema keys leaked into the UI** (`field.path`, `field.has_header`). Unmapped fields now
  render a readable label with the raw key preserved in `title`.
- **Dashboard health contradicted its own pipeline list**: the summary rendered only five of the
  nine health buckets, so `completed`/`scheduled`/`starting`/`unknown` pipelines vanished and the
  card read `0/3 healthy` next to three rows badged `Healthy`. All non-zero buckets are rendered
  and the row badge reports the real derived state.
- Detail and list rows reported `uptime 0s` and a `CDC Lag` em-dash card for batch pipelines, which
  are streaming-only concepts.
- Duplicate-action cleanups: `Create from wizard` and `New pipeline` were the same handler under two
  labels; the Connections page repeated its own title three times; the DLQ panel repeated the empty
  state copy; the wizard summary pre-filled the previous draft's connections and duplicated the
  draft-saved notice.

### Tests

- 16 new unit tests for the topology checker (`web/src/lib/dag-topology.test.ts`, run with
  `node --test`).
- Full UI e2e suite `hack/e2e-ui.sh`: 296 passed / 0 failed.

## [v0.2.12-beta.20] — 2026-09-21 — UI hardening + ClickHouse write contract (IT-5) + GA closeout

Ships three frontend hardening iterations (UI-A/UI-B/UI-C), the first ClickHouse
write-contract iteration (IT-5, CH-C1/C3/C2), the IT-4 GA closeout assessment,
and the IT-3 capacity baseline. **The standalone form may declare production
ready from this release** (project-level and distributed remain beta).

### Added

- **ClickHouse write-ack & dedup token (CH-C1 / IT-5)**: first production
  `SinkCommitMetadataProvider`. The dedup token derives deterministically from
  pipeline key + source position (binlog file:pos / kafka partition@offset /
  snapshot cursor) + batch sequence + record count, with no clock or random
  component, so retries and replays yield the same token. Native carries it as a
  context setting, HTTP as a URL parameter; servers without `insert_dedup_token`
  fall back to `dedup_mode=record_only` with a warning. Write errors classify as
  acked / not_acked / unknown, and failed writes block checkpoint advancement
  (replay over loss).
- **Kafka metadata envelope (CH-C3 / IT-5)**: `core.Metadata` gains `Headers`;
  the Kafka source copies sarama headers and they survive
  source→transform→sink→DLQ→replay. The Kafka sink gains `pass_headers` (on by
  default, `__`-prefixed internal keys filtered), `max_header_bytes` (65536,
  over-limit records go to DLQ) and `use_source_timestamp` (on by default,
  zero-value falls back to the write clock) — event time is no longer write
  time. The Kafka source capability table gains `schema_registry` plus
  `schema_registry_url` as a capability/preflight signal only, with a
  `schema-registry-not-consumed` warning and no bundled avro client.
- **Schema contract (CH-C2 / IT-5)**: `schema_contract: enforce` freezes the
  column set on the next successful validation (fingerprint over normalized
  types plus nullability); added columns pass with a warning while dropped
  columns, renames and incompatible type changes block at validate/preflight
  with an explainable diff and remediation. Contracts persist in the new
  `pipeline_schema_contracts` table (migration v23, all three backends).
- **UI hardening (UI-A/UI-B/UI-C)**: wizard single source of truth, secret
  scrubbing, connection filtering, preflight layering, honest states and
  startup-failure visibility; the `spec_summary` truth contract (pipeline
  mode/topology from backend facts, not tag guessing); introspection-driven
  database/table/topic pickers; a shared ConfirmDialog replacing every
  `window.confirm` plus pausable auto-refresh; global search (Enter filters the
  pipeline list, Escape clears); Dashboard row-density toggle persisted in
  localStorage; full DagEditor i18n; wizard ConfigForm stable ids with
  `htmlFor` binding and `field.<name>` semantic labels (raw name on hover);
  transform move up/down with downstream-semantics hints, multi-select bulk
  delete with confirmation; **opt-in API token persistence** (memory-only by
  default, written to localStorage only when "remember" is checked, with a
  stated risk notice and one-click clear).
- **Capacity & resource baseline (IT-3 / RA-8)**: repeatable path-throughput and
  three-backend concurrency-curve measurements with evidence bound to commit,
  image digest, hardware and dataset construction.

### Changed

- **MaxCompute/ODPS moved out of execution planning**: the real-environment
  certification entry is deferred in the roadmap and iterations; delivered code
  stays, maturity remains experimental, and preflight keeps blocking
  writer-disabled pipelines.
- **SinkWriteHook forwards optional interfaces on demand**, so non-provider
  sinks keep the generic `sink_commit` path (fixes checkpoint stalling that lost
  sink position after crash).
- **SecretFieldStore capability forwarding**: new storage capabilities must be
  forwarded, otherwise the production startup path silently degrades.

### Fixed

- DLQ replay 500: `finalizeDedupBatch` panicked on the replay path where
  `SetPipelineKey` was never called (unwritten atomic.Value assertion); now uses
  a stable fallback key.
- The first token-restore path removed the saved token on every reload; it now
  seeds memory only and never touches storage.

### Certification evidence

- **GA closeout assessment** (`docs/ga-assessment-2026-09-16.md`, baseline
  commit `b1deefa`): project-level production ready is **not** declarable (beta
  label stays); the standalone form **may declare** production ready from the
  v0.2.12-beta.20 release; distributed stays beta (PR-D1 evidence remains bound
  to the older commit/image and was not re-verified here); connector-path
  production ready holds per path. All five project gates and all ten IT-4
  acceptance criteria are recorded as pass.
- **Capacity baseline** (`docs/evidence/it3-baseline-20260916/`, commit
  `ccc6df1`, 2 CPU / 1 GiB): single-pipeline end-to-end mysql_cdc→mysql upsert
  49,218 rows/s, mysql_batch→ClickHouse native 76,640 rows/s, kafka→s3 60,065
  rows/s; all 15 sqlite/mysql/postgres concurrency points at n=1/4/8/16/32 held
  `sustained_offered_load=YES`; sqlite checkpoint p95 rose from 3.2 ms to
  63.4 ms at n=32 (p99 247 ms) → beyond 8 concurrent streaming pipelines use
  MySQL/PostgreSQL.

### Known residual boundaries

- Semantics are **checkpointed at-least-once**: a crash may replay the last
  batch, with duplicates absorbed by business keys/upsert/version columns or
  explicit dedup; fanout is not atomic and other sinks may replay.
- Standalone is a single point: RPO = last durable checkpoint, RTO = restart plus
  checkpoint restore.
- MaxCompute experimental (writer not implemented), Feishu plugin is a template,
  third-party plugins uncertified, distributed is beta.
- SQLite checkpoint tail latency grows beyond 8 concurrent streaming pipelines
  (p99 247 ms at n=32).
- Path certification for this release was performed on linux/arm64 locally;
  linux/amd64 certification relies on the CI full rerun at the release tag.
- Schema Registry consumption is not implemented (capability signal only).

## [v0.2.12-beta.19] — 2026-09-11 — Integrity & correctness hardening (IT-2/IT-3)

Delivery of the IT-2 correctness and IT-3 integrity-capacity iterations: record
identity contract, atomic backup/restore, descriptor-driven secret encryption,
lifecycle desired-state, and a full connector recertification on the fresh image.

### Added

- **Record contract & identity (IT-2)**: unified `Metadata` envelope carrying
  source position, primary key columns, and column types across the pipeline;
  DLQ entries now embed an `identity_context` (raw payload, payload encoding,
  source/target database & table, replay provenance/state, record hash) so
  replay and audit use the same event identity.
- **ClickHouse `version_mode` contract (fail-closed)**: `source_order` (default
  for mutable/replayed data) requires `metadata.source_type` plus a
  connector-owned durable position and derives a monotonic UInt64 `_version`;
  `append` is INSERT-only and creates a plain MergeTree. Wall-clock version
  fallback is rejected by design.
- **Secret single source of truth (RA-5)**: descriptor `Secret: true` fields
  encrypt at rest across spec/connection/settings (including jdbc/dbt/enricher
  sql/lookup DSN paths); startup detects legacy plaintext secrets (read-only),
  and a maintenance command re-encrypts them idempotently.
- **Atomic restore & streaming export (RA-6 / T3.3/T3.4)**: portable backup
  without silent truncation; restore is single-transaction and fails closed
  keeping the previous DB intact; plugin WASM artifacts migrate via immutable
  staging (failure never overwrites the old artifact).
- **Lifecycle desired-state (RA-3)**: `desired_state`/`observed_state`/`generation`
  on pipelines; `checkpoint/reset` and `checkpoint/set` require a quiesced
  pipeline (409 `pipeline_not_quiescent` with remediation otherwise).
- **Backup/restore & baseline tooling**: `hack/e2e-backup-volume.sh`, secret
  artifact fidelity checks, `check-plaintext-secrets.sh` scanner, capacity
  baseline scripts — all wired into the CI production gate per storage backend.

### Fixed

- **Shell e2e scripts reset running pipelines**: the 409 quiesce contract
  broke s3-minio, mysql-postgres, relational-write-modes, and
  clickhouse-replay-ordering scripts; they now stop the pipeline before reset.
- **ClickHouse type-inference integration test** aligned with the `append`
  contract (INSERT-only, plain MergeTree, no `_version` column).

### Cert evidence

- Full recertification on commit `7f98692`, image `3e63238d` (linux/arm64,
  podman 5.8.4): all 14 shell certification scripts + 2 Go path e2e
  (mysql_cdc→mysql upsert, mysql snapshot+CDC→ClickHouse RMT) green.

### Known residuals

- MaxCompute sink remains `experimental` (P0 blocked on real-environment
  credentials); distributed profile remains beta (PR-D1 evidence partial);
  sqlite concurrency capacity curve (T3.6-B) and CI regression thresholds
  (T3.7) are still open.

## [v0.2.12-beta.17] — 2026-08-21 — Connector maturity alignment (GAP-1..6) + kafka preprocessing

### Added

- **`postgres_cdc` now fills `Metadata.Key` and `Metadata.ColumnTypes` (GAP-1).**
  pgoutput records previously carried only Source/Table/Timestamp/LSN: DELETE
  events could not be located downstream by PK and auto_create degraded to
  name-hint type inference. PK columns load from `pg_index` at startup
  (composite keys in indkey order, best-effort); column types map
  RELATION-learned OIDs to textual names. UPDATE prefers the before-image
  key, mirroring the mysql_cdc contract.
- **`postgres` sink: `pk_columns_from_metadata`** for kafka multi-table
  fan-out → PG upsert/delete with per-table ON CONFLICT targets (GAP-3);
  falls back to static `pk_columns` then `id`.
- **`elasticsearch` sink: `index_template`** (`{table}`/`{db}` substitution)
  for multi-table fan-out routing; missing table metadata fails loudly (GAP-4).
- **SQL error classification (GAP-5):** mysql/postgres/jdbc batch write
  errors wrap driver error codes into `core.ClassifiedError`
  (duplicate/FK→data, unknown column/table→schema, access denied→auth,
  deadlock/server-gone→transient) so DLQ entries carry a precise
  `error_class` for filter/replay decisions.
- **Per-table write metrics (GAP-6):** shared `tableMetricsSet` with
  `TableWriteStats()` on clickhouse/mysql/postgres sinks — which target
  table drags a multi-table batch.
- **Kafka source preprocessing:** `format: canal_json` (Alibaba canal flat
  messages: data→Data, old→Before, mysqlType→ColumnTypes, pkNames→Key JSON);
  `on_parse_error: raw|skip|dlq`; `tombstone_policy: delete|skip`;
  `expand_key_json`.
- **ClickHouse sink: `hosts` HTTP failover list** (connection failures
  round-robin to the next host; HTTP error responses return immediately).

### Fixed

- **ClickHouse `pk_columns_from_metadata` empty-key fallback (GAP-3):**
  records with empty `Metadata.Key` (e.g. DLQ entries produced before the
  beta.16 composite-PK fix) now fall back to static `pk_columns`→`id` with a
  warning instead of failing the whole batch — previously such DLQ records
  could never replay.
- **`cdc_on_binlog_purged` exposed in the connector form schema** (was
  backend-only; the UI form could not show it).
- mysql_batch string-PK cursor (BUG-1), writeBatch fresh isolation context
  (BUG-5), snapshot_cdc CDC ColumnTypes (BUG-6), decimal source precision
  passthrough — unit-closed in beta.16/17 working tree, container e2e still
  pending (image builds network-blocked).

### Residuals

- Container e2e for BUG-1/BUG-2 (resume_from_current/resnapshot live replay)
  and BUG-6, plus kafka→PG/ES multi-table fan-out e2e, remain pending —
  image builds are still blocked by go mod download network stalls; evidence
  keeps the stale sha256:4824b260 image accordingly.
- GAP-2 (mysql_cdc ColumnTypes) was an audit false positive — already
  implemented; closed with no work.
- ES mapping-conflict policy, doris/kafka per-table metrics, Avro/Protobuf
  formats: bounded follow-ups in ROADMAP.



## [v0.2.12-beta.16] — 2026-08-13 — Runner restart lifecycle fix + snapshot_cdc composite-PK keys

### Fixed (BUG-4: runner restart reuses closed runtime)

- **Runner now rebuilds lifecycle-closed runtime resources on Stop/Pause →
  Start.** Previously `runLoop` teardown closed the reader, transform chain
  and sink, but `Runner.Start` reused those closed instances. Production
  symptom: `cdc-cct-2-kafka` with `rate_limiter(rps=5000, burst=2500)` wrote
  exactly 2500 records after a Stop/Start cycle (the closed limiter had only
  its prefilled burst tokens), then every subsequent record waited to the
  30-second batch deadline and landed in the DLQ with
  `context deadline exceeded`. Only `NewRunner`-built (managed) runners
  rebuild source/transform chain/sink/hooks/circuit breaker from the spec;
  hand-built runners with injected components keep caller-owned lifecycle.
  Checkpoints, DLQ and spec identity are preserved — no reset required.
- **Overlapping teardown is now a retryable error.** Starting a pipeline while
  the prior generation is still stopping returns HTTP 409
  `pipeline_stopping` (errors.Is-detectable `ErrRunnerStopping`); the
  scheduler skips that trigger without marking the pipeline failed.
- **ParallelRunner: per-generation done channel; Pause pauses running child
  runners before cancelling the shared context** so a paused pipeline resumes
  with rebuilt shard runtime instead of closed resources. Bounded inline
  launching no longer starts new shards after Pause/teardown begins.
- **DAG executor: runtime components (sources/transforms/sinks/breakers) are
  reconstructed per run under a dedicated lock, and all metrics/routing/
  checkpoint reads snapshot them safely**, fixing concurrent-map and
  closed-component races when a DAG restarts while telemetry collects.
  A DAG runner can now be started repeatedly without double-closing its done
  channel.

### Fixed (snapshot_cdc composite primary keys)

- **mysql_snapshot_cdc CDC phase now fills `Metadata.Key` for composite-PK
  tables.** Previously `snapshotCDCHandler.OnRow` only used canal PK columns
  when the table had exactly one, so composite-PK tables (and tables skipped
  during snapshot via `skip_no_pk_tables`) emitted records with an empty
  `Metadata.Key`; the clickhouse sink with `pk_columns_from_metadata` then
  rejected the whole batch with
  `requires Metadata.Key to be a non-empty JSON object for table
  "customer_close"`. The CDC phase now mirrors mysql_cdc: resolved snapshot
  key first, then `pkColumnNames` composite fallback, key built with
  `metadataKeyJSONMulti` (UPDATE prefers the before-image). Already-DLQed
  records can be recovered with DLQ replay after deploying this version.

### Tests

- `TestRunnerStopStartRebuildsRateLimiterRuntime` (writes beyond burst after
  Stop→Wait→Start, 0 failed/0 dlq).
- `TestParallelRunnerCanStartTwiceAfterCompletion`,
  `TestParallelRunnerPauseResumeRebuildsRuntime`.
- `TestDAGRunnerWrapperCanStartTwiceAfterCompletion`,
  `TestDAGRunnerMetricsSafeAcrossRestarts` (5 restarts + concurrent metrics
  collection under `-race`).
- `TestPipelineStartReturnsConflictWhilePreviousRunStops` (HTTP 409),
  `TestTriggerPipelineSkipsRunnerStillStopping` (scheduler skip).
- `TestSnapshotCDCCompositePKKeyDerivation`,
  `TestSnapshotCDCResolvedPKWinsOverCanalFallback`.
- `go test ./internal/etl/...` green; `go test -race` on
  pipeline/orchestrator/server/source/sink green.

### Evidence

- Unit + race suites above; production recovery confirmed by recreating the
  producer pipeline (fresh runner) with 0 failed/0 DLQ after the fix logic.
- Residual: fresh-image container e2e rerun blocked by `go mod download`
  network stall; evidence records reference the last built image digest.

## [v0.2.12-beta.15] — 2026-08-12 — CDC DELETE primary-key fix (kafka → clickhouse)

### Fixed (CDC delete routing)

- **mysql_cdc now fills `Metadata.Key` with the per-table primary-key JSON
  object for every binlog event (INSERT/UPDATE/DELETE).** Previously only the
  mysql_snapshot_cdc snapshot phase filled it; the CDC phase left
  `Metadata.Key` empty, so when a CDC record flowed through kafka → clickhouse
  with `pk_columns_from_metadata: true`, the clickhouse sink could not derive
  the PK and fell back to the static `pk_columns` (often `id`), producing
  `delete record missing primary-key column "id"` for tables whose PK is not
  `id` (e.g. `session` keyed by `session_id`). With this fix the CDC record
  carries `{"session_id":"..."}` and the sink DELETE resolves the correct
  column. Composite primary keys are now also supported on the CDC path.
- **kafka source Debezium parser no longer overwrites `Metadata.Key` with
  `source.event_id`.** The Debezium envelope carries a dedup-only `event_id`
  in `source`, and beta.12 mistakenly promoted it to `Metadata.Key`,
  clobbering the per-table PK JSON object that travels in the Kafka message
  key. The per-table PK is now correctly recovered from the Kafka message
  key (set by the sink from `rec.Metadata.Key`), so
  `pk_columns_from_metadata` works end-to-end through the Debezium envelope
  path. This was the same root cause as the `missing primary-key column`
  DELETE failures on kafka → clickhouse.

### Tests

- `TestMetadataKeyJSONMulti` (single/composite PK, missing/nil PK, no cols).
- `TestPkColumnNames` (canal schema.Table PK index → name resolution).
- `TestMysqlCDCHandlerFillsMetadataKey` (regression guard for all ops).
- `TestKafkaHandlerEnvelopeParsesDebeziumStyle` updated to assert the
  per-table PK JSON is recovered from the Kafka message key (not event_id).
- `go test ./internal/etl/...` pass; `go vet` clean.

### Evidence

- `bash hack/check-release-assets.sh` passed.
- Container-level DELETE-through-kafka e2e pending a clean image build
  (host disk pressure); the fix is validated via unit tests covering the
  full chain: mysql_cdc fills Metadata.Key → kafka sink serializes it as
  msg.Key → kafka source restores it → clickhouse sink pk_columns_from_metadata
  resolves the correct DELETE column.

### Residuals

- BUG-1 (mysql_batch string-PK cursor) still queued.
- Host disk/IO pressure prevented a fresh container image build this round;
  rebuild with `docker build` once the host recovers.

## [v0.2.12-beta.14] — 2026-08-12 — SQLite read/write split + default retention (BUG-3)

### Fixed (storage contention)

- **SQLite storage backend now uses a separate read connection pool**, so
  checkpoint saves (short writes on the hot path) no longer queue behind
  long SELECT queries (`ListPipelines`, `ListAudit`, health/metrics). SQLite
  WAL mode allows concurrent readers that never block the single writer;
  the backend now opens a 1-connection writer pool plus a 4-connection
  reader pool and routes all `query`/`queryRow` through the reader.
  Previously `MaxOpenConns(1)` serialized every storage call (checkpoint,
  DLQ, audit, spec, API queries) onto one connection, so any slow query
  could push a checkpoint save past its 30s commit deadline and block the
  pipeline until restart (BUG-3). MySQL/PostgreSQL backends (already
  `MaxOpenConns(20)`) are unaffected.
- **docker-compose now ships default `ETL_AUDIT_TTL=720h` (30d) and
  `ETL_RUN_HISTORY_TTL=168h` (7d).** The janitor was default-disabled
  (TTL=0), so audit_logs / run_history grew unbounded and ballooned the
  control-plane sqlite until checkpoint contention became chronic. The new
  defaults keep the db bounded on fresh deployments.

### Docs

- Production checklist (`docs/quickstart.zh.md`) now warns that multi-
  streaming-pipeline or slow-disk deployments should use the MySQL or
  PostgreSQL control-plane backend rather than SQLite, citing BUG-3.

### Tests

- `TestStoreReadDBRoutesReads`, `TestStoreExecUsesWriteConn`: verify SELECT
  routes to readDB and writes always use the writer.
- `go test ./internal/etl/...` pass (incl. full sqlstore/sqlite suites).

### Evidence

- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (storage path
  regression with the new split).
- `bash hack/check-release-assets.sh` passed.

### Residuals

- BUG-1 (mysql_batch string-PK cursor) still queued.
- Slow-disk pressure-test (simulating the user's 688MB db + load 13) is
  not reproduced in CI; the fix is validated via unit tests of the routing
  logic and the rationale that WAL readers do not block the writer.

## [v0.2.12-beta.13] — 2026-08-12 — CDC binlog-purge recovery + ClickHouse Date/YEAR fixes

### Added (CDC robustness)

- **mysql_cdc / mysql_snapshot_cdc now detect MySQL binlog-purge (ERROR 1236)
  and recover per a configurable policy instead of looping forever.** When the
  checkpointed binlog file no longer exists on the server (purged by
  `binlog_expire_logs_seconds`, `PURGE BINARY LOGS`, or `RESET MASTER`), the
  canal reconnect loop previously retried the same stale position forever
  (`Read error (x13): canal disconnected: ERROR 1236 ...`). New
  `cdc_on_binlog_purged` source config key:
  - `fail` (default, fail-closed): stops the pipeline and surfaces the
    `ErrBinlogPurged` sentinel error for manual checkpoint reset — no silent
    data loss.
  - `resume_from_current`: advances the CDC resume position to the current
    MySQL master position and continues. **All changes between the stale
    checkpoint and now are dropped** (explicit RPO loss).
  - `resnapshot` (`mysql_snapshot_cdc` only): falls back to the snapshot phase
    from the last per-table cursors and re-enters CDC at the new handoff.
  Detection covers both the typed `*mysql.MyError{Code:1236}` and the
  user-visible text variants ("Could not find first log file name in binary
  log index", "Client requested source to start replication from position >
  file size").

### Fixed (ClickHouse type handling)

- **`Date` columns** now accept RFC3339 / datetime source values
  (`"2020-01-01T00:00:00+08:00"`) by truncating to the calendar date, instead
  of failing with `parsing time "..." extra text: "T00:00:00+08:00"`. Source
  pipelines that round-trip MySQL `DATE` through kafka envelopes serialize it
  as RFC3339, which the clickhouse-go driver previously rejected for a `Date`
  column. Empty strings map to NULL (Nullable) or epoch day.
- **MySQL `YEAR` columns** now map to `UInt16` (ClickHouse) / `SMALLINT`
  (MySQL/Postgres/Doris) instead of `DateTime64`. A `YEAR` value like `2026`
  is not a parseable datetime, so the previous mapping crashed writes with
  `converting float64 to Datetime64 is unsupported`.

### Tests

- `TestIsBinlogPurgedError`, `TestParseBinlogPurgedPolicy`,
  `TestBinlogPurgedRecoveryResumeFromCurrent`, `TestBinlogPurgedRecoveryFail`,
  `TestErrBinlogPurgedIsSentinel`.
- `TestConvertClickHouseValueDateColumn` (RFC3339/plain/space-sep/empty/junk).
- `TestConvertClickHouseValueEdgeTypes` (IPv4/IPv6/FixedString/Enum/LowCardinality).
- `TestMapSourceTypeYear` (year/year(4) for all dialects).
- `go test ./internal/etl/...` pass; `go vet` clean.

### Evidence

- Container-level binlog-purge e2e (`hack/e2e-binlog-purged.sh`): ran
  mysql_snapshot_cdc to a real checkpoint (`mysql-bin.000001:1131`), stopped
  it, ran `RESET MASTER` on the source, restarted; the `fail` policy detected
  ERROR 1236 and stopped the pipeline with the sentinel error on the FIRST
  retry (x1, not the previous x13 infinite loop).
- Container-level snapshot_cdc -> Redpanda -> ClickHouse with YEAR/TIME/Date/
  datetime/decimal/tinyint(1) source columns: all auto-created correctly
  (`birth_year UInt16`, `work_time String`, `date_end Date`, `created_at
  DateTime64(3)`, `score Decimal(18,2)`, `active UInt8`), 3 rows written with
  zero failures/DLQ.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression).
- `bash hack/check-release-assets.sh` passed.

### Residuals

- BUG-3 (sqlite `MaxOpenConns(1)` checkpoint contention) still queued; the
  binlog-purge recovery reduces the blast radius of the checkpoint-blocked
  condition but does not fix the underlying single-connection bottleneck.
- BUG-1 (mysql_batch string-PK cursor) still queued.

## [v0.2.12-beta.12] — 2026-08-11 — Kafka sink emits Debezium-style envelopes

### Changed (envelope format)

- **The kafka sink now writes Debezium-style envelopes** instead of the legacy
  `{event_id,op,table,key,data,timestamp,column_types}` shape. This unifies
  the CDC contract so downstream consumers can use the existing
  `debezium_cdc` transform or any standard Debezium client, and the real
  source schema flows through via Connect schema fields. New envelope:
  - `payload.before` / `payload.after` (row images; DELETE carries `before`)
  - `payload.source` (db/table/ts_ms/event_id/binlog file+pos/offset)
  - `payload.op` (`c`=insert, `u`=update, `d`=delete)
  - `schema.fields[after].fields` carry each column's raw MySQL COLUMN_TYPE
    (e.g. `varchar(32)`, `datetime`, `decimal(10,2)`), which the kafka source
    restores into `Metadata.ColumnTypes` and sinks map via `MapSourceType`.
- **The kafka source parses the new Debezium envelope** (restoring op, before,
  after, source db/table/binlog, and column types from schema) and still
  accepts the legacy OpenETL envelope as a fallback, so staged rollouts work.
- `mysql_snapshot_cdc` snapshot phase attaches `Metadata.ColumnTypes` per table
  (queried once from `information_schema.columns`), so the CDC → kafka hop now
  carries the real source schema end to end.

### Fixed

- `InferFromValues` inspects ALL samples (not just the first): any non-empty
  sample disproving a numeric/temporal hint downgrades the column to String,
  so a `work_time` column carrying `""` on some rows and `"[1,2,3]"` on others
  builds String instead of DateTime64.

### Tests

- Extended `TestKafkaSinkWriteSendsEnvelopeAndRecordsMetrics`: asserts the
  Debezium payload (op=after=source.event_id=ts_ms) and schema after.fields
  carry the MySQL column types.
- New `TestKafkaHandlerEnvelopeParsesDebeziumStyle`: op/db/table/binlog and
  column types recovered from schema; legacy envelope still parsed.
- Extended `TestInferFromValues` (multi-sample hint safety).
- `go test ./internal/etl/...` pass; `go vet` clean.

### Evidence

- Container-level two-stage `mysql:8.0 snapshot_cdc -> Redpanda -> ClickHouse
  24.3`: source `staff(work_time varchar(32))` carrying `""`, `"[1,2,3]"` and a
  real time range; kafka message verified to be the Debezium shape; auto-created
  ClickHouse table `work_time String, amount Decimal(18,2), created_at
  DateTime64(3), id Int32, name String` (all from source schema, not value
  inference); 3 rows write cleanly, zero failed/DLQ.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression).
- `bash hack/check-release-assets.sh` passed.

### Residuals

- `mysql_batch` string-PK cursor (BUG-1) unrelated.

## [v0.2.12-beta.11] — 2026-08-10 — Propagate source schema through kafka; string-safe multi-sample inference

### Added (root-cause fix for kafka -> clickhouse type errors)

- **Source column types now flow through the kafka hop.** Previously a two-stage pipeline (`mysql snapshot_cdc -> kafka -> clickhouse`) lost the real source schema at the kafka boundary: the snapshot phase did not attach column types to records, and the kafka envelope only serialized row values. Downstream sinks then guessed types from sample values and mis-built columns (e.g. a `varchar` `work_time` carrying `[1,2,3]` or `""` became `DateTime64(3)` and every write failed). Now:
  - `mysql_snapshot_cdc` snapshot phase queries `information_schema.columns` once per table and attaches `COLUMN_TYPE` for every column to each record's `Metadata.ColumnTypes` (the CDC phase already did this via canal `RawType`).
  - The kafka envelope carries a new `column_types` field (`map[string]string`); the kafka sink serializes it and the kafka source restores it into `Metadata.ColumnTypes`.
  - Sinks that honor `Metadata.ColumnTypes` (clickhouse auto-create/schema-drift, doris, mysql, postgresql) now receive the real source schema end to end, so a `varchar`/`json`/`text` source column is built as String instead of being guessed from values.
  - Backward incompatibility (per request): the envelope format changed; old envelopes without `column_types` still parse (the field is optional), but producers and consumers should be upgraded together.

### Fixed

- **`InferFromValues` now inspects all samples, not just the first.** A single non-empty sample that disproves a numeric/temporal name hint (e.g. `work_time` carries `""` on some rows but `"[1,2,3]"` on others) now downgrades the whole column to String. Previously only the first sample decided the type, so an empty first row built `DateTime64(3)` and every subsequent `[1,2,3]` row failed. This is the value-inference safety net beneath the schema-propagation fix above.

### Tests

- Extended `TestKafkaSinkWriteSendsEnvelopeAndRecordsMetrics`: record `ColumnTypes` round-trips through the kafka envelope.
- Extended `TestKafkaHandlerEnvelopeRestoresCDCSemantics`: `column_types` in the envelope is restored into `Metadata.ColumnTypes`.
- Extended `TestInferFromValues`: multi-sample hint safety (empty + junk -> String, empty + real timestamp -> DateTime, all-numeric -> Decimal).
- `go test ./internal/etl/...` pass; `go vet` clean.

### Evidence

- Container-level two-stage pipeline (mysql:8.0 `snapshot_cdc` -> Redpanda -> ClickHouse 24.3): source `staff(work_time varchar(32))` carrying `""`, `"[1,2,3]"` and a real time range; kafka message verified to carry `column_types:{work_time:"varchar(32)",...}`; auto-created ClickHouse table is `work_time String, amount Decimal(18,2), created_at DateTime64(3), id Int32, name String`; all 3 rows write cleanly (empty created_at -> epoch), zero failed/DLQ.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression).

### Residuals

- `mysql_batch` string-PK cursor does not advance (BUG-1 in roadmap); unrelated to this fix.

## [v0.2.12-beta.10] — 2026-08-09 — ClickHouse string-safe temporal inference; empty-string DateTime coercion

### Fixed

- **Auto-create no longer builds DateTime columns for non-timestamp text**. Temporal column-name hints (`_at`/`_time`/`date`/`timestamp`/…) were applied to any string value, so a `work_time` column carrying `""`, `"[1,2,3]"` or other non-date text was built as `DateTime64(3)` and every write failed with `parsing time "[1,2,3]" as "2006-01-02 15:04:05…`: cannot parse`. `InferFromValue` now applies temporal hints only when the string parses as a timestamp (empty strings keep the hint, empty rows coerce at write time); hex/array/junk text falls back to String. Same rule as the numeric hint fix in beta.9, applied to `_at`/`_time`/`date`/`timestamp` families. Protects Kafka/envelope pipelines that carry no ColumnTypes.
- **Empty-string writes to existing DateTime/DateTime64 columns no longer abort the batch**. `convertClickHouseValue` now maps empty/blank strings to `NULL` for `Nullable(DateTime*)` and to epoch `1970-01-01 00:00:00 UTC` for non-nullable `DateTime`/`DateTime64`, mirroring the numeric empty-string→0 rule. Non-empty unparseable strings (e.g. `"[1,2,3]"`) stay as-is so the driver fails loudly and the row lands in the DLQ (no silent data loss).
- Fixed a fragile hardcoded assertion in `TestConnectorEvidenceManifestLoadsAndCoversProductionConnectors` (manifest record count is now compared against the live production connector set instead of a hardcoded 14).

### Tests

- New `TestInferFromValueTemporalHintRequiresParseableString` (typing): work_time `""` → DateTime64(3), `"[1,2,3]"`/`"hello"` → String, parseable timestamps keep the hint, across ClickHouse/MySQL dialects.
- New `TestConvertClickHouseValueEmptyStringToDateTime` (sink): empty/blank → epoch for DateTime/DateTime64, → nil for Nullable(DateTime*), parseable strings still parse, junk text stays as-is.
- `go test ./internal/etl/...` pass; `go vet ./internal/etl/sink/...` clean.

### Evidence

- Container-level (mysql:8.0 → ClickHouse 24.3, dev image): source `staff(work_time varchar)` carrying `''`, `'[1,2,3]'` and a real time string → auto-created `work_time String` + `created_at DateTime64(3)`; all 3 rows write cleanly (empty created_at → epoch), zero failed/DLQ.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression).

## [v0.2.12-beta.9] — 2026-08-09 — ClickHouse auto-create honors source metainfo; string-safe numeric type hints

### Fixed

- **Auto-created ClickHouse tables now prefer the real source schema**: the clickhouse sink built DDL purely from sample values + column-name heuristics (`*_id` suffix → Int64), so a MySQL `varchar` `request_id` carrying hex ids produced an Int64 column and every write failed with `converting string to Int64 is unsupported`. `inferClickHouseType` now takes the source-declared type (`Metadata.ColumnTypes`) first and falls back to value/name inference only when absent/unmapped. `mysql_batch` attaches driver-reported column types to every record (zero extra queries) and `mysql_cdc` attaches canal `RawType` (+ `unsigned` qualifier), so the previously Debezium-only metainfo path now covers the native MySQL sources end to end.
- **String values no longer force numeric columns via name hints**: `InferFromValue` numeric DDL hints (`id`/`*_id`/`is_*`/`deleted`/flags/amount…) now apply only when the string parses as a number; hex/uuid text falls back to the dialect string type. Empty strings keep the hint (coerced to 0 at write time). This also protects Kafka/envelope pipelines that carry no ColumnTypes at all.
- New tests: `TestInferFromValueNumericHintRequiresParseableString` (typing), `TestInferClickHouseTypeDeclaredPriority` (sink).

### Evidence

- `go test ./internal/etl/...` pass; `go vet` clean.
- Container-level (mysql:8.0 → ClickHouse 24.3, dev image): auto-created table has `request_id String`, `amount Decimal(18, 2)`, `created_at DateTime64(3)`, `user_id Int32`, `ORDER BY (request_id)`; two rows with hex `request_id` write cleanly, zero failed/DLQ.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression).

### Residuals (bounded, not in scope)

- `mysql_batch` string-PK cursor does not advance (`updateLastID` is numeric-only); varchar primary keys cause an endless re-read loop. Tracked as BUG-1 in the roadmap; needs an any-typed cursor + checkpoint format change.

## [v0.2.12-beta.8] — 2026-08-09 — ClickHouse numeric columns coerce empty-string source values

### Fixed

- **ClickHouse sink no longer aborts whole batches on empty-string values**: MySQL/CDC sources often carry `''` in varchar columns mapped onto existing numeric ClickHouse columns. The native driver's `AppendRow` failed with `converting string to Int64 is unsupported`, failing the ENTIRE batch; single-row isolation recovered only the rows without empty strings and the rest went to the DLQ. `convertClickHouseValue` now coerces blank strings to numeric zero for Int/UInt/Float/Decimal target types (shared by native and HTTP write paths). Non-numeric garbage strings still fail loudly at `AppendRow` and land in the DLQ — no silent data coercion.
- New unit test `TestConvertClickHouseValueEmptyStringToNumeric` (empty/blank -> 0 for Int64/UInt64/Nullable/LowCardinality/Float64/Decimal; garbage stays a string; normal parses unchanged).

### Evidence

- `go test ./internal/etl/sink/` pass; `go vet` clean.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS (regression on rebuilt image).

### Residuals (bounded, not in scope)

- Empty-string -> 0 is the at-least-once sync semantic; users requiring explicit NULL semantics should add a `type_convert`/`validate` transform before the sink.

## [v0.2.12-beta.7] — 2026-08-09 — ClickHouse sink multi-table fan-out (`table_template` + `pk_columns_from_metadata`)

### Added

- **ClickHouse sink multi-table fan-out**: the `clickhouse` sink now supports `table_template` (e.g. `ods_{table}`, with `{db}` placeholder) and `pk_columns_from_metadata`. A single sink can route a multi-table Kafka envelope stream (one topic, many tables) into per-table ClickHouse targets — the same capability the Doris sink already had:
  - `table_template` substitutes `{table}`/`{db}` from each record's envelope metadata; a template referencing missing metadata is a configuration error instead of a silently malformed table name.
  - `pk_columns_from_metadata` derives per-table primary-key columns from the JSON-object `Metadata.Key`; auto-created tables get heterogeneous `ORDER BY` keys (e.g. `ods_orders` ORDER BY order_id, `ods_users` ORDER BY user_no) on `ReplacingMergeTree(_version)`.
  - Batch compaction, auto-create ORDER BY, UPDATE routing and DELETE conditions all use the per-table key; a key-set change within one batch for the same table is a write error (no silent key mixing).
  - Legacy single-table behavior (static `table`/`pk_columns`/metadata fallback) is unchanged when the new fields are absent.
- Shared metadata-key parsing extracted to `internal/etl/sink/metadata_pk.go` (used by both Doris and ClickHouse sinks; Doris behavior unchanged).
- New unit tests `internal/etl/sink/clickhouse_table_template_test.go`: resolve static/template/error paths, config parsing, per-table PK derivation, key-change rejection, missing-key rejection, per-table compaction.
- New end-to-end `hack/e2e-kafka-multitable-clickhouse.sh`: Kafka envelope multi-table → ClickHouse fan-out, heterogeneous auto-create DDL, update absorption via ReplacingMergeTree, delete mutation, schema drift add_columns, checkpoint reset replay absorption (uniqExact stable after replay).
- New spec example `testdata/pipes-kafka-ch-multitable/kafka-multitable-to-clickhouse.yaml`.
- `docs/etl-config-schema.md` documents `table_template`/`pk_columns_from_metadata` for the ClickHouse sink.
- `docs/myduckserver-verification.zh.md`: reproducible evidence for the MySQL → MyDuckServer integration assessment (three OpenETL channels currently unusable, engine-level capability baseline).

### Evidence

- `go test ./internal/etl/sink/` (incl. new tests) and `go test ./internal/etl/...` pass; `go vet ./internal/etl/...` clean.
- `bash hack/e2e-kafka-multitable-clickhouse.sh` exit 0 PASS: ods_orders/ods_users fan-out, heterogeneous ORDER BY DDL, upsert absorption (FINAL), mid-stream add-column, DELETE mutation, checkpoint reset replay without duplicate inflation.
- `bash hack/check-release-assets.sh` passed.

### Residuals (bounded, not in scope)

- Kafka source still starts at `OffsetNewest` unless `initial_offset: oldest` is set — new consumer groups skip pre-existing messages by default (documented in the new e2e spec; changing the default would be a separate item).
- ClickHouse multi-table routing is e2e-covered on the native protocol; the HTTP write path shares the same routing (unit-level) but was not re-certified this round.

## [v0.2.12-beta.6] — 2026-08-08 — mysql_snapshot_cdc emits JSON primary-key, enabling kafka→doris/es auto PK detection

### Fixed

- **mysql_snapshot_cdc no longer emits an empty `Metadata.Key` (important)**: previously neither the snapshot nor the CDC phase populated `Metadata.Key`, so after a Kafka relay the downstream doris/elasticsearch sink with `pk_columns_from_metadata` received an empty string and failed with `requires Metadata.Key to be a non-empty JSON object`. Fixed by a new `metadataKeyJSON` helper that builds a JSON object from the primary-key column name and value (e.g. `{"id":123}` / `{"audit_log_id":99}`). The snapshot path uses the resolved `rpk.column`; the CDC path looks up `resolvedPKs[table]` first, then falls back to canal's `e.Table.PKColumns` (covering tables skipped during snapshot but still streamed via CDC). insert/update use the after-image, delete uses the deleted row — all carry the PK. This makes the "native source → kafka → native sink" auto-PK path work end to end without a static `pk_columns` config.

### Verification Boundary

- `go test -race -count=1 ./internal/etl/...` passes all packages.
- New unit tests: `TestMetadataKeyJSON` covers int/string/bigint unsigned/empty-column/missing-value/nil-value cases; `TestDorisMetadataKeyColumnsFromSnapshotCDCSource` verifies the doris sink derives `[address_id]` from `{"address_id":12345}`.
- End-to-end proof: after `mysql_snapshot_cdc → kafka → kafka(envelope)`, the captured Kafka message partition key and envelope `key` field are both `{"id":1}` (empty before the fix), exactly the format doris sink `pk_columns_from_metadata` consumes.
- New `hack/e2e-snapshot-cdc-kafka-doris.sh` script (could not pass locally due to an environmental Doris BE black-list failure; script logic mirrors `e2e-doris.sh` and validates snapshot dump 5 rows + auto-create `UNIQUE KEY(id)` + CDC upsert when BE is healthy).
- 13-script / 14-record connector certification suite re-run at this release commit; see `docs/connector-certification.md`.

## [v0.2.12-beta.5] — 2026-08-08 — mysql_snapshot_cdc unsigned PK classification fix + Kafka brokers parsing hardening

### Fixed

- **mysql_snapshot_cdc misclassified unsigned integer primary keys (critical)**: `pkKindForType` stripped the column length but not the `unsigned`/`zerofill` suffix, so `bigint unsigned`, `int unsigned` and other display-width-less integer PKs fell through to `pkKindOrdered` (string cursor). Consequences: the snapshot paged with a string cursor (`WHERE pk > '99'`), which misses/replays rows across pages because `'100' < '99'` as strings, and that path disables MOD sharding so multi-million-row tables ran single-threaded; repeated full rescans stacked duplicates into the target topic. Fixed by also trimming the qualifier after the length so `bigint unsigned` → `bigint` → numeric cursor; added a checkpoint migration bridge that back-fills integer-valued string cursors (e.g. `"99"`) from legacy `last_strs` into `last_ids` so the snapshot resumes instead of replaying after the fix.
- **Kafka brokers config parsing hardening**: `stringSliceField` (preflight) and `readStringSlice` (runtime) only decoded JSON array text on the string-scalar branch and left two shapes unhandled — a slice whose element is itself JSON array text (e.g. `[]interface{}{"[\"redpanda:9092\"]"}`) and a double-wrapped JSON string — so sarama dialled the literal `["redpanda:9092"]` as a single broker address and failed with `missing port in address`. Fixed by a recursive flatten helper covering plain addresses, JSON arrays, and JSON-string wrapping; the preflight path keeps empty elements so "empty partition field" / "empty column name" diagnostics still fire.

### Verification Boundary

- `go vet ./internal/etl/...` clean; `go test -race -count=1 ./internal/etl/...` passes all 24 packages.
- New unit tests: `TestPKKindForType` covers width-less unsigned integer types; `TestMigrateStringCursorsToNumeric` covers the checkpoint bridge; `TestStringSliceFieldFlattensNestedJSON`, `TestSourceConfigStringSliceNestedJSON`, `TestFlattenBrokerListText` cover broker parsing.
- `CONTAINER_CLI=podman bash hack/e2e-snapshot-cdc-heteropk.sh` extended with an `audit_id BIGINT UNSIGNED` table (ids 100/101 force three-digit cursor advance that the legacy string path breaks on); the fixed image writes all 16 records (records_written=16) while the buggy image times out (got=0).
- 13-script / 14-record connector certification suite re-run at this release commit; see `docs/connector-certification.md`.

## [v0.2.12-beta.4] — 2026-08-08 — Checkpoint restore fail-closed + connector certification evidence gate (beta)

### Added

- **Connector certification evidence gate**: a new evidence freshness manifest
  (`internal/etl/server/evidence/connector-evidence.json`) binds every
  production source/sink record to a certified commit/image, dependency set,
  execution window, expiry, and named cases; the descriptor readiness gate
  exposes the same metadata. `hack/check-connector-evidence.sh -strict` fails
  on unverified/expired records and on any runtime, connector, script, or
  workflow change after the certified revision. The gate is wired into `main`
  pushes and both release workflows, so release tags must be bound to a
  certified revision (or a descendant updating only the evidence manifest and
  certification docs).
- **Certification reproducibility hardening**: connector e2e fixtures are
  isolated per script, reruns are deterministic, evidence is bound to source
  ancestry, and 14 production records are recorded with verified evidence.
- **Production readiness audit doc**: `docs/PRODUCTION-READINESS-AUDIT-2026-07-26.zh.md`
  captures the checkpoint/DLQ/UI/certification audit findings.

### Fixed

- **Checkpoint restore fail-closed (PR-2.4.1)**: checkpoint-store load errors,
  malformed JSON, unknown envelope versions, and envelopes without a source
  position fail linear/DAG startup as a visible `failed` pipeline; the source
  is never opened with an empty position. Valid legacy positions keep working.
- **Checkpoint commit ordering (PR-2.4.2)**: `CheckpointForRecord` no longer
  triggers Kafka MarkOffset/Commit or PostgreSQL committedLsn/standby ack
  side effects; external acknowledgements happen only after the durable Save;
  an external-ack failure blocks later checkpoints and fails the pipeline
  (safe replay); Kafka auto-commit is off; PG keepalives no longer report
  read-ahead progress as durable.
- **Snapshot cursors bound to durable batches (PR-2.4.3)**: mysql_snapshot_cdc
  no longer advances a lossy source cursor before the checkpoint is durable;
  linear/DAG pipelines checkpoint complete source batches, numeric/string
  cursors and the snapshot→CDC handoff agree after Save; missing/invalid
  cursors, missing handoff, and closed channels fail closed.
- **Source position validation before startup (PR-2.4.4)**: semantically
  corrupt positions (missing fields, negative offset/page/cursor, topic/source
  mismatch, invalid LSN/phase) fail closed before `Source.Open`; API/health
  expose stable `last_error_code`/`last_error_remediation`; the WebUI pipeline
  detail/issues panel shows checkpoint remediation with a safe retry entry
  (reset is not the default fix).
- **Doris/Kafka preflight and runtime contract**: Doris `table_template` no
  longer triggers a false missing-static-table error. With
  `pk_columns_from_metadata: true`, Doris derives composite keys from
  JSON-object Kafka envelope keys for compaction, upsert, DELETE, and
  auto-create DDL; scalar keys fail with actionable remediation. A
  `debezium_cdc` transform alone no longer bypasses the stable-key check.
- **Kafka broker array compatibility**: source/sink runtime, connection
  context, and preflight now parse JSON-string arrays such as
  `"[\"broker:9092\"]"`, while preserving YAML arrays, ordinary single-string
  values, and IPv6 brokers.
- **Lookup excludes DLQ records**: lookup/enricher batch output no longer
  re-mixes already-DLQed records into later batches (avoids replay
  duplicates).
- **UI error contract reconciliation**: pipeline create/config failures use
  structured error codes + remediation, `dag_validation` emits consistent
  error paths, and the WebUI shows actionable fix suggestions.
- **Preflight multi-table schema boundaries**: schema checks for multi-table
  mapping/wide-table scenarios are explicit (`pipelines_preflight_test.go`).
- **Connector descriptors derived from schema**: descriptor and schema share
  one source of truth to avoid drift
  (`ConnectorDescriptorConfigContractMatchesSchemaExactly`).

### Verification Boundary

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` — passed
- `go test -race -count=1 ./internal/etl/... ./internal/logic/...` (24 packages) — passed
- `bash ./hack/check-release-assets.sh` — passed
- `bash ./hack/check-connector-evidence.sh -strict -commit <release commit>` — passed (fresh certification window in `docs/connector-certification.md`)
- Certification suite re-run at the release commit: 13 scripts / 14 production records passed

## [v0.2.12-beta.1] — 2026-08-06 — Lightweight DWH scenario + Kafka CDC relay link (beta)

First beta targeting the "lightweight data warehouse" scenario. Adds the
minimal MySQL → OpenETL-Go → Doris topology plus batch spec generators, and
fills the three engine gaps needed to relay CDC over Kafka without losing
INSERT/UPDATE/DELETE semantics. This is scenario work and is **not** bound to a
`PR-*` gate in `docs/ROADMAP.zh.md`; the Kafka relay link has unit and
e2e evidence but not yet certification-grade crash/replay reconciliation, so
it ships as beta.

### Added

- **Lightweight DWH orchestration & tooling**
  - `docker-compose.lightweight-dwh.yml` + `docs/lightweight-dwh.md`: minimal
    two-component topology (OpenETL-Go + Doris, no Kafka / MinIO / Airflow /
    standalone BI), with deploy, target-DB, spec, and common-adjustment notes
    (remote source, multiple source DBs, fragmented primary keys) plus an
    optional Kafka relay section.
  - `hack/gen-doris-specs-by-table.sh`: for DBs with highly fragmented PKs,
    generates one `mysql_batch → doris` spec per table (query-only, no binlog,
    cron staggered per table).
  - `hack/gen-doris-specs-grouped.sh`: same scenario but groups tables by real
    PK into `mysql_snapshot_cdc → doris` specs, collapsing hundreds of tables to
    "number of distinct PK shapes" specs.
- **Kafka CDC relay link (mysql_cdc → kafka → mysql/doris)**
  - `kafka` sink: new `topic_template` (e.g. `cdc-{db}-{table}`) routes each
    record to a per-source-table topic instead of one static topic.
  - `kafka` source: new `format: envelope` parses OpenETL's own envelope
    (`{event_id,op,table,key,data,timestamp}`) and restores
    INSERT/UPDATE/DELETE so the relayed chain behaves like a direct CDC
    consumer (Doris / MySQL upsert+delete).
  - `mysql_batch` source: now emits `Metadata.Database` so downstream
    (`topic_template={db}-{table}`, table_mapping routing, audit) gets the
    source DB name.

### Semantic boundaries (Kafka relay link)

- **The envelope carries `Data` (after-image) only, not `Before` (pre-image).**
  MySQL CDC update/delete therefore have only the after-image after relay;
  downstream transforms/sinks that depend on `Before` (e.g. compact back-fill
  from pre-image) are unsupported across a Kafka relay. Doris / MySQL
  upsert+delete use the primary-key row in `Data` and are unaffected.
- **`topic_template` mode skips the sink's topic validation/auto-create**, relying
  on broker-side `auto.create.topics.enable=true` (Redpanda default) or
  pre-created topics; if the template references `{db}`/`{table}` but the record
  lacks that metadata, `Write` returns a hard error rather than silently
  falling back to the static topic.
- Default remains **checkpointed at-least-once**; replay boundaries of the
  relayed chain match a direct CDC link.

### Robustness fixes (new code this round)

- `kafka` sink `topic_template`: a placeholder referencing `{db}`/`{table}`
  with missing metadata now returns a hard error (previously it silently fell
  back to the static topic, mixing unrelated tables into one destination);
  `Open` emits a warning when it skips topic validation, prompting broker
  auto-create or topic pre-creation.

### Verification (local closeout)

- `go vet ./internal/etl/...` — passed
- `go test ./internal/etl/source/ ./internal/etl/sink/ -count=1` (with `-race`) — passed
- Unit: `TestKafkaSinkTopicTemplateRoutesByMetadata`,
  `TestKafkaSinkTopicTemplateEmptyResolutionErrors`,
  `TestKafkaHandlerEnvelopeRestoresCDCSemantics`,
  `TestKafkaHandlerEnvelopeMalformedFallsBackToValue`,
  `TestMySQLBatchReaderFillsDatabaseMetadata` — passed
- `hack/e2e-cdc-kafka-relay.sh`: MySQL CDC → Kafka(topic_template) →
  Kafka(envelope) → MySQL, verifying INSERT/UPDATE/DELETE reach the target
  consistently with the source — passed (Redpanda + MySQL containers, live run)

### Out of scope / residual boundaries

- The Kafka relay link has **no certification-grade crash/replay
  reconciliation** yet (e.g. SIGKILL mid-producer, checkpoint-reset replay,
  consumer-group rebalance); this round covers only the happy-path
  INSERT/UPDATE/DELETE semantic restoration. Full certification is a follow-up.
- `mysql_batch.Database` e2e coverage is provided by a unit test (sqlmock); the
  lightweight-DWH `mysql_batch → doris` path has no live Doris e2e (requires an
  external Doris image).
- This work is **not bound to a `PR-*` gate** in `docs/ROADMAP.zh.md`; it is
  scenario delivery. Promoting it to a certified path requires a roadmap
  increment plus crash/replay evidence.
- Distributed (master-worker) remains beta / production-candidate; MaxCompute
  writer still unimplemented.

## [v0.2.11] — 2026-08-04 — Standalone production-ready release (control plane / reliability closeout)

This is the first non-beta release. It promotes the `v0.2.11-beta.*` control-plane,
reliability, backup/restore, path-contract, and operations work to a **standalone
production-ready** release. Distributed (master-worker) mode remains
**beta / production-candidate** and is gated by `PR-D1`; experimental connectors
(MaxCompute writer) remain unimplemented.

### Production-ready scope (standalone)

- **PR-0 control-plane persistence & security defaults** (delivered): API/memory/DB
  consistency, encrypted spec restart/rollback, atomic current/version/checkpoint
  boundaries, scheduler prepare/commit compensation, production fail-closed profile,
  CORS / trusted-proxy / security headers, two-port TLS topology.
- **PR-1 maintainability & security** (delivered, incl. 1.3): connection/settings
  secret envelope, migration conformance, backup/restore/upgrade/rollback runbooks,
  retention janitor (DLQ/audit/run/task) with hard caps, health status, failure alerts.
- **PR-2 data consistency** (delivered): two forced main paths certified against
  crash / checkpoint-reset / sink-outage / DLQ-replay with `silent_loss=0`:
  - `mysql_cdc__mysql_upsert` — MySQL CDC → MySQL upsert (stable PK absorbs replay).
  - `mysql_snap_cdc__ch_rmt` — MySQL snapshot+CDC → ClickHouse ReplacingMergeTree
    (`pk_columns` + `_version`; `FINAL`/materialized for current state).
- **P5 operations & release gates** (delivered): `/api/v2/health` business health,
  CI production gate, `docs/ops-runbook.md`, `docs/release-checklist.md`,
  `docs/resource-baseline.md`.

### Semantics (unchanged)

- Default remains **checkpointed at-least-once**; a crash after sink acknowledgement
  and before checkpoint commit may replay the last batch — absorb via business keys /
  upsert / RMT / explicit deduplicate.
- PostgreSQL CDC `on_truncate` defaults to `error`; multi-sink fanout and
  CDC → file/S3 stay blocked unless `allow_unsafe`.
- Source binlog and sink are not in a distributed transaction; non-atomic fanout is
  documented as a residual boundary.

### Out of scope / residual boundaries (not production)

- **Distributed (master-worker) mode: beta / production-candidate.** Authenticated
  worker HTTP client, task generation/attempt/lease CAS ownership, stale-owner 409
  fencing, and bounded requeue are delivered (`PR-D1`), but multi-master and
  cross-worker strong consistency are out of scope; `docker-compose.distributed.yml`
  requires `ETL_API_TOKEN`.
- **MaxCompute / ODPS**: registered for descriptor/config/schema/partition
  validation and preflight blocks writer-disabled pipelines; the SDK-backed batch
  writer, remote permission/table checks, DLQ/retry e2e, and production maturity
  are not implemented.
- **External storage-backend e2e** (MySQL/PostgreSQL backup/restore conformance):
  skipped without credentials; SQLite is certified by unit + script. Skipped
  external backends do not count as production certification for that backend.
- Distributed multi-master and cross-worker strong consistency remain out of scope.

### Validation (release closeout)

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...` — passed
- `go test -count=1 ./internal/etl/... ./internal/logic/...` — passed
- `go test ./internal/etl/telemetry ./internal/etl/alert -count=1` — passed
- `./hack/check-release-assets.sh` — passed
- `go build .` (pure Go, Lua included) — passed

### Evidence matrix

| Item | Result |
| --- | --- |
| Code gates (vet / unit / health / assets) | passed |
| PR-0 control-plane persistence & security defaults | delivered |
| PR-1 secret / migration / backup-restore / upgrade | delivered (incl. 1.3) |
| PR-2 path contracts (forced main paths) | delivered; e2e scripts referenced in `docs/path-contract.md` |
| SQLite backup/upgrade conformance | passed (unit + script) |
| MySQL/PostgreSQL storage/backup | skip without external env; not certified by skip |
| Distributed PR-D1 (auth/fencing/requeue) | delivered as beta; `e2e-distributed` covers fence/auth |

### Increments since v0.2.11-beta.4

- fix(ui): highlight only changed lines in pipeline version diff
- fix(docker): rebuild frontend and embed UI into image binary
- fix(ci): stage binary outside dockerignore for beta image publish

## [v0.2.11-beta.4] — 2026-07-26 — Production-ready control plane / reliability / distributed beta closeout

### Highlights

- **PR-0 / PR-1 control-plane security base**: encrypted spec restart/rollback, atomic current/version/checkpoint boundaries, scheduler prepare/commit compensation, production fail-closed profile, CORS/trusted-proxy/security headers, two-port TLS topology; UI API token stays page-memory only.
- **PR-1.3 backup/restore/upgrade/janitor**: control-plane JSON backup covers 11 object classes with reconcile; legacy SQLite forward upgrade fails closed; retention janitor (DLQ/audit/run/task) with hard caps, health status, and failure alerts.
- **PR-2 main-path failure reconciliation + path contract**: `docs/path-contract.md` + `GET /api/v2/paths/contracts`; forced paths `mysql_cdc__mysql_upsert` / `mysql_snap_cdc__ch_rmt` cover happy / crash / checkpoint reset / sink outage+DLQ replay (silent_loss=0).
- **P5 business health and release gates**: `/api/v2/health` business health, CI production gate, `docs/ops-runbook.md` / `docs/release-checklist.md` / `docs/resource-baseline.md`.
- **PR-D1 distributed worker auth & fencing (still beta)**: authenticated worker HTTP client, task generation/attempt/lease CAS ownership, stale-owner 409 fencing, bounded requeue; `docker-compose.distributed.yml` requires `ETL_API_TOKEN`.
- **Connector / transform increments**: dbt transform Phase 1 (postgres/duckdb); `rest_source` + SaaS template connectors; distinct/sort/cast/coalesce/limit/skip/sample; Kafka source fetch tuning; typed auto_create / soft-delete type fix; streaming placement scale-out.

### Semantics

- Default remains **checkpointed at-least-once**; crash may replay the last batch; absorb duplicates via business keys / upsert / RMT.
- PostgreSQL CDC `on_truncate` defaults to `error`; multi-sink fanout and CDC→file/S3 stay blocked unless `allow_unsafe`.
- Distributed remains **beta / non multi-master**; MaxCompute writer is still unimplemented.

### Validation (local closeout)

- `go vet ./internal/etl/... ./internal/logic/... ./internal/cmd/...`
- `go test -count=1 ./internal/etl/... ./internal/logic/...`
- `go test ./internal/etl/telemetry ./internal/etl/alert -count=1`
- `./hack/check-release-assets.sh`

### Evidence matrix

| Item | Result |
| --- | --- |
| Unit + package tests | passed |
| Release assets pin / secrets | passed |
| SQLite backup/upgrade e2e | historical evidence under PR-1.3 scripts |
| MySQL/Postgres storage/backup | skip without external env; not production-certified by skip |
| Path contract forced paths | PR-2 e2e script evidence |
| Distributed PR-D1 | beta; e2e-distributed covers fence/auth |

### Residual

- MaxCompute writer / remote permission / production maturity not implemented
- Distributed multi-master and cross-worker strong consistency out of scope
- External-backend e2e requires credentials for certification

## [v0.2.11-beta.2] — 2026-07-22 — UI prototype alignment and IA cleanup

### Highlights

- **Pipeline list**: full-width (no master-detail right pane); hash query filters (search/status/mode/tag/sort); selection toolbar for bulk start/stop; Start/Stop in row overflow; list actions right-aligned.
- **Create wizard**: full-page `#/pipelines/new` with 6-step rail, live summary, `?step=` + localStorage draft (skipped under e2e), confirm path to advanced designer.
- **DLQ closed loop**: three-column layout; pipeline picker with filter/backlog-only/sort; Replay confirm panel (target count, filter, sink idempotency, dry-run); Lucide actions + aria-labels.
- **Pipeline detail**: write-semantics + lifecycle cards; **Logs** tab (card surface, not terminal chrome); **Topology** read-only DAG (nodes/edges/config); schedule edit dialog from lifecycle; sole write path for topology is designer.
- **IA cleanup**: list no longer exposes composite DAG+Logs modal; connector catalog merges built-in matrix (cards/matrix toggle); schedule fleet page uses shared dialog; fewer duplicate “edit pipeline” entries.
- **AppShell**: topbar search, auto-refresh label, language toggle, reload-specs anchors for e2e; plugins under Extensions (myPlugins only for WASM).

### Validation

- `npm --prefix web run build`
- `./hack/e2e-ui.sh` → **108 passed, 0 failed** (prototype alignment)

### Residual

- DAG empty-canvas template strip, mobile table→info-row polish, refreshed light/dark screenshots, multi-run history depth when API allows. See `docs/UI-REDESIGN-TODO.zh.md`.

## [v0.2.11-beta.1] — 2026-07-21 — Task-oriented Web UI redesign (P4 landing)

### Highlights

- Primary navigation is now task-grouped: **Overview / Run / Resources / System**, with **New pipeline** as the primary action.
- **Designer/DAG is demoted, not removed**: day-to-day create uses the Source → Transform → Sink wizard; multi-source/router/fanout still use the same pipeline/DAG canvas for advanced edit.
- Shared pipeline health view-model: `healthy` / `degraded` / `failed` / `paused` / `scheduled` / `completed` derived from runtime state, lag, checkpoint age, DLQ, and last error. Overview is issue-first and no longer treats running/total as health.
- Shareable hash routes: `#/overview`, `#/pipelines`, `#/pipelines/new`, `#/pipelines/:id/:tab`, `#/issues`, `#/dlq`, `#/connections`, `#/connectors`, `#/designer`, and more.
- New Issues center, Connector catalog (separated from Connection instances), and pipeline detail tabs (Overview / Runs / Issues / Checkpoints / Spec).
- DLQ aggregates by error class / DAG node; bulk destructive actions stay hidden on empty backlog; replay reports remaining backlog.
- Visual tokens (cool canvas + teal accent), bilingual IA copy, and progressive disclosure of Workers only in distributed mode.
- Design baseline: `docs/UI-REDESIGN.zh.md`, `docs/UI-REDESIGN-PROTOTYPE.html`.

### Validation

- `npm --prefix web run typecheck`
- `npm --prefix web run build`
- `./hack/e2e-ui.sh` → **108 passed, 0 failed**（2026-07-21 原型对齐后）

### Boundary

- Default delivery remains **at-least-once**; the UI does not introduce a separate execution model or UI-only spec.
- Remaining P4 work (step-wizard reorganization, some field-level remediation, fuller a11y matrix) stays tracked in the roadmap.

## [v0.2.10-beta.1] — 2026-07-14 — Reliability certification and real WASM plugin path

### P1: Reliability certification closure

- Unified linear pipeline and DAG checkpoint envelopes around source position, StateStore snapshot versions, and sink acknowledgement metadata while retaining at-least-once delivery rather than cross-system transactions.
- Made checkpoint advancement fail closed: DLQ persistence, state snapshot collection, sink acknowledgement metadata collection, or checkpoint storage failures no longer silently advance the source position.
- Fixed Kafka offset `0` being skipped by zero-value checkpoint checks.
- Fixed the final sink-acknowledged batch remaining uncheckpointed after interval throttling when traffic becomes idle; pending boundaries are now flushed by a timer and on Stop/EOF.
- Made `allow_unsafe` an executable spec field. Kafka/CDC to file/S3 remains blocked by default and requires an explicit opt-in limited to paths whose replay-duplicate boundary has been tested and documented.
- Added the [reliability certification matrix](docs/reliability-certification.md) and expanded Kafka/wide-table coverage for process crashes, broker restarts, consumer group rebalances, offset replay, state restoration, and sink acknowledgement envelopes.

### P2: Real WASM plugin end-to-end path

- Added a real TypeScript transform fixture and `hack/e2e-wasm-plugin.sh` covering real WASM compilation, ABI v1 manifest installation, 0/1/N outputs, secret configuration, DLQ routing, replay after upgrade, and restart reload.
- Added a compiler image with architecture checksum validation and pinned esbuild 0.25.6, Extism JS PDK 1.6.0, and Binaryen 130, including build-time checks for `wasm-merge` and `wasm-opt`.
- Updated the Extism JS SDK bridge to current `Host`, `Config`, and `Var` globals, with WASI, per-call configuration updates, state bridging, and concurrency-safe install/unload/exec behavior.
- Fixed the server-side transform-only compilation path and public docs: TypeScript is bundled to CommonJS by esbuild before the current `extism-js input.js -i interface.d.ts -o output.wasm` CLI is invoked; source and sink plugins remain offline-compile/install flows.
- Added static certification gates for real WASM fixtures, manifests, and compiler inputs. Third-party plugins without independent fault/replay evidence remain beta/dev-only.

### Release Boundary

- Default delivery semantics remain **at-least-once**; this release does not provide cross-system exactly-once transactions. Production pipelines should use stable business keys, versions, upserts, ReplacingMergeTree-style sinks, or explicit deduplication to absorb replay.
- MaxCompute/ODPS remains experimental and externally blocked until SDK-backed writes, real permission/table checks, and DLQ/retry end-to-end evidence are available.
- Uncertified third-party plugins and Feishu plugin samples remain beta/dev-only until they have real-environment fault injection and replay evidence.

### Validation

- `go test ./... -count=1`
- `go test -tags=extism ./internal/etl/plugin/pluginsystem ./internal/etl/server -count=1`
- `npm --prefix web/plugin-sdk run build`
- `npm --prefix web run build`
- `./hack/e2e-kafka.sh`
- `E2E_SKIP_BUILD=1 ./hack/e2e-wide-table.sh`
- `E2E_SKIP_BUILD=1 ./hack/e2e-lookup-state.sh`
- `./hack/e2e-wasm-plugin.sh`

## [v0.2.9] — 2026-07-13 — Multi-table mapping sync, CDC wide-table path, UI scenario entry, connection scope

### Highlights
- **Multi-table A→B sync with table name mapping**:
  - Pipeline-level `table_mapping` supports `template` / `rules` / `regex` with `{source_table}` and `{source_db}` tokens.
  - Mapping preserves `_source_table` / `_source_database` before rewrite.
  - `mysql_cdc` / `mysql_snapshot_cdc` now populate `Metadata.Database` for qualified mapping and CDC policy filters.
  - Snapshot checkpoint cursors remain keyed by original source table after mapping.
  - New e2e: `hack/e2e-multi-table-map.sh` + `testdata/pipes-multi-table-map/`.
- **Multi-table binlog → wide table**:
  - Production-candidate path: `mysql_cdc` + `cdc_policy` + `lookup` + rename/type_convert → ClickHouse wide table.
  - New e2e: `hack/e2e-mysql-cdc-wide.sh` + `testdata/pipes-mysql-cdc-wide/`.
- **UI productization for the two core scenarios**:
  - Wizard adds recommended templates: multi-table DB sync + mapping, and CDC wide table (lookup).
  - Wizard exposes editable `table_mapping` and generates ordinary pipeline YAML.
  - Connection Catalog / Wizard / DAG forms use connection vs task-parameter field scope with clearer labels.
  - Designer toolbar labels, empty-state copy, and empty pipeline/connection/DLQ/audit/WASM hints improved.
  - Fixed WASM Plugins and Workers i18n bare keys (EN/ZH).
- **Extension and ops packaging**:
  - Official Feishu sheet source plugin sample under `web/plugin-sdk/examples/feishu-sheet-source/` (beta/dev-only).
  - Lightweight runtime modes doc + smoke: `docs/runtime-modes.md`, `hack/e2e-runtime-smoke.sh`.
  - Descriptor/schema field `scope` annotation and certification kit sample checks extended.
- **Warehouse ETL residual evidence** (carried from mainline work):
  - Relational write modes, generated-column skip, Debezium metadata PK, DAG load/DLQ replay, and related e2e coverage remain part of the release surface.

### Release Boundary
- Default delivery semantics remain **at-least-once**. Use upsert, stable business keys, version columns, ReplacingMergeTree, or explicit deduplication to absorb replay.
- MaxCompute/ODPS remains experimental without real-environment write/DLQ/replay evidence.
- Built-in `feishu_sheet` and the Feishu WASM plugin sample remain beta/dev-only until real Feishu fault-injection evidence exists.
- Complex multi-fact real-time merge / Flink-style wide-table semantics are still out of scope; the certified wide-table path is fact stream + dimension lookup (+ optional tumbling aggregate).

### Validation
- `go test ./internal/etl/server ./internal/etl/pipeline ./internal/etl/source ./internal/cmd -count=1`
- `npm --prefix web run build`
- `./hack/pack.sh` (or `SKIP_UI=1 ./hack/pack.sh` after UI build)
- `bash hack/e2e-runtime-smoke.sh`
- `E2E_SKIP_BUILD=1 bash hack/e2e-multi-table-map.sh`
- `E2E_SKIP_BUILD=1 bash hack/e2e-mysql-cdc-wide.sh`
- Playwright UI spot-check: Wizard templates, table_mapping panel, WASM/Workers ZH i18n

## [v0.2.8] — 2026-07-06 — Lookup query-mode certification, Plugin ABI v1 production boundary, Doris/UI release closure

### Highlights
- **Lookup query-mode and state certification**:
  - Closed the first lookup asynchronous I/O loop with query-mode validation, Redis-only cache gate, preflight/schema/spec checks, and `hack/e2e-lookup-query.sh`.
  - Added lookup query fixtures covering successful lookup, miss, timeout, and lock-wait/replay behavior.
  - Added runner DLQ context regression coverage so DLQ write failures do not silently advance checkpoints.
- **Connector certification kit expansion**:
  - Added/extended certification checks for descriptor/schema/readiness/e2e evidence and component docs.
  - Added production-candidate evidence for MySQL, ClickHouse, Kafka, S3/File and ongoing Doris certification.
  - Updated certification docs with plugin ABI rules and production plugin gates.
- **Plugin ABI v1 production boundary**:
  - Centralized plugin name/kind/manifest validation in `internal/etl/plugin/pluginsystem`.
  - `/api/v2/plugins/install` now accepts an optional Plugin ABI v1 `manifest` field and validates explicit manifests before writing/loading WASM.
  - Plugin metadata persisted in storage now includes ABI, minimum runtime version, manifest JSON, and `manifest_validated`.
  - `/api/v2/plugins` and `/api/v2/plugins/schema` expose the current `plugin_abi` contract.
  - TypeScript SDK exports ABI constants, manifest types, and `definePluginManifest`; the VIP example now declares a manifest.
  - Added `docs/plugin-abi-v1.md` with the manifest shape, compatibility matrix, deprecation policy, and certification boundary.
- **Doris production-candidate certification hardening**:
  - Expanded `hack/e2e-doris.sh` to use an independent MySQL source port and cover MySQL CDC -> Doris plus MySQL snapshot+CDC -> Doris.
  - Added restart/replay evidence: app restart continuation, checkpoint reset replay absorption, schema drift add-column, and Doris BE outage -> DLQ -> recovery replay.
- **Phase 1 verification and UI productization closure**:
  - Fixed PostgreSQL CDC e2e MySQL client host usage.
  - Completed Wizard transform-chain productization for add/remove, type switch, reorder, per-stage dry-run, and stage-positioned partial errors.
  - UI e2e now covers the transform-chain controls and remains at 99 passing checks.
- **Operational polish**:
  - Added distributed worker label HTTP e2e coverage.
  - Added logging regression coverage.
  - Refreshed packed UI assets and release version metadata.

### Release Boundary
- Plugin ABI v1 infrastructure is production-ready as an extension boundary. Individual third-party plugins are not production-certified unless they provide their own manifest, docs, tests, and runtime evidence.
- Feishu/Lark spreadsheet plugin integration is recorded as the next official plugin-sample item in the roadmap; the existing built-in `feishu_sheet` source remains beta until more real-environment evidence is available.
- Default delivery semantics remain at-least-once; production guidance continues to rely on upserts, stable business keys, version columns, and sink-specific replay absorption.

### Validation
- `go test ./internal/etl/plugin/pluginsystem ./internal/etl/server ./internal/etl/storage/... -count=1`
- `go test ./internal/etl/... ./internal/cmd -count=1`
- `go test ./... -count=1`
- `npm --prefix web/plugin-sdk run build`
- `npm --prefix web run build`
- `SKIP_UI=1 ./hack/pack.sh`
- `CONTAINER_CLI=podman ./hack/e2e-ui.sh` — 99 passed, 0 failed
- `git diff --check`

## [v0.2.7] — 2026-07-03 — Debezium CDC preflight fix, enricher async I/O enhancement, Phase 1 数仓 ETL 场景闭环

### Highlights
- **Debezium CDC preflight fix**: Added `hasDebeziumCDCTransform()` helper; `checkRelationalSinkConfig` and `checkDorisSinkConfig` now skip `table` and `pk_columns` static requirements when the pipeline carries a `debezium_cdc` transform with `auto_create: true` / `pk_columns_from_metadata: true`. Suppressed `pk_columns` recommendation for CDC pipelines.
- **enricher async I/O enhancement** (Phase 1 "异步 I/O 维表查询增强"): Rewrote `EnricherTransform` with:
  - `concurrency` / `max_in_flight` controls for parallel in-flight enrichment calls within a batch via `BatchTransform`.
  - `max_retries` / `retry_base_ms` with exponential backoff for transient errors (HTTP 429/5xx, network timeouts).
  - HTTP 429 `Retry-After` header honored during retry.
  - Explicit failure classification: 429/5xx → `transient`, 401/403 → `auth`, other 4xx → `data`.
  - Full `TransformMetricsProvider` with 10 counters (`processed`, `hits`, `misses`, `cache_hits`, `cache_misses`, `timeouts`, `retries`, `errors`, `succeeded`, `in_flight`).
  - SQL mode now benefits from `timeout_seconds` context deadline (previously only HTTP).
  - `hub e2e-enricher.sh` with 4 scenarios: happy path, 429+Retry-After retry, timeout→DLQ, batch partial failure→DLQ.
- **Phase 1 数仓 ETL 场景闭环** delivered in full:
  - pre_write action (MySQL/PostgreSQL: delete/truncate/truncate_partition with parameterized condition).
  - map_fields transform (declarative enum/status code mapping).
  - Post-Commit Trigger via `schedule.type: dependency` for CDC→recalculation patterns.
  - increment batch_mode for accumulator columns (MySQL/PostgreSQL).
  - extract transform (regex `pattern`+`group` and `template` join).
  - feishu_sheet source connector (OAuth2 client_credentials + sheet polling).
  - HTTP source OAuth2 client_credentials auth enhancement.
  - Connection config responsibility consolidation (behavior fields deprecation warning).
  - Sink metadata-driven column set: generated column skipping and `pk_columns_from_metadata` for Debezium key PK derivation.

### Validation
- `go test -count=1 -run TestRunPreflight ./internal/etl/server/`
- `go test -count=1 -run TestEnricher ./internal/etl/transform/`
- `go test ./internal/etl/transform/ ./internal/etl/server/ ./internal/cmd -count=1`
- `go vet ./internal/etl/... ./internal/cmd`
- `E2E_SKIP_BUILD=1 ./hack/e2e-enricher.sh` — 4 scenarios passed
- `go build -buildvcs=false ./...`

## [v0.2.6-beta-2] — 2026-07-01 — Wire runtime Scheduler into Server

### Highlights
- Wired `orchestrator.Scheduler` (cron/periodic/dependency schedule engine) into `Server.StartAll` so deferred-schedule pipelines are no longer started immediately but registered with the scheduler.
- Added `s.scheduler` field to the Server struct, initialized in `NewServer`, with `StartAll` registering each deferred pipeline and calling `go s.scheduler.Run(ctx)`.
- All runtime API paths (create, update, import, schedule PUT/DELETE, pipeline delete) now register or unregister the schedule entry on the fly without requiring a restart.
- Added a `schedulerScheduleFor` helper that resolves pipeline display-name references to stable IDs for dependency schedules.
- Refactored `Scheduler` to accept `pipeline.RunnerInterface` instead of `*DAGExecutor`, so linear runners, parallel runners, and DAG runners are all schedulable.
- Added integration tests covering cron schedules not starting immediately on boot, and periodic schedules actually triggering the runner.

### Validation
- `go test ./internal/etl/... ./internal/cmd -count=1`

## [v0.2.5-beta.1] — 2026-06-29 — AI context pack and reviewed DAG generation

### Highlights
- Added an AI context pack generated from connector descriptors, plugin schema, maturity metadata, component docs, product boundaries, DAG rules, examples, and common error patterns.
- Added `GET /api/v2/ai/context` and updated `POST /api/v2/ai/generate` to use the context pack instead of a hard-coded prompt; generated drafts now return `context_pack_version`, `validation`, and `review` metadata.
- Added AI review flags for missing required fields, secret confirmation, experimental/dev-only maturity, CDC-to-append replay risk, MaxCompute/ODPS writer-disabled paths, DDL apply, script transforms, and disabled DLQ.
- Updated the DAG editor AI drawer to show validation status, missing fields, risk flags, required confirmations, and current-vs-generated YAML before the user applies the draft to the canvas.
- Improved the first-task wizard transform chain with add/remove/reorder controls, transform type switching, and per-stage dry-run while preserving the ordinary `transforms` array spec.
- Added first-batch component docs under `docs/components/` for core production-candidate sources, sinks, and transforms, with purpose, fields, record shape, checkpoint/DLQ/idempotency boundaries, examples, and evidence.
- Refreshed API/OpenAPI/Quickstart docs and UI assets for AI-assisted generation boundaries.

### Validation
- `npm --prefix web run build`
- `go test ./internal/etl/server ./internal/etl/transform -count=1`
- `podman run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace etl-go-dev:latest sh -c 'go test ./internal/etl/server ./internal/etl/transform -count=1'`
- `./hack/e2e-ui.sh` — 92 passed, 0 failed
- `./hack/pack.sh`

## [v0.2.4-beta.1] — 2026-06-29 — Connection context and schema introspection

### Highlights
- Added `GET /api/v2/connections/{name}/context`, returning a saved connection, connector descriptor, recommended schedule/batch/checkpoint settings, and best-effort source introspection.
- Added source introspection adapters for file/HTTP/demo samples, MySQL/PostgreSQL database/table/column/primary-key metadata, and Kafka topic/partition metadata.
- Updated the first-task wizard to select saved source/sink connections, render health/schema/sample/topic/table context, and generate ordinary specs with `connection` references plus recommended batch/checkpoint values.
- Updated the DAG editor node properties to show saved connection context while preserving the existing `connection` field in DAG specs.
- Refreshed API docs, OpenAPI metadata, embedded UI assets, and UI e2e coverage for saved connection context.

### Validation
- `go test ./internal/etl/server -count=1`
- `npm run build` in `web/`
- `./hack/pack.sh`
- `./hack/e2e-ui.sh` — 92 passed, 0 failed

## [v0.2.3-beta-1] — 2026-06-27 — First-task UI and runtime flags

### Highlights
- Added a first-task wizard in the React UI for database sync, Kafka detail/aggregation, Debezium CDC sync, Kafka protocol parsing, and file/HTTP landing tasks. The wizard emits ordinary pipeline specs and keeps YAML as the auditable source of truth.
- Added schema-driven source/sink/transform configuration forms, generated YAML editing, YAML-to-form sync, transform dry-run, validate + preflight, and create-and-start flow in the wizard.
- Extended the DAG editor with YAML-to-canvas/form roundtrip, validate + preflight actions, and structured rendering for errors, warnings, preflight issues, field issues, remediation, and DDL preview.
- Added runtime CLI flags for config path, local data/log/plugin/schema/spec directories, HTTP and ETL API bind addresses, storage, TLS, API token, audit, logger format, and standalone/master/worker role settings. Runtime precedence is now CLI flags > environment variables > config file > built-in defaults.
- Added shared Podman/Docker detection for hack scripts via `hack/container-cli.sh`, and updated e2e scripts and docs around the new container runtime selection.

### Validation
- `go test ./internal/cmd ./internal/etl/server ./internal/etl/sink`
- `go run . --help`
- Invalid `--role` startup check
- `E2E_SKIP_BUILD=1 ./hack/e2e-ui.sh` — 88 passed, 0 failed

## [v0.2.3-beta] — Doris validation and schedule constraints

### Highlights
- Promoted the Doris sink contract with safer defaults and real FE/BE validation: `ddl_policy` now defaults to `reject`, schema validation checks table existence, field compatibility, and Unique Key / `pk_columns` alignment, and `ddl_policy=apply` is limited to safe add-column changes.
- Hardened Doris writes and DDL for Doris 2.1: Stream Load labels are deterministic, JSON/CSV headers are explicit, errors are classified for retry/DLQ behavior, auto-create requires a stable key, and generated Unique Key DDL uses Doris-compatible column ordering and type inference.
- Added `hack/e2e-doris.sh` and included it in `hack/e2e-all.sh`; the script runs with Podman or Docker and validates MySQL batch -> Doris Stream Load JSON, Stream Load CSV, MySQL insert fallback, auto-create Unique Key, decimal inference, and zero failed records against official Doris FE/BE 2.1.11 images.
- Added source-bound scheduling metadata: source descriptors now expose `supported_schedules` and `default_schedule`, specs apply default schedules, and validation rejects unsupported `schedule.type` values with required-field checks for `cron`, `periodic`, and `dependency`.
- Updated the DAG editor to load connector descriptors, filter schedule types by the selected source set, support dependency schedules, and reset unsupported schedule selections when sources change.

### Validation
- `CONTAINER_CLI="${CONTAINER_CLI:-$(command -v podman || command -v docker)}"; "$CONTAINER_CLI" run --rm -v "$PWD:/workspace" -v openetl-go_go-cache:/go -v openetl-go_go-build-cache:/root/.cache/go-build -w /workspace localhost/etl-go-dev:latest sh -c 'go test ./internal/etl/...'`
- `npm run build` in `web/`
- `E2E_SKIP_BUILD=1 ./hack/e2e-doris.sh`

## [v0.2.1] — Pipeline orchestration cleanup and connection reuse

### Highlights
- Removed the standalone wide-table preview API and dedicated frontend page. Wide-table detail and aggregate use cases are now documented as ordinary pipeline/DAG orchestration patterns built from source, transform, state, and sink capabilities.
- Added saved connection references to linear pipeline specs and DAG nodes through `connection` / `connection_ref`, allowing shared connector credentials and base configs to live in the connection catalog while per-pipeline fields stay inline.
- Reworked the English and Chinese READMEs into a clearer product entrypoint covering quick start, minimal specs, connection reuse, orchestration-based wide-table aggregation, connector surfaces, runtime model, and documentation links.

### Validation
- `go test ./internal/etl/server ./internal/etl/pipeline ./internal/etl/orchestrator`
- `npm run build` in `web/`

## [v0.2.0] — Pipeline orchestration and reliability release

### Highlights
- Fixed React production bundle blank-page regressions caused by undefined runtime variables in routed pages, and refreshed the packed `resource/public` assets used by the Go server.
- Added a pipeline orchestration path around Kafka facts, lookup dimensions, tumbling aggregation, and ClickHouse output, including UI entries for orchestration preview, Connections, and Schedules.
- Added stable DLQ IDs for replay/delete flows, improved stateful transform metrics, and introduced state/checkpoint envelopes for state-backed deduplicate, lookup, join, and window paths.
- Added connector/roadmap maturity guidance so source, sink, transform, storage, and plugin capabilities are presented with explicit maturity instead of over-claiming production readiness.

### Pipeline Validation
- Added `hack/e2e-wide-table.sh` for Docker-based Redpanda + MySQL + ClickHouse validation.
- Covered Kafka -> lookup -> ClickHouse detail pipelines, Kafka -> deduplicate -> lookup -> tumbling aggregate -> ClickHouse pipelines, duplicate Kafka message absorption, schema drift DLQ, lookup miss DLQ and replay, lookup refresh failure DLQ, and ClickHouse outage DLQ/replay.

### Release Boundary
- This is a 0.2.0 release. Kafka orchestration-based aggregation, ClickHouse sink usage, lookup stream-table joins, tumbling aggregation, and SQLite-backed state are available as validated building blocks, not a blanket production-ready guarantee.
- Default delivery semantics remain at-least-once. Exactly-once, Kafka rebalance/crash guarantees, DAG/stateful replay, stream-stream production joins, complex windows, and full connector certification remain roadmap items.

### Verification
- `./hack/e2e-wide-table.sh`
- `./hack/e2e-ui.sh` — 73 passed, 0 failed
- Docker: `go test -timeout 120s ./internal/etl/...`

## [v0.1.0-beta2] — Phase 5 reliability and usability release

### Highlights
- Closed the beta2 P0/P1 reliability bar: standalone runner creation, file-source resume, zero-survivor checkpoint safety, Postgres CDC pgoutput parsing, worker slot accounting, sink error metrics, and preflight rejection for hard pipeline misconfigurations.
- Reworked the public quickstart surface around OpenETL-Go: canonical MySQL CDC -> ClickHouse examples, aligned Docker compose settings, richer `/api/v2/plugins/schema` metadata, and updated README/quickstart/deployment docs.
- Improved the lightweight release shape by excluding test fixtures from runtime images and publishing `-tags=nolua` as the Lua-free build option while keeping default Lua compatibility.

### Verification
- Added/updated focused tests for server preflight behavior, plugin schema coverage, runner checkpoint safety, Postgres CDC non-row messages, and worker slot limits.
- Verified affected packages with `go test -race -count=1 -timeout=120s ./internal/etl/server ./internal/etl/pipeline ./internal/etl/source ./internal/etl/worker`.

## [v0.1.0-beta] — 首个公开测试版

### 亮点
- **单二进制 ETL/CDC 引擎**,纯 Go 默认构建,零外部运行时依赖
- 8 种 Source + 9 种 Sink + 19 种 Transform,覆盖主流数据同步/清洗/轻度加工场景
- MySQL CDC (binlog) + PostgreSQL CDC (逻辑复制) + 快照增量衔接
- JDBC Sink (支持任意 JDBC 数据库,含 Oracle/SQL Server/DB2 等)
- 22 个 E2E 脚本验证(CDC 崩溃恢复 / DLQ / 分布式分片 / ClickHouse 自动建表 …)
- 单机 SQLite(零依赖) / 可扩展 MySQL·PG + master-worker 真分布式

### 连接器 (Sources)
- `mysql_cdc` — MySQL binlog CDC (行级增删改,含 GTID/position checkpoint)
- `mysql_snapshot_cdc` — MySQL 快照(全量) + 增量 CDC 无缝衔接
- `postgres_cdc` — PostgreSQL 逻辑复制 (pgoutput)
- `mysql_batch` — MySQL 全量批量读取
- `kafka` — Kafka 消费者组 (at-least-once,offset 断点)
- `redis` — Redis SCAN 全量
- `http` — HTTP API 分页读取(断点续传,429/5xx 指数退避)
- `file` — JSON Lines / CSV 文件(byte-offset checkpoint)

### 连接器 (Sinks)
- `clickhouse` — 原生协议 + HTTP 协议,自动建表(DDL 翻译),ReplacingMergeTree 裁剪
- `mysql` — 批量 INSERT / upsert(INSERT … ON DUPLICATE KEY UPDATE),幂等,自动建表
- `postgres` — 批量 INSERT / upsert(INSERT … ON CONFLICT),自动建表
- `doris` — Stream Load + MySQL DELETE,auto-create,DDL 翻译
- `kafka` — 同步生产者(支持幂等),auto-create topic
- `elasticsearch` — Bulk API,动态索引,多 host 轮询,429 Retry-After
- `redis` — HASH/STRING/LIST 三种模式
- `s3` — MinIO/S3 对象存储(分片上传,断点重试)
- `jdbc` — 任意 JDBC 数据库 (MySQL/PostgreSQL/Oracle/SQL Server/DB2/…)

### 转换 (Transforms)
- **清洗**: `filter`(表达式)、`deduplicate`、`validate`、`type_convert`
- **加工**: `rename`/`drop_field`/`add_field`、`enricher`、`lookup`、`join`、`window`
- **路由**: `router`(条件分流)、`fanout`(一对多) `tap`(旁路) `rate_limiter`
- **脚本**: `lua`(默认,gopher-lua)、`javascript`/`ts`(QuickJS,CGO)、WASM 插件(extism,wazero)

### 执行模式
- 线性 Pipeline — 串行 Source→Transform→Sink
- DAG — 多源多汇有向无环图,条件边路由
- ParallelRunner — 单源表分片并行写入
- master-worker 分布式 — MySQL/PG 共享存储,分片跨 worker 不重叠分发,worker 崩溃重分配

### 可靠性
- at-least-once + 幂等 sink (upsert / 版本列)
- DLQ 死信队列 (SQLite/MySQL/PG,`/api/v2/dlq/*` 查看重放删除)
- 三态断路器 (closed→open→half-open),基于 sink 独立隔离
- 指数退避重试 (`retry.Do` + 可重试错误分类)
- `-race` 默认跑测试;零静默数据丢失 (SPEC §4.2/§6.1)

### 运维
- REST API `/api/v2/*` (CRUD pipeline,上传下载 YAML,启停,查看状态/DLQ/preflight)
- Prometheus `/metrics` (每 sink 指标:rows/batches/errors/latency,断路器状态,lineage)
- JSON 结构化日志 (`LOGGER_FORMAT=json`)
- SQLite / MySQL / PostgreSQL 存储后端 (pipeline 定义/checkpoint/DLQ/audit)
- Web 管理界面 (Svelte,GoFrame resource-pack)
- `make test` / `make test-quick` / `make test-integration`

### 平台
- Linux (amd64, arm64)
- macOS (amd64, arm64 / Apple Silicon)
- Windows (amd64)

### 构建标签
| 标签 | 效果 | 默认? |
|------|------|------|
| *(无)* | 纯 Go 核心 + 全部 Sink/Source + Lua(gopher-lua,纯 Go) | ✅ |
| `-tags=extism` | + WASM 插件运行时(wazero,纯 Go) | — |
| `-tags=nolua` | 剥离 Lua 运行时,进一步瘦身 | — |
| `CGO_ENABLED=1` | + JavaScript/TypeScript transform(QuickJS,CGO) | — |

### 文档
- `docs/quickstart.md` — 5 分钟入门
- `docs/etl-api.md` — REST API
- `docs/etl-config-schema.md` — 配置字段
- `docs/etl-idempotency.md` — 幂等与 exactly-once 语义
- `docs/parallelism-and-batching.md` — 并行与批处理
- `SPEC.md` — 架构与生产就绪标准 (Phase 0-5 全部完成)
