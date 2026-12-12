# CH-C7 acceptance matrix and R5 gate handoff

Round: 5/5. R1–R4 have passing evidence at their stated scope. The current
source, all original 25 exact-candidate cases, source job matrix and Delivery
aggregate must pass before the item can be delivered. The live execution status,
final run/commit/artifact identities and close record are maintained in
[ROADMAP](../../../ROADMAP.zh.md) and [release checklist](../../../release-checklist.md).
This matrix preserves engineering acceptance and red evidence; a local passing
row alone does not close the original GitHub gates.

No original gate, case, allowlist or budget has been removed or changed.
No merge/release or sixth increment is authorized by this round. FR-C1 #20
remains the visible dependency; UI-E research and CH-C8 priority are unchanged.

R4/R5 local images are not substituted for release candidates. Final evidence
must bind the same preserved candidate to all 25 cases, seven tagged paths,
strict manifest, readiness and the original Delivery aggregate. Root path
certificates and connector records are regenerated from real run artifacts.

## C7-A1–A7 acceptance matrix

| Criterion | Evidence (command/file/run) | Result | Residual or final gate |
| --- | --- | --- | --- |
| C7-A1 bounded pause/stop waits for current reader/writer, sink ACK, durable DLQ/checkpoint and Close; no later old writes | `r1-targeted-a5.log`, `r1-backend-race-a2.log`; `r4-real-results.json`, real HTTP/native fault paths; `r5-periodic-drain-race.log` | passed at engineering scope | Expired explicit/shutdown deadlines and real Save/Close failures remain visible; original final CI required |
| C7-A2 lifecycle persistence, concurrent requests and old-generation callbacks cannot affect a replacement | `r1-pause-race-a2.log`, `r1-server-race-a2.log`; `r4-final-lifecycle-race.log`; `r5-api-mysql-timeout-race-a2.log` | passed at engineering scope | Standalone/local shards only; no remote drain certification |
| C7-A3 preflight/prepare/drain before atomic current/version/checkpoint cutover; failed targets preserve old run | `r2-api-rollout-backends-a3.log`, `r2-final-storage-backends-a3.log`; 16 real combinations and final repeats in `r4.md` | passed at engineering scope | A post-drain SQL failure can leave the old runtime stopped; retry is explicit |
| C7-A4 persistent cutover position survives encrypted backup/restore/restart and rollback; both target tables retained | `r2-final-backup-race.log`; actual source/version/business-key comparisons and ACK→checkpoint SIGKILL/reset replay in `r4-real-results.json` | passed at engineering scope | Requires retained source logs and idempotent business keys/versions; no cross-target transaction |
| C7-A5 actual current-generation shard failures drive threshold, health, metrics, alerts and physical drain | `r3-availability-race-a4.log`, `r3-final-api-quota-race.log`, `r3-full-race.log`; `r4-frontend-final-tests.log` 40/40 and `r4-ui-fresh-draft-after-a3.log` 7/7 | passed at engineering scope | Default zero, finite [0,1); nonzero distributed tolerance rejected; UI health projection does not replace runtime evidence |
| C7-A6 legacy specs, migration41, backup7/read1–6, private encrypted proof and atomic restore on three SQL backends | `r4-full-storage-race-a3.log`; `r5-null-fidelity-race.log`, `r5-volume-{sqlite,mysql,postgres}.json/log` (100037 rows per history table) | passed at engineering scope | Preserve SQL NULL/empty/proof distinction; format7 is not promised readable by older binaries |
| C7-A7 current source, original paths, failure/recovery and every original mandatory gate agree | R1–R4 full race/real-path/UI evidence; original recovery UI21 checks, S3 outage/replay; final run and exact candidate in ROADMAP/release checklist | final GitHub gate result in close record | All source jobs, 25 cases, seven paths, strict manifest/readiness and Delivery must pass; no case/allowlist/budget change |

## First source/candidate execution and corrections

[GitHub run48916682566](https://github.com/a8851625/openetl-go/actions/runs/48916682566)
on65f963e finished27/38.20 of24 pre-readiness candidate cases passed; the four
failed cases and failed prerequisites prevented readiness/certified/Delivery.
Old0ed183c path certificates were stale. This run is retained as red evidence,
not called a complete certification.

The backup field had lost SQL NULL fidelity (all three original large-volume
jobs); the periodic pending checkpoint could inherit a canceled read context
(recovery/Kafka/PostgreSQL stop); and MinIO fault injection followed already
completed writes. Bounded corrections retain all original predicates and budgets.

Current local evidence: r5-null-fidelity-race.log (three backend encrypted/NULL/
empty state, invalid-input atomicity); r5-periodic-drain-race.log (cancel recovery
and expired explicit deadline); r5-volume-{sqlite,mysql,postgres}.json/log (each
100037 rows per history table, full SQL hashes and RSS bounds); r5-recovery-ui.json
(original21 checks). These corrective runs used Go1.24.13 linux/arm64 and owned
fixtures against the modified working tree; they are not release certificates.

The local MySQL30ms synthetic API deadline expired during desired-state SQL
persistence under simultaneous fixture compilation. Its500 persistence failure
was accurate and was not reclassified as a successful drain. The unchanged case
passed without competing fixture compilation in `r5-api-mysql-timeout-race-a2.log`
(2.346s). Original `hack/e2e-s3-minio.sh` passed in `r5-s3-outage-local.log`: primary
YAML three-row path, deterministic checkpoint-reset objects, zero writes at fault
injection, five transient DLQ rows and actual replay/delete recovery all passed.
Its engineering image was `localhost/openetl-go:c7-r5-a1`, ID
`bc924d74b1d842f9cff2d560dfb33c492ffc575fd1f779a8fdfc4af16eb55a86`;
Go1.24.13 linux/arm64 and the task-owned engine were used. No local image is a
release certificate. New original source/25-case candidate/Delivery results and
the authoritative completion status belong to the final close record.

## Closeout requirements and unchanged boundary

Second original run48921711330 on2a61877 finished32/38;22/24 pre-readiness cases
passed, including the corrected recovery UI and S3 path. All nine non-manifest
source jobs passed. Stale root path certificates and two real streaming stop409s
prevented certified/readiness/Delivery; `r5-second-ci.json` retains each case and
job identity. The redundant documentation-only run48922653602 was cancelled after
those same runtime failures were known, without removing any original case.

The original PostgreSQL e2e locally reproduced a closed WAL connection before
external acknowledgement (`r5-postgres-cdc-{local,runtime}-red.log`). The source
Open context had been canceled along with Read, ending the WAL/Kafka session.
The bounded Runner correction retains a separate source lifetime until the final
durable ACK and resource close, while the startup cancellation bridge still
honors the original caller. Meaningful regression red/green is retained in
`r5-source-lifetime-before-a2.log` and `r5-source-lifetime-after.log` (1.246s).
Original PostgreSQL and Debezium scripts passed in their `*-local-after.log`.
Debezium's local task engine required invoking the image's real HEALTHCHECK once;
the script's healthy predicate and original waits were unchanged. These are local
engineering results on image `ed1e67b3e191d958167bd91e1ce98a403596a44dd104dd6b666c293d591c9382`,
binary `4267e5c0bbee710892b32d726602c8d0860335fc865d63bda12da09bf5f701f9`,
Go1.24.13 linux/arm64; no release certificate is inferred.

Retained local fixture failures: `r5-source-lifetime-full-race.log.gz` passed
pipeline97.817s/orchestrator4.621s but server276.076s refused old encrypted
conformance rows under another test key. New isolated MySQL/PostgreSQL databases
are required for the rerun. The two initial parallel C7 harness invocations shared
fixed container/port28000 and conflicted; their logs are retained as gz files.
Rerun sequentially, preserving every assertion. Final local repeats and the exact
candidate/source/Delivery outcomes are attached in the authoritative close record.

The sequential final-image real repeats passed37 checks each: MySQL CDC/native
and snapshot+CDC/HTTP, both with two tables/two local shards, atomic target
cutover/rollback, backup/restore/restart, checkpoint reset duplicate absorption,
actual ACK→checkpoint SIGKILL and outage/DLQ/replay. See
`r5-source-lifetime-real-paths.json` and the two `r5-lifetime-*-a2.log` files.
The image/binary identities match the engineering provenance above; no protocol
or timeout was altered to make these repetitions pass.

The new isolated MySQL/PostgreSQL databases passed the complete server package
with `go test -race ./internal/etl/server -count=1` (288.503s), including all three
C7 metadata backends; `r5-source-lifetime-server-race-a2.log` is the final green
result. Pipeline97.817s and orchestrator4.621s remain passed in the full-run log.
There is no remaining local mandatory C7 regression skip/block. Original final
GitHub source/25-case candidate/Delivery still must pass on the frozen corrected
source; local engineering checks do not certify release artifacts.

Inspect final diff and `git diff --check`; keep generated binaries/packed output,
private backups/credentials and temporary fixture data out of commits. Clean
only proven task-owned containers, networks, service/tunnels and mounted storage
after their evidence is retained. Preserve at-least-once and both business targets.
FR-C1 #20 remains a dependency until merged. Do not merge/release, upgrade maturity,
start CH-C8/UI-E implementation or claim a sixth round during this delivery.
