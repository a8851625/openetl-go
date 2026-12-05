# Release Checklist (P5)

Use this checklist before cutting a release candidate or production tag.
It binds CI evidence, resource baseline, storage matrix, and residual risks.

## 1. Code gates (pipeline-enforced — not manual checks)

Since IT-1/T1.1 + T1.2 (roadmap RA-4) these gates run inside the reusable
workflow `.github/workflows/_gate.yml`; its aggregated `gate-passed` job requires
every source gate. `test.yml` also requires the exact-candidate gate in
`delivery-passed`. `release.yml` requires both gates before publication. A beta
retry verifies an existing certified bundle and its source tag without rebuilding.
The table below documents the source gate — it must not be checked by hand.

| Gate job | What the pipeline runs | Pass criteria |
| --- | --- | --- |
| lint | `go vet ./...` | exit 0 |
| connector-evidence | `hack/check-connector-evidence.sh` (+ `-strict` on main push) | exit 0 |
| unit-test | `go test -race -count=1 ./internal/etl/... ./internal/logic/...` | exit 0 |
| frontend-test | `npm test`, typecheck, lint and frontend build | exit 0 |
| production-gate | telemetry/alert unit tests, release asset scan, production profile / runtime / SQLite backup smokes | exit 0 |
| storage-mysql | `hack/e2e-storage-mysql.sh` | exit 0 |
| storage-postgres | `hack/e2e-storage-postgres.sh` | exit 0 |
| integration-test | `go test -race -tags=integration ./internal/etl/...` (MySQL + ClickHouse services) | exit 0 |
| connector-e2e | tagged connector path evidence on the current source | exit 0; required evidence is nonempty and passed |
| bench-baseline | Four Dockerfile variants; default native startup/RSS/restore; v3 archive/source rechecks; actual Docker/Podman image conformance; explicit `hack/bench-budgets.json` size policy and controlled-negative/rollback checks | Valid measurements and conformance required; selected default binary/image sizes enforce; startup/RSS warn |

IT-9 size canary applies only to calibrated native Linux default Dockerfile
binary and uncompressed image-layer bytes. v2 engine.Size cannot satisfy it.
The normal measure/check commands use explicit `--budgets` and
`--enforce-budgets`; a controlled low image limit must yield exit 1 with
`data_valid=true`, and observation of the same report must yield exit 0.
Unknown failures do not count as the expected negative case. See
[the budget decision](./iterations/IT-9-resource-metrics/evidence/budget-decision.md)
and [resource baseline](./resource-baseline.md). To stop canary enforcement,
remove the enforce flag from normal measure/check steps while retaining v3
validity, conformance and policy observation checks. All source and candidate
aggregation dependencies remain mandatory.

### 1a. Aggregated verdict (skip is never pass)

`gate-passed` re-asserts `toJSON(needs)` with jq: **every** gate job must have
`result == "success"`. GitHub Actions does not fail a `needs` chain when an
upstream job is skipped, so skipped/cancelled jobs are counted as gate failures
here (IT-1 spec 交付约束 1). Callers: `test.yml` (push/PR) and `release.yml`
(tag push, followed by build → exact-candidate certification → promotion).
`release-beta-container.yml` is a manual retry of preserved, unexpired certified
bytes for an existing beta tag; it does not rebuild or rerun source compilation.

### 1b. Exemption allowlist (empty by default)

`GATE_ALLOWLIST` in the `gate-passed` job is empty by default. An exemption may
be added only when a job cannot run for a concrete, time-bounded reason, and
must be recorded here with a re-review date:

| Job | Reason | Owner | Re-review date |
| --- | --- | --- | --- |
| (none) | — | — | — |

An allowlist entry without a row in this table is an undocumented silent skip
and must be reverted.

## 2. Storage / upgrade / backup matrix

| Backend | Upgrade | Logical backup | Restore drill | Evidence |
| --- | --- | --- | --- | --- |
| SQLite | migration lock + version | `hack/e2e-backup-restore-sqlite.sh` | file copy runbook | unit + script |
| MySQL | `hack/e2e-storage-mysql.sh` | `hack/e2e-backup-restore-mysql.sh` | mysqldump restore | skip if no env |
| PostgreSQL | `hack/e2e-storage-postgres.sh` | `hack/e2e-backup-restore-postgres.sh` | pg_dump restore | skip if no env |

Record each cell as `passed` / `skipped(<reason>)` / `failed` in the release notes.
Skipped external backends **do not** count as production certification for that backend.

## 3. Reliability / path contracts

- [ ] PR-2 path contracts green for declared production paths (`docs/path-contract.md`)
- [ ] RPO/RTO restated: **checkpointed at-least-once**; crash may replay last batch
- [ ] DLQ replay + sink outage matrix still referenced from release notes

## 4. Health & observability

- [ ] `/api/v2/health` reflects storage, redis_state (when configured), scheduler, workers, alert_queue, pipeline health
- [ ] Failed pipelines → overall `unhealthy` (HTTP 503); degraded lag/DLQ/checkpoint → `degraded` (HTTP 503)
- [ ] `/metrics` escapes pipeline labels (`"`, `\`, newline); exposes `etl_alert_dropped_total` and `etl_pipeline_health`
- [ ] UI `derivePipelineHealth` thresholds remain aligned (300s checkpoint / 60s CDC lag)

Threshold overrides (optional):

- `ETL_HEALTH_CHECKPOINT_STALE_SEC` (default 300)
- `ETL_HEALTH_CDC_LAG_MS` (default 60000)
- `ETL_HEALTH_WORKER_STALE_SEC` (default 30)

## 5. Production deployment profile

- [ ] `docker-compose.yml` requires `OPENETL_IMAGE`, `ETL_API_TOKEN`, `ETL_SPEC_ENCRYPTION_KEY`, TLS certs
- [ ] Image is a **pinned tag or digest**, never bare `latest`
- [ ] No `change-me` / empty token defaults in production compose or `deploy/production/*`
- [ ] Resource limits set (default 2 CPU / 2Gi; see `docs/resource-baseline.md`)
- [ ] JSON logs (`LOGGER_FORMAT=json`), audit on, DLQ TTL configured
- [ ] `deploy/production` package smoke: `scripts/smoke.sh` + `scripts/validate-pipes.sh`

## 6. Ops runbook drills (repeatable)

Follow [ops-runbook.md](./ops-runbook.md):

- [ ] Backup metadata (logical and/or physical)
- [ ] Restore into a clean directory / DB and reconcile object counts + sample checkpoint
- [ ] Forward upgrade from previous stable image/tag
- [ ] Rollback plan recorded (previous image + dump)
- [ ] Retention/janitor: `ApplyRetention` / DLQ TTL verified or scheduled

## 7. Frontend / packaging baseline

- [ ] `cd web && npm ci && npm run build` succeeds
- [ ] Bundle size regression noted if >20% over last release (record exemption)
- [ ] No new secrets in client logs (token remains memory-only)

## 8. Release notes must include

1. Supported storage/backend matrix with pass/skip/fail
2. Resource baseline snapshot (binary/image size, startup, idle memory)
3. RPO/RTO and at-least-once replay boundary
4. Known residuals (MaxCompute external, distributed PR-D1 beta, any skipped e2e)
5. Manual steps still required (TLS cert issuance, Kafka topic partitions, ODS grants)

## 9. Forbidden production defaults

| Pattern | Status |
| --- | --- |
| Empty `ETL_API_TOKEN` | Rejected by production profile / compose `:?` |
| `change-me` passwords | Rejected by production profile validation |
| `ghcr.io/...:latest` as compose default | Forbidden in production assets |
| Distributed compose with placeholders | **Beta only** until PR-D1; not standalone production evidence |

## 9b. GA assessment

Current explicit assessment: [ga-assessment-2026-09-16.md](./ga-assessment-2026-09-16.md)
(standalone may claim production ready; project-level and distributed remain beta
until the release-candidate recertification loop completes). Update this link on
each assessment.

## 10. Sign-off

| Role | Name | Date | Notes |
| --- | --- | --- | --- |
| Implementer | | | |
| Reviewer | | | |
| Release tag | | | |


## Candidate bytes and post-build evidence

New releases use [candidate build/certify/promote](./candidate-release.md). The publisher loads/uploads the certified image and archives and retains a registry receipt; it does not rebuild after the gate. External connector evidence is bound to the running executable SHA and source commit. PR acceptance includes the exact-candidate aggregate.

## v0.2.12-beta.22 merge and release preparation (2026-11-29)

The user authorized merging all current branch content and publishing the next beta.
The branch includes P1 reliability closure, IT-9 resource metrics, IT-10 first-sync usability,
the local closeout records and the previously untracked audit/planning documents.
The checked-in local-build version and README image examples now use beta.22; beta maturity remains unchanged.

Preparation candidate source `1d4a8aa585d2915ecb74c7d7fbee0539b1a4e3d8` passed native certification in
[run 46246378936](https://github.com/a8851625/openetl-go/actions/runs/46246378936): 24 mandatory cases,
seven tagged paths/28 checks, source race, three storage backends, frontend, resource and readiness checks.
The initial source aggregate rejected the stale pre-version-bump manifest; the root's 16 records and
seven path files were then replaced with the actual newly executed candidate evidence.
Config: `sha256:84290bf5eb7a3a8d9d636802ddbc1995838225f7821bb401a584663924f3a8a2`;
executable: `0277e003a433ff62a199d62607c34005bff022d2cc7e1a9c7b7f8e2fa6a84abd`.
Raw metadata, case logs and probe hashes match the native certificate.

Final branch/main source and candidate gates, beta-tag certification and promotion are still required
before publication. The tag workflow builds the non-snapshot beta.22 assets, certifies them and promotes
those same bytes. Preparation snapshot assets are not the beta publication assets.

## v0.2.12-beta.23 publication handoff (2026-12-03)

PR #16 is merged into `3c02cbeeb1efe8dd3cad5e4a66ff6a08aa473467`; the existing beta.23 tag names
that same commit. Final branch [46694638767](https://github.com/a8851625/openetl-go/actions/runs/46694638767)
and main [46701396792](https://github.com/a8851625/openetl-go/actions/runs/46701396792) each passed
all 38 jobs, including source/race, frontend, three SQL storage backends, resources, 25 saved-candidate
cases and Delivery. Connector maturity and at-least-once boundaries remain unchanged.

[Tag release 46705345325](https://github.com/a8851625/openetl-go/actions/runs/46705345325) attempt 1
passed the source gate but failed the Kafka candidate case when broker restart raced external offset
acknowledgement; the runner failed closed and publication was rejected. The complete rerun was queued
during GitHub's official Actions major outage. **Beta.23 is not published at the 2026-12-05 continuation claim.**

2026-12-05 continuation: Actions is operational. The old queued run was explicitly cancelled;
`gh run view` confirmed `completed/cancelled` before `gh run rerun` requested the same tag's complete
attempt 2, now `in_progress`. Current main `21e3acb` independently requires recertification: run
47013576273 rejected the new evidence `.gitattributes` under its unchanged strict binding policy,
and PostgreSQL CDC case 12 connected to MySQL's temporary initialization socket before it restarted.
Its original log SHA256 is `dcb3fc93c0e5e3303393e8fe2308c92014ac5fe8d1cc0ac1f1497e134e55495d`;
the mandatory case failed before table creation, not during PostgreSQL decoding. The bounded fix
waits for the final TCP MySQL service and uses it for fixture SQL. This does not alter application
checkpoint, external acknowledgement or delivery semantics.

Acceptance remains current main full gates plus the original tag's complete source/candidate/promotion,
then actual prerelease/registry hashes. Do not move the tag, substitute snapshot assets, add an
allowlist or rebuild after certification. Current status/claim is in [ROADMAP RR1.5](./ROADMAP.zh.md#rr15-继续-claim2026-12-05);
the original failure, official incident and dated handoff remain in
[RR1.5 evidence](./iterations/PR-2-recovery-regression-20261201/evidence/r5.md).

Current-main recertification: [47380534523](https://github.com/a8851625/openetl-go/actions/runs/47380534523)
at `17824157b97317dbe6b10434356c96b919e7d43b` passed all 25 preserved-candidate cases,
seven paths/28 checks, multi-table136 and first-sync108/core17. Its source checks passed except the old
root certificate binding; that failure propagated to source and Delivery aggregates (35/38 successful,
not a complete CI pass). The complete original artifact `candidate-certified-47380534523-1`
(15864347362) was downloaded and `release_candidate.py verify` returned
`Candidate assets and mandatory results verified`, exit0. Original root/path metadata hashes were
checked before copying; strict binding, release asset scan and diff check then passed, exit0.
Final main full gates remain mandatory after this rebind. Source/snapshot image and metadata hashes
are recorded in [ROADMAP main recertification](./ROADMAP.zh.md#当前-main-再认证2026-12-05).
These snapshot assets are not substituted for the independent original-tag publication assets.

### Actual beta.23 publication (2026-12-05 Asia/Shanghai)

[Release run46705345325](https://github.com/a8851625/openetl-go/actions/runs/46705345325)
attempt2 is `completed/success`, 38/38 jobs passed, at the unchanged original tag/source
`3c02cbeeb1efe8dd3cad5e4a66ff6a08aa473467`. The actual
[GitHub prerelease](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.23)
is not draft and was published at `2026-12-04T17:19:17Z` (2026-12-05 local date).
Its complete bundle, all ten default/extism archives, metadata, checksums and promotion receipt
were downloaded independently after publication. All 17 GitHub-reported asset digests match the
downloaded bytes; extracting the published bundle and running the unchanged candidate verifier
also checked every preserved asset, case log and probe hash.

| Published binding | Actual SHA256 / receipt | Result |
| --- | --- | --- |
| candidate.json | `37b505c5f473d20c56368047dcd35466a7ef6df854841cc6a7fddaa8636b4179` | passed |
| certification.json / 25 mandatory cases | `001863e425bf87e01da2636e513ded7e9f50d4a44ff3af9ecee88512fdecd632` | passed |
| connector-evidence.json | `e963ad4bf375051fc6e4f662271557319321964fcaad5c20f6a53c5a1fa5d8c7` | passed |
| candidate-bundle.tar.gz | `ac79ed7f298cb8193f4373110302c25e854f6af25c260cd752cd5df0ae0d93dd` | passed |
| checksums.txt / all 10 archive bytes | `dbc7789ee99709c7b22fb7040636cf9032cd6fc3eef230fdbb3701b21ada5bdf` | passed |
| promotion.json | `022c02aad5eec497a421ff201937775933e5d35e67eff4e1de9dfc1bcb578e9e` | passed |
| image configuration | `sha256:3cbc23fe460a8964147043d424e2b4d57af4a63e74689be816cf4c9c17f7070a` | passed |
| /app/openetl-go | `cb589ea1b28d1793d74c919f444ac4d9b3da75d03f9d134067d26b433cce4d89` | passed |
| immutable registry image | `ghcr.io/a8851625/openetl-go@sha256:64d02e63d336e2f2bb7395a6b02d2c19c94a4d726493f9b54759db00c286931f` | passed |

Independent commands after publication:

- `gh release download v0.2.12-beta.23 -D /tmp/openetl-rr1-r5-release-assets` then
  `python3 /tmp/openetl-rr1-r5-audit-release.py /tmp/openetl-rr1-r5-release-assets /tmp/openetl-rr1-r5-tag-candidate /Users/Admin/Documents/workspace/sync-canal-go/hack/release_candidate.py`
  → `Published bundle, 10 archives, metadata, checksums and promotion binding verified; exit 0`.
- Comparing each downloaded file's SHA256 to `gh release view --json assets` →
  `17 GitHub asset digests independently verified; exit 0`.
- Native Podman host pulled the immutable digest with `--platform linux/amd64`, saved its actual
  configuration via the existing image helper and read `/app/openetl-go` with `sha256sum`.
  Config and executable equal the published certificate, exit0. The initial default-arm64 pull
  failed with exit125 because this image index has no arm64 entry; this is retained as an
  architecture boundary, not relabelled as a pass or service outage.
- Same-tag resource artifact15863533477 was downloaded and `bench_baseline.py --check` with
  the unchanged policy and enforcement returned `Measurements valid; size budgets passed;
  observation warnings: 0`, exit0. Docker/Podman conformance passed; valid controlled low-policy
  enforcement failed as intended and observation rollback warned with nonblocking exit.

Measured Dockerfile default on native Linux/amd64, standalone SQLite, 2 CPU and 1GiB runtime limit:
binary64.37MiB, uncompressed layers140.90MiB, median start-to-health0.301s, idle RSS51.04MiB,
restored start0.292s. Original v3 report SHA256
`bdf9fa835730eaca436ad6f2aaaca0511cd5d53caa9f4b60be78400338043ae7`.
This benchmark image and the independently built release candidate retain their respective IDs;
these observations do not certify throughput, distributed mode or other capacity profiles.

Public notes include the storage matrix, resource scope, checkpointed at-least-once/RTO boundary,
backup/key/permission/TLS steps, whole-pipeline resync pause, amd64-only container and separate
arm64 archives, external readiness certificate mounting, unchanged maturity and pending UI-E research.
The uploaded notes were read back and compared to their exact source text (SHA256
`d0db9d90fb1093b08352d4086c11eaf24014b18237f016222d76a1b11d1cba5d`). Final main
[run47385660580](https://github.com/a8851625/openetl-go/actions/runs/47385660580) at
`83b4cf76d82c1d5abcf5f67d33ad2a8027bcdbee` is `completed/success`, 38/38 passed including
source aggregate, all 25 candidate cases and Delivery. Its certified job printed
`Candidate certification passed: 25 mandatory cases; seven tagged path artifacts`.
Publication and current-main evidence are independently satisfied.

### RR1.5 delivery record

Round1/5 closed; PR-2-RR1/RR1.5 delivered. A1–A7 are mapped to actual evidence in the
[roadmap acceptance matrix](./ROADMAP.zh.md#rr15-发布验收与当前剩余项). No other primary item was claimed.

Change inventory (20 files from the 21e3acb continuation baseline):

- `hack/e2e-postgres-cdc.sh`: readiness and fixture SQL use final MySQL TCP service; real local
  and saved-candidate PostgreSQL CDC CRUD/idle/restart/TRUNCATE checks passed.
- Iteration `tasks.md`, `evidence/r5.md`, `r5-main-attempt1-pg.json/.log.gz`,
  `r5-pg-fixture.json/.log.gz`: claim/current-state pointers, original failed bootstrap log and
  bounded local check with explicit image/scope. Compressed raw hashes were verified; snapshots retained.
- Seven `docs/evidence/*.json` path reports and
  `internal/etl/server/evidence/connector-evidence.json`: copied original current candidate evidence
  after full-asset/case-hash verification; no fabricated rebind or allowlist change.
- `docs/ROADMAP.zh.md`, `docs/iterations/README.md`, `docs/release-checklist.md`:
  current status, acceptance, exact candidate/publication receipts, residual scope and handoff.
- `CHANGELOG.md`, `CHANGELOG.zh.md`: actual publication date, independent verification and tested
  container architecture boundary. Published notes also state readiness certificate mounting.

Regression surface: the change affects test-fixture bootstrap; application/source/checkpoint/DLQ,
SQL schema, secret/key handling, UI assets, connector descriptors, maturity and gate exemptions were
not edited. Adjacent real PostgreSQL CDC behavior and the entire original source/SQL storage/frontend/
resource/25-case matrix passed on final main; native/HTTP recovery and original failure history remain
covered and retained. No evidence from standalone is used to certify distributed or user research.

Closeout validation: strict evidence binding, release asset scan, original raw-log hashes, published
notes readback and `git diff --check` are checked after the final bookkeeping edits. Only existing
allowed documentation paths change after certification; the tag and published image/archives remain
unchanged. No required acceptance check is skipped or blocked for RR1.5.

Verdict: DELIVERABLE. Residual operating boundaries are at-least-once replay, stable keys/source
versions, whole-pipeline resync pause, amd64-only published container, independent arm64 archives and
external readiness binding. UI-E participants and CH-C5–C8 priority decisions remain outside this item.

## v0.2.12-beta.24 preparation (2026-12-06 Asia/Shanghai)

The user authorized committing IT-12, PR to main, merge and the next beta release.
[PR #17](https://github.com/a8851625/openetl-go/pull/17) includes persisted run errors,
explicit standalone resource budgets/backpressure and safe bounded diagnostics.
Metadata migrations add error fields and diagnostic events; backup format4 reads v1/v2/v3.
Keep the pre-upgrade backup and original encryption key; older binaries cannot read v4.

The preserved snapshot at `1f294d41aaef88b3ae0659d97ddd87134579313c` completed all25 mandatory cases and seven paths in
[run47539063457](https://github.com/a8851625/openetl-go/actions/runs/47539063457).
The new history/UI checks and four native/HTTP single/multi-table diagnostic timelines passed.
Doris fixture readiness now waits for reported available storage before DDL; the original
missing multi-table total file and empty-disk failures remain in PR history.
The complete certified artifact15941287320 was downloaded and the unchanged
`release_candidate.py verify` returned `Candidate assets and mandatory results verified`, exit0.
All raw log/probe/archive/image bindings were checked before copying its16-script manifest
and seven path files to the root evidence locations. This run is35/38 overall: the old root
path manifest failure propagated to source/Delivery aggregates. It is not a final PR CI pass.

| Preserved snapshot binding | SHA256 / value | Result |
| --- | --- | --- |
| candidate.json | `fa030b2261c0d7324271f6717aeada4ef641a3b6ab20dfcfa45b97ea1e030a73` | passed |
| certification.json / 25 cases | `c1c98f7e6818b634a1da6ac1a5d7a897acea9fa160118ca409b07fe1efad06cb` | passed |
| connector-evidence.json | `b1e23e8ad55b5acb02192664007c75ae9c7f1803e9e62c5061217c92adba4be6` | passed |
| Image config | `sha256:e319be1c0fb2b817a06313e0371513bbfcfa04e9ac44b87fab0d2f9d22cc552f` | passed |
| Linux/amd64 executable | `29273d8b7f4ee0627544eb7b2ec01ca5304e2636f469caa18c979d33dd611f0d` | passed |

The snapshot version `0.2.12-beta.23-SNAPSHOT-1f294d4` is a preparation artifact, not the beta.24
publication asset. Final PR/main gates, independent beta.24 tag build/certification/promotion,
actual prerelease downloads and both registry aliases remain mandatory. No gate allowlist
or source-binding exemption was added. Post-certification records use the existing allowed
ROADMAP/release-checklist bookkeeping paths. At-least-once, best-effort events and connector
maturity remain unchanged; local IT-12 capacity curves are workload observations.

### beta.24 source gate failure and bounded beta.25 repair

PR17 merged into85e6aa199c16177582df191b93b9ea673a51733f. PR47542574777 and
main47544528484 each passed38/38. The immutable beta.24 tag source run47546489060
failed integration: `TestParallelRunnerPauseResumeRebuildsRuntime` returned completed
after successful Pause. No candidate or publication followed; the run is9/13 success.
The tag is not moved.

A deterministic test reproduced last-child completion before the parent pause state
was claimed; another reproduced late cancellation of a replacement generation.
The bounded repair claims paused under the parent mutex, captures the generation/cancel,
preserves child failure and leaves checkpoint/sink durability unchanged. IT12-R1 remains
active and now publishes beta.25 after new PR/main/tag certification. The original
tag failure and failed regression output remain retained.

Repair verification (Go1.24.13 Linux/arm64 container): three deterministic pause/generation/
failed-child tests plus the existing pause/resume lifecycle test passed100 consecutive
race iterations (68.523s). Full pipeline/orchestrator/server race packages passed
63.844s/5.442s/204.777s. Frontend31/31, typecheck/build and candidate verifier20/20 passed;
diff check passed. New beta.25 candidate, PR/main/tag and actual publication are still pending.

### beta.25 certified preparation and evidence rebind

[PR #18](https://github.com/a8851625/openetl-go/pull/18) source
`4e37181c1bb3dbf36fd091894c3887cbeb903ef6` completed all25 mandatory cases in
[47549246059 attempt2](https://github.com/a8851625/openetl-go/actions/runs/47549246059/attempts/2).
Attempt1 was cancelled after the p1-references artifact download stalled for24 minutes;
that scenario had not run. Its33 successful jobs and cancellation logs remain historical.
The complete attempt2 is35/38: only the old root manifest and its two aggregate gates failed.
Source/race/integration, three storage profiles, frontend, resource budgets and every
candidate case passed. The five run-history/UI assertions and four native/HTTP single/multi-table
diagnostic timeline assertions passed. No gate policy or exemption changed.

The complete artifact15947385147 (1,533,717,948 bytes) was downloaded. The unchanged
`python3 hack/release_candidate.py verify --dir <artifact>` printed
`Candidate assets and mandatory results verified` with exit0, checking archives, image,
raw logs/probes and all case bindings before copying its16-script connector manifest
and seven stable path JSON files unchanged into their existing root locations.

| Preserved preparation binding | SHA256 / value | Result |
| --- | --- | --- |
| candidate.json | `b7b8b57f43b3d275ad7f94ca48b8a51a014d86a8c720017ac8ea341cba2b7f06` | passed |
| certification.json / 25 cases | `bb3062dd40ca2c8d98acebf69d5c36a4a756930a1e06e75e5eecd314e5b1059b` | passed |
| connector-evidence.json | `0a4a0c460e8fe69c5f9365d25a6037481f5e78e26fef10533ad44034758e9ef4` | passed |
| Image config | `sha256:8d94304449623494509b338d9f1258fd6835c34845d1d89a64ccd3a2fe7ed939` | passed |
| Linux/amd64 executable | `67008765c79eba53b043b95ed33ce31299dbca2bd9a4e86bfde4ca6dda73034a` | passed |

Version `0.2.12-beta.24-SNAPSHOT-4e37181` identifies this PR preparation artifact.
IT12-R1 remains active, Round1/5. A new full PR gate after the evidence rebind,
main gate, independent beta.25 tag build/certification/promotion and actual17-asset/
registry verification remain required. This snapshot does not certify the tag image.

### beta.25 fixture failures and bounded beta.26 prerequisite repair

PR18 merged into `2d1cf778f2b8f4fe8a907035ed74b1d546a5c2f3`; PR47555818985 and
main47557607537 each passed38/38. The immutable beta.25 release run47559396739
attempt1 and attempt2 each ended35/38, with no certification/promotion/publication.
Attempt1 failed before ETL launch while granting MySQL privileges: local socket unavailable,
strict correctly rejected missing fixture paths (original command log SHA256
`9ec8e3de020ffdac2c3c3dbe0c79643b84d23dc4804be970fd6605caee172f78`).
Attempt2 passed tagged paths but PostgreSQL target DDL encountered
`FATAL: the database system is shutting down` after a socket-based readiness probe
(original command log SHA256 `0a600c06f0764f370fa4c20a78d5650bc65596dd4100a69645c6525b16086e12`). All other jobs passed; no gate was weakened.

Round: 1/5; Roadmap item: IT12-R1; Result: active; next beta: v0.2.12-beta.26.
Bounded increment R1-SQL: a fixture may be admitted only after an authenticated TCP query
returns its expected result; MySQL bootstrap additionally confirms TCP GRANT/FLUSH completion.
Scope: e2e/harness MySQL startup and its readiness unit tests, e2e-mysql-postgres wait_pg
and SQL timeout diagnostics, PostgreSQL readiness regressions in the existing candidate verifier test,
version pins, bilingual release notes, ROADMAP/checklist, later actual evidence rebind.
Non-goals: production source/sink behavior, checkpoint/DLQ semantics, connector maturity,
new cases or gate exceptions. Dependencies: existing MySQL8/PostgreSQL16 fixtures and full CI.
Acceptance: 1) empty successful exec output cannot claim readiness; transient failures retry
within the bound and timeout retains diagnostics; 2) real cold starts confirm TCP SQL and
privilege acknowledgement; 3) all25 preserved-candidate cases and PR/main/tag gates pass,
then actual17 assets and both registry aliases verify. Bootstrap GRANT is idempotent;
rollback changes fixture startup only and preserves both failed immutable tags.

Local prerequisite checks (Go1.24.13 Linux/arm64 container): all four MySQL bootstrap
regressions passed100 race repetitions (`go test -race -tags=e2e ./internal/etl/e2e/harness
-run TestMySQLBootstrap -count=100`, 2.043s). The existing candidate verifier now runs23
unit tests, including PostgreSQL empty-success, failed-result and timeout-diagnostic
regressions; all passed. Shell syntax and diff checks passed.

Actual delayed cold-start probes passed6/6 (three MySQL8 plus three PostgreSQL16).
Each PostgreSQL temporary socket admitted the old probe while TCP was rejected;
the final shipped wait function admitted only authenticated `analytics:etl` queries.
Every MySQL startup confirmed TCP SELECT1, the complete GRANT/FLUSH acknowledgement
and both replication privileges. PG wait function SHA256
`e6e870fcf177c2d88b37df1d33c9e1970aee272a5bf2453fdafad51ba5c897de`. Local image IDs:
MySQL `b7e118f56c5963e079252e0d6e2978c9c010eb7fc7aaaec100e367796b5dd08f`; PostgreSQL `c05eced0bdb41ea9b95a656472a6aa4d50cad0d8a2e33d14eb1c53fd6204f2ae`.
These are fixture startup tests on native arm64 with bounded tmpfs and three-second
initialization delays because the local container filesystem had123MB free; they
are not beta.26 application/image certification or workload capacity evidence.
Frontend31/31, typecheck and build passed; lint has the existing29 warnings and0 errors.
New source/candidate PR, main, tag and actual published bytes remain required.

### beta.26 certified preparation and evidence rebind

[PR19](https://github.com/a8851625/openetl-go/pull/19) source
`bb3066dea37702fe91f224ec102e796652484b0a` completed all25 mandatory cases in
[47565811955](https://github.com/a8851625/openetl-go/actions/runs/47565811955).
The repaired MySQL tagged paths and MySQL→PostgreSQL case passed. All five history/UI
and four native/HTTP single/multi-table diagnostic timeline assertions passed.
The complete run is35/38: only the stale root manifest and its two aggregates failed.

The complete artifact15952412551 (1,534,016,679 bytes) was downloaded; the unchanged
`python3 hack/release_candidate.py verify --dir <artifact>` printed
`Candidate assets and mandatory results verified`, exit0. Its16-script connector manifest
and seven path JSON files were copied unchanged into the existing root evidence paths,
after checking archives, image, raw logs/probes and all execution/source bindings.

| Preserved preparation binding | SHA256 / value | Result |
| --- | --- | --- |
| candidate.json | `bc41e7c22f50c4caf8a713f2621427b002e8d0cc042632d7fd919f935f1ae1f6` | passed |
| certification.json / 25 cases | `f3b8369c75decfc3c2d83ee4de98e3e6a8c383966ff8360621dbf8f086acc91f` | passed |
| connector-evidence.json | `abcaa91b5f2851655df498b22730933d346cc88a5c785fc7ae92a72be9624b19` | passed |
| Image config | `sha256:57d4357ad13dda528e3a3d534e0d4894d615d06406a3fb6acbd048b50cd0a6ff` | passed |
| Linux/amd64 executable | `8ccd1bb96cdf086360ca3e1ec1dc5778da0f92cc07deea30645db2e14028b0a3` | passed |

Version `0.2.12-beta.25-SNAPSHOT-bb3066d` identifies preparation only. IT12-R1 remains active,
Round1/5. The next checks are full PR/main gates after this metadata rebind,
independent beta.26 tag build/certification/promotion, and actual17-asset/both-registry
verification. All25 mandatory cases and the exact descendant policy remain unchanged.
