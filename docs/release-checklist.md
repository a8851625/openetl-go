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
