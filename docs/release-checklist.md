# Release Checklist (P5)

Use this checklist before cutting a release candidate or production tag.
It binds CI evidence, resource baseline, storage matrix, and residual risks.

## v0.2.13 formal publication (active, 2027-01-03 Asia/Shanghai)

The user explicitly authorized the formal release, superseding the unpublished
beta.28 target within the existing #11 scope. See the [claim and evidence](./stable-0.2.13-certification.md).
The final source must pass the complete main Test and its independent `v0.2.13`
tag Test, with every job and all three aggregates successful. `release-stable.yml`
consumes only the tag's saved certified bundle; `release.yml` excludes this tag.
All prior source/candidate/strict/size gates remain, with three additional
official previous-stable v0.2.9 maintenance cases (31 total). Stable readback
requires non-draft/prerelease=false, exactly 17 assets and identical independently
read GHCR aliases `0.2.13`/`v0.2.13`. It never rebuilds or pushes image latest.

The v0.2.9 drill uses the released old executable to initialize the old schema,
seeds and compares every old column across 11 metadata tables, upgrades/reopens
with the candidate, restores its backup into an isolated store and reopens the
PRE-upgrade physical copy/dump with the old executable. Plugin bytes and original
keys must accompany the dump. Beta.27 retains its existing logical-backup drill.
These are offline maintenance checks, not business-pipeline or deployment RTO/RPO
certification. Final tag and published-byte receipts remain pending until real runs.

Formal support is standalone and certified paths; distributed/remote drain,
MaxCompute, third-party plugins and external UI research retain their existing
limits. No connector maturity upgrade is part of this release.
The failed immutable v0.2.12 tag is retained and unpublished; the committed UI
assets and a clean rebuilt-assets check close that prerequisite. See
[its preserved failure record](./stable-0.2.12-certification.md).

## beta.28 authorized preparation (2026-12-29)

#11 has explicit user authorization for `v0.2.12-beta.28` prerelease only.
The implement node prepares and locally commits the release path; it does not
push, create a tag/Release, publish GHCR or deploy. The current pre-change main
`3ac62aabfe51e8165d6b016900a4f242e64546a6` has
[Test 52332110922](https://github.com/a8851625/openetl-go/actions/runs/52332110922),
44/44 completed+success, verified via run and paginated current-attempt jobs APIs.
This run cannot certify the next PR head or final merged source.

The previous PR #36 head `d6c14c9ece2a11257926726da936cd030068f082`
failed [Test 52429914585](https://github.com/a8851625/openetl-go/actions/runs/52429914585)
attempt 1: 39 jobs succeeded and five failed. The Debezium mandatory case reached
`runtime_close_failed` after broker restart; its remaining assertions did not run.
The recovery helper now returns a distinct process-restart result for that error.
The case restarts the original application container once, retaining its image,
checkpoint and DLQ mounts, then still requires the original recovery, rebalance,
MySQL retry and DLQ replay assertions. Other failures and a second close failure
remain failures. This is the existing API remediation, not a successful in-process
resource-close claim. The new exact head must pass the full Test before delivery.

After ordinary PR delivery, certify the final main and its independent tag with
two full Test runs, including all three aggregates and every job. `test.yml`
now triggers on the beta.28 tag; the tag retains the existing non-snapshot
GoReleaser build. `release-beta28.yml` waits for those exact-source runs and
downloads only the tag's preserved `candidate-certified-<run>-<attempt>` bundle.
The generic Release caller remains for other tags. No original Test job,
strict rule, allowlist, budget, or publication permission is removed or weakened.
The publication/retry callers add only `actions: read` to download the independent
Test artifact; existing contents/packages write scopes are unchanged.

`python3 hack/beta28_release.py prepare --dir <empty-dir> --source <40-hex-SHA>`
checks current main/tag, current attempts and all jobs, artifact expiry, version,
BuildCommit/frozen inputs and bundle/certificate consistency. Publication
requeries authority before mutation and verifies all existing REQUIRED cases,
three beta.27 SQL maintenance paths, 16 connector records, seven tagged paths,
ten default/extism archives/executables, image archive/config and original logs.
Snapshot, stale, failed, skipped, cancelled or mismatched evidence blocks release.
Promotion consumes those saved bytes, never rebuilding or relabelling them.

The Release must be non-draft/prerelease with exactly 17 assets: ten archives,
checksums.txt, candidate-bundle.tar.gz, candidate-bundle.sha256, candidate.json,
certification.json, connector-evidence.json and promotion.json.
The uploaded checksums.txt comes from the certified candidate.json checksum_file.path;
publication regression checks all 17 asset arguments, existing files and SHA256
with both the Actions gh command and an absolute platform gh shim.
Only GHCR aliases
`0.2.12-beta.28` and `v0.2.12-beta.28` are pushed; latest is untouched. Run
`python3 hack/beta28_release.py readback --dir <saved-dir> --output <new-separate-dir>`
to independently download all Release assets and read both registry aliases,
immutable manifest/index, config and layer blobs over HTTPS. Compare original
SHA256/executables and rootfs diff IDs, including layer replacement/whiteouts.
Container cache and push output cannot substitute for this readback. Preserve
`readback.json`, raw API/download/blob evidence and source/tag Test receipts in
the publication artifact. An image-only retry must first compare the original
Release bundle against its unexpired tag Test artifact, then repeat registry
readback without rebuilding.

Final PR/main/tag runs, publication time, asset/digest hashes and actual readback
remain unverified in this local slice. Update this file, ROADMAP, CHANGELOG and
beta28-certification only with the subsequent real receipts; do not mark beta.28
released/delivered/GA before certification and readback succeed. Preserve
at-least-once ACK/checkpoint replay duplicates, metadata backup and original
encryption keys; rollback pairs the old binary with the old backup and promises
neither new-format readability nor deployment RPO/RTO. Historical local Podman
socket refusal, unverified remote/distributed drain, UI-E blocked_external and
MaxCompute deferred remain explicit. See [the record](./beta28-certification.md).

## 1. Code gates (pipeline-enforced — not manual checks)

Since IT-1/T1.1 + T1.2 (roadmap RA-4) these gates run inside the reusable
workflow `.github/workflows/_gate.yml`; its aggregated `gate-passed` job requires
every source gate. `test.yml` also requires the exact-candidate gate in
`delivery-passed`. `release.yml` requires both gates before publication; beta.28
uses the complete independent Test and its saved bundle as described above. A beta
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
here (IT-1 spec 交付约束 1). Callers: `test.yml` (main/PR/beta.28 tag) and `release.yml`
(other tag pushes, followed by build → exact-candidate certification → promotion).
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

Current explicit assessment: [ga-assessment-2027-01-02.md](./ga-assessment-2027-01-02.md)
(standalone may claim production ready; project-level and distributed remain beta
until the release-candidate recertification loop completes). Update this link on
each assessment.

## 10. Sign-off

| Role | Name | Date | Notes |
| --- | --- | --- | --- |
| Implementer | | | |
| Reviewer | | | |
| Release tag | | | |


## v0.2.12-beta.27 publication

Current status (2026-12-12): `delivered`, Round: 1/5 closed. PR #20 and PR #21 are
merged. [v0.2.12-beta.27](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.27)
is a published prerelease with 17 independently verified assets. Both the final
main and independent tag workflows passed 38/38. Podman cleanup completed after
publication and published-byte verification, with recoverable data backups.

```text
Round: 1/5 closed
Roadmap item: C7-R1 (explicitly authorized bounded publication follow-up)
Profile/path: standalone; existing source/candidate/platform/registry matrix
Objective: merge FR-C1/C7, publish a new certified beta and remove unused Podman resources
Eligibility: user authorization; PR #20/21 exact heads passed 38/38; C7 acceptance delivered
Scope: version/npm/example pins, bilingual changelog and delivery evidence; exact existing release workflow; ownership-based Podman cleanup
Non-goals: new runtime/features, CH-C8/UI-E, maturity changes, tag rewrites, bypassed gates, deleting protected data
Acceptance: 1) ordered merges and preserved ancestry; 2) final main 38/38; 3) independent beta.27 certification/promotion; 4) actual17 assets/both GHCR aliases; 5) recoverable cleanup and protected-resource readback
Evidence: main48940809520; tag48942571837; independent release/candidate audits and cleanup inventories
Result: delivered
Residual/follow-up: no mandatory publication/cleanup gap; protected regular/external containers remain; no new roadmap claim
```

| Criterion | Exact evidence | Result | Residual or boundary |
| --- | --- | --- | --- |
| Ordered PR merges with certification ancestry | PR #20 merge `14fef13a4fef17557a8e99acabe391ae04d94588`; PR #21 merge `6396fde1600e15d26f4585c2c08428103658efe0`; both ancestors of release source `81ec54b8abc489674b12dcf071e6e1ff2d6c0463` | passed | Earlier exact PR heads passed 38/38; PR #21's merge tree matched its tested tree |
| Final main source, strict evidence, candidate and Delivery | [run48940809520](https://github.com/a8851625/openetl-go/actions/runs/48940809520),38/38 success on `81ec54b`; independent 135-file audit of artifact 16602893092 | passed | All25 cases, 7 paths and 16 connector records retained; no case/allowlist/budget change |
| Immutable tag and independent non-snapshot certification | Annotated tag `v0.2.12-beta.27`, tag object `e92589a9c95bf5c345caf6a6d1abf3221a3f4b93`, source `81ec54b`; [Release run48942571837](https://github.com/a8851625/openetl-go/actions/runs/48942571837),38/38 | passed | Actual candidate version 0.2.12-beta.27; promotion job did not rebuild |
| Actual GitHub prerelease assets | Independent download of 17 assets; every GitHub digest, checksums, 10 platform archives,502102303-byte bundle, certificate and promotion receipt verified; `release_candidate.py verify` passed | passed | Published2026-12-12 07:10:02 UTC; non-draft prerelease |
| Both actual GHCR aliases and executable | `0.2.12-beta.27` and `v0.2.12-beta.27` share registry manifest `sha256:02f52b8cf039b381cb2135ee6a5ad74116fbdd852ff073c56fcc44d953a5fe3d`; config and compressed/uncompressed layers and executable match certification | passed | Container platform Linux/amd64; arm64 uses platform archives; stable `latest` unchanged |
| Recoverable unused-data backup | Full gzip/tar read and SHA256; 199 volumes, 191569 files, 16918801202 logical bytes; 2286918083-byte private archive | passed | Numeric ownership, ACLs/xattrs and sparse files retained; caches excluded from data backup |
| Container/volume/image cleanup and protected readback | 29 containers and 202 volumes removed; all 202 native volume directories absent; 124 visible rootless image IDs and 1 rootful image removed; 477 rootless image-store entries removed, including intermediate images | passed | 12 regular containers, 3 unknown external build containers, 12 data volumes and 10 referenced images preserved; rootful store has no containers/images/volumes |
| Actual storage reclamation | VM used bytes 105880825856→17784115200; reclaimed 88096710656 bytes (82.05GiB); available 88894533632 bytes (82.79GiB); native `sudo fstrim -v /var` succeeded | passed | Trim's reported discarded ranges are not an additional reclaimed-space claim; shared VM remains running |

### Published identities

- Candidate SHA256: `3d69875ce59277d7a7e1dcd1c13d2036091edf4fbc2cdfcd2b5a15ea229e5a53`.
- Certification SHA256: `312875b835df5c3a3a88c0e6476fcb08e8e89beffbdd3318f84507c86092f4e2`.
- Connector manifest SHA256: `938b4a857d4b388bb561bec00faa4341fc6c160421b6b20c724ac85af39a4d58`.
- Promotion receipt SHA256: `1ca623c37764c80c66b064bfdaae54b761acef33e1e9c2b93af19aa0cc00446e`.
- Bundle SHA256: `b30a5d137b69868fd5c0d33544ffaf81f1e562b862b47e2e433c6df181a6012e`.
- Image config: `sha256:a78f91229ea9b4a3178b9570d54476b1adb501c3a324ea183ac163161427dada`.
- Image/archive executable SHA256: `2a36193d9bbb0d4d455bd8fdeb853314b11a3fac42f87ed6d1ce8c4de7a168e4`.

### Preparation and original failure records

[Preparation run48937579482](https://github.com/a8851625/openetl-go/actions/runs/48937579482)
on `2d2e723` retained 33 passing jobs. The expected old-certificate rejection and
Kafka broker-restart recovery failure blocked collection. Its single-job retry
never executed the case because the attempt2 build artifact was absent. Both
attempts remain visible; neither is passing evidence.

The fresh full [run48938864492](https://github.com/a8851625/openetl-go/actions/runs/48938864492)
on `148fccb07a9a5cd67e8f064ebb130cb1ef4b651f` passed 35/38: all source checks
except the old embedded certificate, all 25 candidate cases, 7 paths, 16 records,
readiness and collection passed. The three failures were the old-certificate
check and its two aggregates. Kafka recovery passed on the unchanged runtime,
and passed again in final main and the independent tag certification.

Its certified artifact 16602735774 was independently audited: 135 metadata/case/
probe files, then the complete 1538641455-byte ZIP, platform archives, image,
executable and bundle. Provider SHA256:
`dac376daaa02c6abc754e0d0687f8095397ff494a9a7e8be8a09c47452e66d4f`.
The embedded manifest and seven root path JSON files on `81ec54b` are exact
copies of that artifact. Candidate SHA256:
`73e5b02c88a0a9429defc8037da2d0edce5694ece60e5cfb4e597c2e480f3cbf`;
certification SHA256:
`f5cd28123e75cc6d6c74ae25fc554d9794f5e83e7f15f6a207e5dabeea1ac213`;
manifest SHA256:
`688a73f8bbfa51b16847bb3331acd9c701798b4619dc7766b0a251f3335ac523`.
No commit/digest/time field was rewritten. Snapshot preparation did not certify
the beta.27 executable; the immutable tag built and certified its own assets.

### Cleanup evidence and recovery

Private inventories, scripts, backup, original failure logs, final readback and
recovery instructions remain under `.test/beta27-publication-20261212/`, outside
Git and release assets. Backup SHA256:
`8b4ee5dbe5b57dbec9cba40eda4587673cbafdd85816119e3c1b50e74ec3dafd`.
The archive contains data, so keep the directory private. Recovery instructions
are in its `RESTORE.md`; original container/volume metadata is retained alongside.

The original Podman removal calls returned permission errors after removing the
selected registrations. Exact API-reported residues were reconciled: 15 container
scratch directories, 168 already-backed-up orphan volume directories and 55 image
scratch directories. Native deletion checked the exact owned paths, symlinks,
mounts, remaining references and protected resources; no graphroot reset,
blanket storage deletion or ownership rewrite was used. The original image prune
also refused an image referenced by an external build container. Final readback
proved that all 10 remaining images are referenced by the 12 regular/3 external
containers, so these are preserved rather than forced away.

This closeout changes only existing allowed bookkeeping documents after the
certified tag. Version/npm/examples are 0.2.12-beta.27. Upgrade limits remain:
backup 7 reads 1–6, migration 41 adds cutover proofs, rollback needs retained source
history and business-key/version replay absorption. Delivery stays at-least-once;
standalone/local parallel drain is certified, remote drain remains unproven.
CH-C8 is not claimed, UI-E external research remains independently blocked,
MaxCompute is deferred, and connector maturity is unchanged.

## CH-C7 standalone delivery record

Original pre-merge engineering record (2026-12-12): `delivered`, Round: 5/5 closed. Draft
[PR #21](https://github.com/a8851625/openetl-go/pull/21) depends on open FR-C1
[PR #20](https://github.com/a8851625/openetl-go/pull/20). R1–R4 engineering slices
and R5 are delivered. The original source/candidate/Delivery gates passed38/38
on6024843 in [run48928851214](https://github.com/a8851625/openetl-go/actions/runs/48928851214).
The fixed [spec](./iterations/CH-C7-drain-rollout/spec.md),
[plan/tasks](./iterations/CH-C7-drain-rollout/tasks.md) and
[acceptance matrix](./iterations/CH-C7-drain-rollout/evidence/acceptance.md) preserve
requirements, evidence and residual boundaries. This section holds the final
run/commit/artifact identities and authoritative R5 close record.

| Required scope | Evidence | Result / residual |
| --- | --- | --- |
| C7-A1–A6 engineering acceptance | R1–R4 targeted/full race, 16 real HTTP/native linear/local-shard/SQL-backend combinations, final image repeats and 7 embedded UI checks | passed at engineering scope; standalone only |
| Backup7 fidelity and original volume budgets | R5 three-backend NULL/empty/encrypted-proof atomicity; each history table100037 rows, full SQL hashes and original RSS budget | passed locally and in GitHub on29eba93; independent three-backend result/artifact hashes verified |
| Periodic checkpoint cancel/drain recovery and source session lifetime | `r5-periodic-drain-race.log`, source lifetime red/green, original recovery UI21 checks and unchanged MySQL30ms timeout retry | passed locally; original PostgreSQL/Debezium e2e and two C7 multi-table/local-shard fault paths passed on the corrected engineering image |
| Original S3 fault/replay/reset path | `r5-s3-outage-local.log`, task-owned MinIO fixture | passed locally; five transient DLQ rows, actual replay/delete recovery; not a release certificate |
| Original source gate matrix | [run48928851214](https://github.com/a8851625/openetl-go/actions/runs/48928851214) on6024843; earlier failures retained | passed all10 source jobs and Gate aggregate; current metadata descendant accepted without a policy/allowlist change |
| Corrected lifecycle acceptance and real paths | pipeline97.817s, server288.503s (fresh MySQL/PostgreSQL fixtures), orchestrator4.621s; real CDC/native and snapshot+CDC/HTTP two-table/two-shard fault checks37 each | passed locally; failed stale-key and conflicting local harness attempts are retained |
| Preserved candidate,25 mandatory cases,7 tagged paths, strict manifest/readiness | Same original Test workflow on6024843; candidate-certified-48928851214-1; canonical29eba93 evidence retained | passed25/25 and7/7; both runs'135 metadata/case/probe files verified; canonical root certificates/16 records match the emitted artifact; strict accepts6024843 |
| Original Delivery aggregate and exact PR head | Test / Delivery Passed (aggregated), run48928851214 | passed38/38 on6024843; final bookkeeping descendants change only existing allowed documentation paths; current PR head's original checks remain visible in PR #21 |
| Final diff, documentation and owned resources | `git diff --check`, full canonical artifact audit, owned-resource-cleanup.json | passed;11 fixture containers,2 networks, service3290,2 tunnels, loop0 mount and task sparse image removed; private audit/candidate artifacts retained, shared default VM not stopped/reset |

Frozen candidate provenance (all from actual GitHub artifact16596212135):

| Identity | Value |
| --- | --- |
| Source | `29eba934737ba58b53217ae728cabe67ea06d442` |
| Artifact | [candidate-certified-48924725124-1](https://github.com/a8851625/openetl-go/actions/runs/48924725124/artifacts/16596212135),1538616741 bytes |
| GitHub artifact digest | `d482f4f88846869151ebccbeab034a345ccafe1b1e213d1c8ff682e0bc6438a4` |
| candidate.json SHA256 | `bb204586a9ba3ef8b883e7d7e5bfd62aa5314fab31554b8daf05cc2cfee974fb` |
| certification.json SHA256 | `811bde94fdc80419636230b2fb2e6d0002cfd224536460df480c450664c088dc` |
| connector manifest SHA256 | `4cc147c36812d1f73017230ad2e8f272457d0702ee70c7b612d391199584e349` |
| Image configuration | `sha256:85f37770bfe6dec5d4092e901f53eb4c7163585c922fef017010d86ce4007271` |
| Image/default Linux executable | `326eaa397a772d9b17da1b47d5f00db055dbef213cab959613b263498aadf4df` |
| Candidate bundle SHA256 | `0c22782c9ee21b64f9d4bc17db4fc04a1486eb1a69325faa8628e27bbc957ad5` |
| Certification window |2026-12-12T03:30:48Z–03:41:11Z |

CI completed full archive/platform/image verification before certification. The
local metadata audit checked every case/probe result, command/artifact SHA, identity
and tagged path via CRC-checked reads of that immutable GitHub ZIP. A whole ZIP
download initially ended with EOF; resumable range download then matched the entire
GitHub artifact digest, and full local candidate verification passed all platform
archives, image configuration/labels, executable hashes,25 cases and bundle SHA.
No source file, case, allowlist or budget
changed during the evidence rebind. Do not call the old35/38 run Delivery passed.

Final exact-head6024843 evidence (CI38/38 and135 locally audited metadata/case files):

| Identity | Value |
| --- | --- |
| Artifact | [candidate-certified-48928851214-1](https://github.com/a8851625/openetl-go/actions/runs/48928851214/artifacts/16598225645),1538604591 bytes |
| GitHub artifact digest | `ec9f2abf6aa23883f854292f0e699a7084d66ea290d83c9adfd1dc6b3071f2e2` |
| candidate.json SHA256 | `1ba46da74dc6428f19a34f2b257a2cec4ace7587bfbc3147daebf15812e6f46f` |
| certification.json SHA256 | `af39add2c33d8ea8f0c4c8c5b21a5ed63aebf8d92aab176d9ca9522fc4097086` |
| Generated manifest SHA256 | `643981bd4d6be02659c0b881f8e87d0e6828bc2fe557d841e4962aa2454d6487` |
| Image configuration | `sha256:ac4466c875ed7b0cf4a9e31e8a1edc6b4008e13d4fa3598089c0db71044f1bd8` |
| Image/default Linux executable | `37ecb091c79f9c891302905315c6ead2048621b168720f78b2a38ac014233c6b` |
| Bundle SHA256 | `64739ee0b6702593928b45730ecef7aef246a6507201aa6b1ab5fb3d13791f0a` |
| Certification window |2026-12-12T04:16:07Z–04:22:15Z |

C7-A1–A7 all passed at their stated acceptance scopes; no mandatory C7 skip/block
remains. Canonical source29eba93 and metadata descendant6024843 are distinct,
truthful identities; the root manifest/path certificates keep the actual canonical
source rather than changing their commit field after the fact. The final closeout
changes only ROADMAP, iteration index and this existing allowed delivery record.
The fixed C7 spec/plan/tasks and engineering matrix refer here for current status.

No merge/release or maturity upgrade. At-least-once, business-key/source-version
duplicate absorption, retained source logs and private cutover proof remain required.
Both business targets are retained; there is no cross-target transaction or implicit
checkpoint reset. Distributed drain/nonzero shard tolerance is not certified.
UI-E external-user research stays blocked; CH-C8 and MaxCompute priority is unchanged.
Do not claim a sixth round or another implementation item in this delivery.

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

## v0.2.12-beta.26 publication handoff (2026-12-06 Asia/Shanghai)

[Published prerelease](https://github.com/a8851625/openetl-go/releases/tag/v0.2.12-beta.26) at `2026-12-05T22:09:39Z`;
immutable source `f6c36b9ce43c6b5018b048a7ad931f4f416e43ac` is the PR19 main merge.
[PR17](https://github.com/a8851625/openetl-go/pull/17) delivered H1/C5/C6,
[PR18](https://github.com/a8851625/openetl-go/pull/18) repaired parallel pause generations,
and [PR19](https://github.com/a8851625/openetl-go/pull/19) required confirmed SQL fixture startup.
All original failed runs and immutable beta.24/.25 tags are retained; those versions
were not published. The latest result below supersedes the historical preparation states.

| Acceptance criterion | Exact evidence | Result | Residual |
| --- | --- | --- | --- |
| Commit/PR and main pass both source and preserved-candidate gates | PR19 [47568728213](https://github.com/a8851625/openetl-go/actions/runs/47568728213), main [47570682115](https://github.com/a8851625/openetl-go/actions/runs/47570682115), each38/38 | passed | none |
| Tag independently builds once, certifies all25 cases and promotes preserved bytes | [47572277722](https://github.com/a8851625/openetl-go/actions/runs/47572277722),38/38; certification/promotion receipts in the published bundle | passed | none |
| Actual prerelease, all17 assets and both GHCR aliases match certified source/config/executable | independent download, GitHub digests, checksums, bundle verify and compressed/uncompressed layer hashes; verified `2026-12-05T22:22:11.564651+00:00` | passed | none |
| SQL startup admits real authenticated TCP results and completed grants | four Go1.24.13 bootstrap tests ×100 race,23 verifier tests,6 delayed native-arm64 fixture cold starts, repaired paths in all25 tag cases | passed | no fixture failure remains in the final certified run |
| Docs/API/persistence/metrics/backup/maturity claims agree | run-history/diagnostic/config/OpenAPI documents; source/race/three storage gates; history UI and four diagnostic timeline checks | passed | preserve the limits below |

Independent command: `python3 .test/it12/verify_release.py v0.2.12-beta.26
f6c36b9ce43c6b5018b048a7ad931f4f416e43ac .test/it12/beta26-published`.
Actual output: `Candidate assets and mandatory results verified`;
`Published prerelease verified: 17 assets, 25 candidate cases, both registry aliases
[exit code: 0]`. The downloaded bundle verified with the unchanged repository validator.
The actual tag connector manifest and seven tagged path records were then copied unchanged
into their existing root evidence paths; no descendant-policy or case exemption was added.

| Publication binding | SHA256 / value |
| --- | --- |
| candidate.json | `f240a74aa4c62b571181d8fb1601ab8f24fb541e301531ed5ba91c69fbb76224` |
| certification.json | `264bce84ab80eef0000a7eba22e58f8fff8ebb0f0b05082a5a45b1c67e807649` |
| connector-evidence.json | `93489c51aa591967f3e98183c154f512e79192fc7501b5eb6efa7a1898d60a6b` |
| promotion.json | `4936b14226df70601e43bca0f6ff802035f00f625df5436338024b0f7a0a7cf2` |
| Image configuration | `sha256:e014fcfc15df1ab7d6955b3de81a370fe7ee056f08b30c7c02e6632b88b00ea4` |
| Linux/amd64 executable | `a745a049a0413e7f0bd887923364ce4efd2b3a3e96d4fccee770e1c71aaa1704` |
| Both registry OCI index digests | `sha256:fdc57dc466a250e12ba145581948116d4b552522ea494b54318fc0f1aca9a9d5` |

Both `ghcr.io/a8851625/openetl-go:0.2.12-beta.26` and
`ghcr.io/a8851625/openetl-go:v0.2.12-beta.26` were independently resolved. Actual config
bytes, every compressed layer digest and uncompressed rootfs diffID, and `/app/openetl-go`
matched the certificate. The index has Linux/amd64 plus an attestation entry; no arm64
container entry is published. Ten default/extism platform archives are provided separately.

| Actual downloaded asset | SHA256 | Result |
| --- | --- | --- |
| `candidate-bundle.sha256` | `dc79ba45c0a2ef7819a662534002095a2bd19ec80b3db3c2fa89c6e336123245` | passed |
| `candidate-bundle.tar.gz` | `df6138da031b95caffe12f9a1a432cebf8c7545db87b61b307d231ed5acca28b` | passed |
| `candidate.json` | `f240a74aa4c62b571181d8fb1601ab8f24fb541e301531ed5ba91c69fbb76224` | passed |
| `certification.json` | `264bce84ab80eef0000a7eba22e58f8fff8ebb0f0b05082a5a45b1c67e807649` | passed |
| `checksums.txt` | `fde8082cab778f8d4f1a3fe7703e2e6fad5f36a87d70acd1acc1dc5823486b89` | passed |
| `connector-evidence.json` | `93489c51aa591967f3e98183c154f512e79192fc7501b5eb6efa7a1898d60a6b` | passed |
| `openetl-go-extism_0.2.12-beta.26_darwin_amd64.tar.gz` | `6caba5602a1cbc7a30fb89e11aa22bb32ad308cef0a6975b52c997a8795b8a08` | passed |
| `openetl-go-extism_0.2.12-beta.26_darwin_arm64.tar.gz` | `9186200a6a4438f4ffb388206623e2f2b2453e4ec5e5dd45b5dfbaed9b6f6f1c` | passed |
| `openetl-go-extism_0.2.12-beta.26_linux_amd64.tar.gz` | `da117058dee2188a5ba47f285a2a9dac9a7bab19583e60bd3f2a863ddd751742` | passed |
| `openetl-go-extism_0.2.12-beta.26_linux_arm64.tar.gz` | `f35a9ccf77d1d410ddf385624655e91508da85214489f38418e4a11352f93f3d` | passed |
| `openetl-go-extism_0.2.12-beta.26_windows_amd64.zip` | `04e0f4f087e40d96cd5b9d6ce5d976248c52ccc0fd7a8c2320576f476d7c2fa4` | passed |
| `openetl-go_0.2.12-beta.26_darwin_amd64.tar.gz` | `09b1fd3f8b3a73233cbd1530028fa6def45a727290558dc1e47cc79ffd91f061` | passed |
| `openetl-go_0.2.12-beta.26_darwin_arm64.tar.gz` | `3166aff1f2cf01c08fbf005804448e78ae7fbe3de831cdac7074eaccb3474b07` | passed |
| `openetl-go_0.2.12-beta.26_linux_amd64.tar.gz` | `ea85e8891476cf5f8ff85b9227d5d821ec2fc1fd7d124fec56e3b69cda943fbe` | passed |
| `openetl-go_0.2.12-beta.26_linux_arm64.tar.gz` | `c7a6bf74867d88ef9d3d0b72cc1e40943f0ca57cbc7326de5781a1cc8c544d62` | passed |
| `openetl-go_0.2.12-beta.26_windows_amd64.zip` | `ea5dd930bebb221c4409863c0e78ae4b9b1bca92036e6b88ed8c653c732c5205` | passed |
| `promotion.json` | `4936b14226df70601e43bca0f6ff802035f00f625df5436338024b0f7a0a7cf2` | passed |

Regression surfaces checked: parent/child pause, completion and replacement generation;
run-start/end persistence and restart; SQLite/MySQL/PostgreSQL migrations and backup fidelity;
source positions, sink acknowledgement, crash/restart/checkpoint-reset/DLQ replay and duplicate
absorption; observer sampling/retention/error visibility; and the real refreshed Schedules UI.
The final tagged paths passed all four native/HTTP single/multi-table diagnostic assertions,
and p1-health passed all five persisted history/UI assertions.

Delivery remains at-least-once. Use business keys/source versions and idempotent sinks to
absorb replay. Diagnostics are sampled/bounded/best-effort; crashes can lose queued events
or unsaved terminal history. Resource budgets account retained-record JSON/raw charges,
not arbitrary allocator/RSS isolation. Historical IT-12 capacity curves remain specific
workload observations; the tag resource gate covers packaging/startup/restore size budgets.
Connector maturity and distributed-profile claims are unchanged. Back up metadata and keep
the original encryption key before upgrading; format4 reads1–3, older binaries cannot read4.

```text
Round: 1/5
Roadmap item: IT12-R1
Profile/path: standalone; three SQL metadata backends; CH native/HTTP single/multi-table; existing release matrix
Objective: IT-12 is merged to main and the new beta's published bytes match complete certification.
Scope: existing IT-12 implementation, bounded pause/SQL-fixture prerequisites, version pins and evidence.
Non-goals: C7/C8, new connectors, distributed/maturity upgrades, changed delivery/observer semantics.
Acceptance: 1) PR/main complete; 2) independent tag certification/promotion; 3) actual17-asset/registry byte verification.
Evidence: exact PR/main/tag runs above, published receipts/checksums/bundle, independent command output, inventory below.
Result: delivered
Residual/follow-up: no mandatory gap; no next roadmap claim. Keep documented delivery, upgrade and platform limits.
```

<details>
<summary>Complete change inventory: PR17 / PR18 / PR19 (229 unique paths)</summary>

H1 = persisted run errors; C5 = resource budgets/backpressure; C6 = diagnostic events; R1 = beta publication. Inventory comes from the actual PR17 files API and PR18/PR19 merge diffs.

| Path | Change set | Purpose |
| --- | --- | --- |
| `CHANGELOG.md` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `CHANGELOG.zh.md` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `README.md` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `README.zh.md` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `docs/ROADMAP.zh.md` | PR17, PR18, PR19 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/candidate-release.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/diagnostic-events.md` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `docs/etl-config-schema.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/evidence/ch_dedup_crash_window.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/ch_dedup_crash_window_multitable.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/kafka_envelope_roundtrip.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/mysql_cdc__mysql_upsert.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/mysql_snap_cdc__ch_rmt.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/mysql_snap_cdc__ch_rmt_composite_pk.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/evidence/schema_contract_enforcement.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `docs/iterations/IT-12-runtime-operations/evidence/.gitattributes` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-closeout.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-final-race.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-provenance.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-static.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-ui-artifact.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-ui-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-ui-invalid-profile.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/continuation-ui-startup.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-artifacts.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-backup-orchestrator-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-history-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-lifecycle-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-race-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-race-three-backends.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-targeted-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-targeted-retry.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-targeted.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-ui-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-ui-retry.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-ui.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-web-build.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1-web-tests.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r1.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-acceptance.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-race-all.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-recovery.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-source-recovery-fix.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-targeted-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2-targeted.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r2.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-debug.delivery.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-enforce.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-gate-tests.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-key-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-parse-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-partial-vm-disk.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-preflight-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-probe.error.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-probe.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-probe.startup.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-vm-disk-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity-warning.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-capacity.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-conformance-attempt1.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-conformance.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-conformance/ch_dedup_crash_window.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-conformance/ch_dedup_crash_window_multitable.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-curve.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-dag-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-dag-retry.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-dag.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-image-build.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-multitable-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-multitable-final/ch_dedup_crash_window_multitable_http.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-multitable-final/ch_dedup_crash_window_multitable_native.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-race.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-recovery-attempt1.error.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-recovery-attempt1.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-recovery-attempt1.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-recovery.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3-recovery.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r3.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-backup-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-build.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-compile.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-compile2.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-dag-acceptance.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-dag-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-openapi.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-race-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-server-acceptance.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-server-race-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-storage.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-storage.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-storage.mysql.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-storage.postgres.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4-targeted.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r4.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity-before-idle-cap.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity-before-idle-cap.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity-enforce.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity-gate-tests.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity-warning.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-capacity.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance-before-idle-cap.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance-before-idle-cap/ch_dedup_crash_window.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance-before-idle-cap/ch_dedup_crash_window_multitable_http.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance-before-idle-cap/ch_dedup_crash_window_multitable_native.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance/ch_dedup_crash_window.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance/ch_dedup_crash_window_multitable_http.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-conformance/ch_dedup_crash_window_multitable_native.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-curve.csv` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-curve.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-idle-cap-final.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-idle-cap-repro.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-before-idle-cap.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-host-tmp-permission-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-layer-copy-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-storage-peak-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-vm-disk-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build-vm-temp-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-image-build.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery-before-idle-cap.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery-before-idle-cap.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery-uid-fixture-failed.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery-uid-fixture-failed.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-recovery.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-storage.json` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-storage.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-storage.mysql.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5-storage.postgres.log` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/r5.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/evidence/release-beta24.md` | PR17 | IT-12: preserve original acceptance results, capacity/recovery observations and failure evidence. |
| `docs/iterations/IT-12-runtime-operations/plan.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/iterations/IT-12-runtime-operations/spec.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/iterations/IT-12-runtime-operations/tasks.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/iterations/README.md` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/openapi.yaml` | PR17 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/release-checklist.md` | PR17, PR18, PR19 | H1/C5/C6/R1: define runtime/API/upgrade contracts and retain roadmap/release acceptance evidence. |
| `docs/run-history.md` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `hack/check-resource-capacity.py` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `hack/cmd/resource-capacity-proxy/main.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `hack/diagnostics_storage_conformance.py` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `hack/doris-backend-ready.sh` | PR17 | R1: require real reported fixture disk capacity before Doris certification DDL. |
| `hack/e2e-doris-source-order.sh` | PR17 | R1: require real reported fixture disk capacity before Doris certification DDL. |
| `hack/e2e-doris.sh` | PR17 | R1: require real reported fixture disk capacity before Doris certification DDL. |
| `hack/e2e-mysql-postgres.sh` | PR19 | R1: exclude the temporary PostgreSQL socket server through authenticated TCP SQL readiness and retain timeout diagnostics. |
| `hack/health_ui_e2e.py` | PR17 | R1: preserve candidate validation and full browser/connector certification requirements. |
| `hack/release_candidate.py` | PR17 | R1: preserve candidate validation and full browser/connector certification requirements. |
| `hack/resource_capacity.py` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `hack/resource_recovery.py` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `hack/run_history_ui_e2e.py` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `hack/test_release_candidate.py` | PR17, PR19 | R1: reject incomplete/mutated release evidence and false SQL/Doris fixture readiness. |
| `hack/test_resource_capacity.py` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/consts/consts.go` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `internal/etl/core/core.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/diagnostics/event.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/diagnostics/stream.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/diagnostics/stream_test.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/e2e/harness/containers.go` | PR17, PR19 | C6/R1: preserve fixture evidence and require actual MySQL TCP query/grant acknowledgement, with retry/cancellation/timeout regressions. |
| `internal/etl/e2e/harness/mysql_readiness_test.go` | PR19 | C6/R1: preserve fixture evidence and require actual MySQL TCP query/grant acknowledgement, with retry/cancellation/timeout regressions. |
| `internal/etl/e2e/path_ch_dedup_crash_test.go` | PR17 | C6/R1: exercise native/HTTP single/multi-table diagnostics on the preserved candidate. |
| `internal/etl/e2e/path_ch_dedup_multitable_test.go` | PR17 | C6/R1: exercise native/HTTP single/multi-table diagnostics on the preserved candidate. |
| `internal/etl/e2e/path_diagnostics_test.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/orchestrator/convert.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/orchestrator/dagrunner.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/orchestrator/diagnostics.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/orchestrator/diagnostics_test.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/orchestrator/executor.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/orchestrator/resource_budget.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/orchestrator/resource_budget_test.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/orchestrator/run_history.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/orchestrator/run_history_test.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/orchestrator/scheduler.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/pipeline/diagnostics.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/pipeline/metrics.go` | PR17 | C5/C6: expose budget and observer state through metrics. |
| `internal/etl/pipeline/parallel.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/pipeline/parallel_test.go` | PR18 | R1: deterministic last-child, replacement-generation and failed-child pause regressions. |
| `internal/etl/pipeline/pipeline.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/pipeline/resource_budget.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/pipeline/resource_budget_test.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/pipeline/runner_iface.go` | PR17, PR18 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/pipeline/spec.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/resourcebudget/admission.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/resourcebudget/budget.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/resourcebudget/budget_test.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/server/dag_validation.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/server/diagnostics.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/server/diagnostics_test.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/server/dlq_replay_identity.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/server/evidence/connector-evidence.json` | PR17, PR18, PR19 | R1: bind mandatory connector/path certification to the actual source and executable. |
| `internal/etl/server/lifecycle.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/server/resources.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/server/resources_test.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/server/run_history.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/server/run_history_test.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/server/server.go` | PR17 | H1/C5/C6/R1: integrate lifecycle, budget accounting and diagnostic observations with the existing runner contract. |
| `internal/etl/source/file.go` | PR17 | C5: freeze JSONL byte positions so read-ahead cannot skip unacknowledged records after restart. |
| `internal/etl/source/file_test.go` | PR17 | C5: freeze JSONL byte positions so read-ahead cannot skip unacknowledged records after restart. |
| `internal/etl/storage/backup/backup.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/backup/conformance_test.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/backup/export.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/backup/restore.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/backup/restore_atomic_fidelity_test.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/conformance_backends_test.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/conformance_test.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/diagnostics.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/storage/diagnostics_test.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/storage/mysql/mysql.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/postgres/postgres.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/run_error.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/storage/run_error_test.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/storage/run_history_migration_test.go` | PR17 | H1: persist run errors/remediation, migration fidelity and restart/UI verification. |
| `internal/etl/storage/sqlstore/backup.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/sqlstore/backup_reader.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/sqlstore/diagnostics.go` | PR17 | C6: safe bounded lifecycle events, retention/backup/API visibility or their conformance tests. |
| `internal/etl/storage/sqlstore/store.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/storage/storage.go` | PR17 | H1/C6: SQL persistence, three-backend migration/conformance and format4 backup/restore fidelity. |
| `internal/etl/telemetry/resources.go` | PR17 | C5: budget/admission/backpressure contracts, visibility or controlled capacity/recovery verification. |
| `internal/etl/telemetry/telemetry.go` | PR17 | C5/C6: expose budget and observer state through metrics. |
| `internal/etl/telemetry/telemetry_test.go` | PR17 | C5/C6: expose budget and observer state through metrics. |
| `resource/public/assets/index-BNxM4qzJ.css` | PR17 | H1: regenerate the production Schedules UI assets. |
| `resource/public/assets/index-BgDikA4_.css` | PR17 | H1: regenerate the production Schedules UI assets. |
| `resource/public/assets/index-Doye7LC1.js` | PR17 | H1: regenerate the production Schedules UI assets. |
| `resource/public/index.html` | PR17 | H1: regenerate the production Schedules UI assets. |
| `web/package-lock.json` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `web/package.json` | PR17, PR18, PR19 | R1: pin the beta version and document release/upgrade boundaries. |
| `web/src/SchedulesPage.tsx` | PR17 | H1: expose persisted run errors and remediation in the Schedules UI and translations. |
| `web/src/i18n.ts` | PR17 | H1: expose persisted run errors and remediation in the Schedules UI and translations. |

</details>

## BETA-NEXT-R1 candidate follow-through

The proposed next version is `v0.2.12-beta.28`; no publication is claimed here.
Run the three added `beta27-*` cases through the exact-candidate ledger in addition
to all existing mandatory cases and seven tagged paths. Preserve the official old
archive checksum/source, candidate hashes and command logs. The new tests cover
offline upgrade/reopen, isolated restore, old-backup rollback, SQL failure atomicity
and corrupt plugin artifact rejection. Real plugin continuation, DLQ replay and
wrong-key startup/recovery, deployment RPO/RTO and final platform/build-variant
certification must also pass before release acceptance.

Require the exact PR head's Test aggregates and all jobs to complete successfully.
Then certify the final tag without snapshot mode, promote the preserved bundle
without rebuilding, and independently read back release archives/checksums and
registry digest/config/executable. Release authorization remains separate; this
slice neither creates a tag nor publishes assets.

## beta.28 prepublication reconciliation

Current reconciliation (2026-12-28): main
`9567a9de843bc61be38ed2b4e7469d7d65d866df` is PR #34's merge; PR #32/#33/#34
are merged. Platform LoopForge items #12/#13/#14/#16/#17 are delivered per the
task input. [Test 52140993302](https://github.com/a8851625/openetl-go/actions/runs/52140993302)
has 41 successful / three failed jobs; strict connector binding is still failed.
PR #29 is superseded/closed and was not merged. Its covered fixes remain in main.

The bounded repair incrementally connects each Test run's complete non-snapshot
engineering candidate to the source Gate. The exact PR/main source builds fresh
`0.2.12-beta.28` bytes without tags, certifies all mandatory cases, and retains
16 connector records / seven paths with raw hashes and execution identities.
Gate re-executes its original tagged suite and verifies the full candidate before
running the unchanged strict checker against that source's new evidence. Existing
permissions, binding allowlist, jobs and tagged-release configuration are retained.
The original checked-in certificate and failure history remain historical evidence.
The final PR head and subsequent merge-main Test must each complete **all** jobs
successfully; this is pending, and a failed main needs a bounded follow-up.
Under openetl-delivery rev20, verify judges PASS and deliver performs the ordinary
merge. This does not authorize publication. Beta.28 remains unpublished; UI-E is
`blocked_external`, remote/distributed drain is uncertified, MaxCompute `deferred`.

See [the exact-head evidence, identity differences and executable checks](./beta28-certification.md).
PR #24/#25 acceptance is merged; final non-snapshot publication certification
is outstanding. Historical snapshot bundles must not be relabeled as beta.28.
