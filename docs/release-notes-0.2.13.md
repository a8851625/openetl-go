# OpenETL-Go v0.2.13

OpenETL-Go is a lightweight, self-hosted CDC/ETL runtime built around `Source -> Transform -> Sink`. This formal release supports the standalone production profile and the explicitly certified paths. YAML, API and UI operate the same pipeline spec.

## Highlights

- Create a first database sync through the connection/table wizard; recover the same submission after a lost response and retry startup without creating a second pipeline.
- Run MySQL snapshot+CDC and verify current business data, including multiple tables, empty sources, target permissions and schema preflight. Persist bounded verification summaries across refresh/restart, with explicit stale/unknown results.
- Preserve sink acknowledgement, checkpoints and DLQ through crash/restart, dependency outages and replay. ClickHouse source-order versions and MySQL upsert absorb supported replays.
- Drain local pipelines/shards before atomic spec/target rollout; preserve checkpoint and encrypted rollback proofs, visible resource-close failures and generation-safe health.
- Persist run errors and bounded diagnostic events; expose production health, audit, retention, metrics and calibrated binary/image size budgets.
- Ship committed frontend assets rebuilt from the current source; fail the source gate if rebuilding changes tracked or untracked assets.
- Read optional legacy SQL NULL task error fields safely during task lookup/dispatch and paged backup, preserving real errors and the underlying SQL value.
- Enforce Plugin ABI v1 protected-path declarations and per-call limits while retaining ordinary legacy-plugin compatibility.
- Build, certify and publish the same saved bytes. Independent main/tag Test runs cover every source gate, 31 mandatory candidate cases, seven tagged paths, 16 connector records and all ten default/extism platform archives. The publication receipt independently verifies all 17 Release assets and both GHCR version aliases.

## Installation and verified scope

Use `ghcr.io/a8851625/openetl-go:0.2.13` or `:v0.2.13`, preferably pinned to the digest in `promotion.json`. No floating image `latest` alias is published. The container certification covers Linux/amd64; the ten archives provide default/extism executables for Linux and macOS amd64/arm64 and Windows amd64.

Standalone metadata uses SQLite, MySQL or PostgreSQL. Both primary production paths are certified with failure/recovery scenarios: MySQL CDC -> MySQL upsert and MySQL snapshot+CDC -> ClickHouse with stable business keys, source-order versions and ReplacingMergeTree. Other connector combinations retain their individual descriptor/path maturity and constraints.

## Upgrade and rollback

Stop pipelines, retain source history and back up metadata plus plugin artifacts and the original encryption key before upgrading. The release candidate must pass the official beta.27 offline upgrade/restore/rollback drills and the previous stable v0.2.9 schema upgrade/reopen, isolated restore and physical old-backup rollback drills on all three SQL backends. These are maintenance fidelity checks, not deployment RTO/RPO measurements or arbitrary historical-version compatibility.

Migration 41 and backup format 7 retain private rollout proofs and read supported older backup formats. Old binaries are not promised to read the new backup/schema. For v0.2.9, retain a physical SQLite copy or MySQL/PostgreSQL dump made while the old runtime is stopped, together with its plugin files and original key; rollback restores that PRE-upgrade backup and uses the old binary. For beta.27, retain the old logical backup and its matching binary. Never restore an old binary directly onto a newly migrated database or automatically copy/delete business tables.

## Delivery and residual boundaries

- Delivery is checkpointed **at-least-once**. A crash between sink ACK and durable checkpoint can replay batches; stable business keys, upsert/source versions or explicit deduplication must absorb duplicates. Append paths retain their documented duplicate boundary.
- RPO is the last durable checkpoint; recovery depends on process restart, source/sink reconnection and retained source history. Standalone is a single point of failure; no multi-active HA or fixed deployment RTO is promised.
- Fanout is not a cross-sink transaction. Destructive schema drift and unsupported combinations remain fail-closed or require an explicit documented opt-in.
- Distributed/master-worker and remote drain remain beta/unverified for this formal standalone claim. MaxCompute remains experimental and writer-disabled; third-party plugin determinism is not proven by an author declaration.
- Diagnostic sampling is best-effort; record budgets do not isolate arbitrary process RSS. External first-run user research remains outstanding, so no user success-rate or time-to-first-sync improvement is claimed.

See the attached `candidate.json`, `certification.json`, `connector-evidence.json`, `promotion.json` and checksums, plus [the release checklist](https://github.com/a8851625/openetl-go/blob/v0.2.13/docs/release-checklist.md) and [certification record](https://github.com/a8851625/openetl-go/blob/main/docs/stable-0.2.13-certification.md).
