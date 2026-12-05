# Diagnostic events (standalone)

`GET /api/v2/events?pipeline_id=<UUID>&after=0&limit=100` returns an authenticated,
ascending insertion-cursor timeline. Obtain the stable pipeline UUID from the pipelines
API. `next_after` is the last returned ID; use it for the next page. `has_more` means a
full page was returned, so one additional empty page is possible. `limit` is 1..1000.
Expired/evicted rows leave cursor gaps; this API is not a snapshot or a durable audit log.

Events contain UUID `pipeline_id`, `run_id`, optional `run_history_id`/`batch_id`,
`kind`, `outcome`, fixed error `code`, counts/attempt, and SHA256 summaries only.
There is no message, DSN, config, source position, table name or business payload field.
Target/source-node names appear only as `target_sha256`. Event timestamps are emission
time; insertion IDs order persistence, not cross-source business causality.

## Actual boundaries

- `start` means an execution attempt was accepted after its durable run-history row.
  An immediate startup failure has a separate `end/failure/startup_failed`.
- `sink_ack` is emitted when Write or the sink's partial-batch contract confirms
  delivery. It precedes receipt validation and checkpoint storage. A receipt failure
  still prevents checkpoint progress; an ack event does not certify the receipt.
- `checkpoint/success` means local checkpoint Save returned success. Its digest covers
  the complete persisted position/envelope. External-source acknowledgement failure
  produces `checkpoint/failure/checkpoint_ack_failed` after that local save.
- Runtime sink retry events mark actual attempts after the first; source read retry
  marks a scheduled retry. Connector-internal retries are not enumerated.
- `dlq/success` follows durable capture, including retry recovery of a previously
  failed capture. `dlq/failure` means capture failed; it does not imply data loss.
- Replay uses a new operation run/batch and a `linked_id` derived from
  SHA256(pipeline UUID + stored DLQ record hash). Capture, replay ack and successful
  removal share this link, even after process restart or identity preparation.
  `replay/success` follows durable acknowledged-row cleanup. Cleanup-only retry does
  not emit a new sink ack. This link is an explicit association, not reuse of the
  original batch UUID, which need not survive a crash.
- `pause`/`stop` means the runtime call and observed-state persistence succeeded;
  final `end` follows Done. `resume` starts a new run UUID/history row.
  `checkpoint_reset` follows the quiescent generation-fenced reset.

A linear checkpoint may cover several batches and names its last contributing batch.
A budgeted DAG checkpoint covers the contiguous completed source prefix and names the
last contributing target batch; the digest covers all retained sink receipts. Local
shards share a run UUID and use independent batch UUIDs. A lifecycle operation outside
an active run can have history ID 0. Source retry before batch creation has no batch ID.

## Bounds and incomplete evidence

Defaults: retention **24h**, **10000 rows per pipeline**, queue **256**, successful
batch events **1/10**. The deterministic tenth batch is selected; a sampling decision applies to ack/checkpoint for the same batch.
Failure, DLQ/replay and lifecycle events are offered without sampling. The SQL writer
atomically inserts/prunes within the per-pipeline cap; expired rows are pruned at
startup/every minute, on insert and excluded from listings. Idle sweeps also apply a lowered row cap to existing/restored pipelines. Backups preserve retained
rows, their exact IDs and timestamps; restore does not resample them during maintenance.
On runtime startup, the active retention/cap policy is applied again.

```yaml
etl:
  diagnostics:
    retention: 24h
    maxRows: 10000
    queueSize: 256
    sampleEvery: 10
```

Environment overrides: `ETL_DIAGNOSTICS_RETENTION`, `ETL_DIAGNOSTICS_MAX_ROWS`,
`ETL_DIAGNOSTICS_QUEUE_SIZE`, `ETL_DIAGNOSTICS_SAMPLE_EVERY`. For a bounded incident
reproduction, use sampleEvery=1 and verify the observer counters. All values must be
positive; maxRows<=1000000 and queueSize<=10000. Successful batch sampling reduces
storage, so absence of a checkpoint/ack pair is not evidence the operation did not occur.

The exporter never waits for SQL on the business path. Queue overflow drops events;
storage errors drop that attempted event and increment save_failed. There is no durable
outbox or retry promise. Graceful shutdown drains within the caller's deadline and
cancels remaining saves; SIGKILL can lose queued events and terminal history. Sampling,
queue drops, failed saves, retention and eviction all reduce completeness. Do not infer
"no write", "no replay" or exactly-once from a missing event. Keep business-key/version
reconciliation, durable checkpoints/DLQ and at-least-once sink semantics authoritative.

`GET /api/v2/resources` and event listings include observer queue, enqueued/saved,
sampled_out/dropped/invalid/save_failed/purge_failed counters. Health component
`diagnostics` degrades on current storage errors or any process-lifetime drops/invalid
inputs. Save recovery clears the current save error; cumulative counters stay visible.
Prometheus `etl_diagnostic_*` exposes these counters/gauges and
`etl_diagnostic_events_total{kind=...}` counts saved events. Counters reset on restart;
retained SQL events survive. Unknown storage errors return API503 without exposing raw
DB errors. Observer failure does not move or suppress any business checkpoint/ack.

## Incident procedure

Filter the stable pipeline UUID; use run_history_id for the corresponding execution.
Find the last checkpoint digest and its batch, then compare later sink_ack/retry/DLQ
and linked replay events. Check observer counters before judging any gap. Reconcile
the target by business keys/versions and inspect actual checkpoint/DLQ APIs when evidence
is incomplete. Export that cursor page and run history for an incident report; neither
contains a full business payload. For an ACK→checkpoint crash, expect possible replay
and idempotent absorption, or the explicitly configured append duplicate boundary.

Migrations36/37 add the table and indexes on SQLite/MySQL/PostgreSQL. Backup format4
includes diagnostic_events in paging, inventory, failure-atomic restore and sequence
advancement; v1/v2/v3 remain readable. Stop all writers/exporters for maintenance.
Downgrade leaves the table intact; the older binary ignores it and cannot read a v4
backup. Keep a compatible pre-upgrade backup before downgrade. No connector maturity
or distributed event-completeness claim follows from standalone acceptance.
