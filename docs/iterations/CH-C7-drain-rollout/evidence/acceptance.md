# CH-C7 final acceptance (pending)

Round: 5/5. CH-C7 remains active. R1–R4 have passing evidence at their stated
scope. The current source, all original25 exact-candidate cases, source job
matrix and Delivery aggregate must pass before the item can be delivered.

No original gate, case, allowlist or budget has been removed or changed.
No merge/release or sixth increment is authorized by this round. FR-C1 #20
remains the visible dependency; UI-E research and CH-C8 priority are unchanged.

GitHub run and preserved candidate provenance will be reconciled here after
actual completion. R4 local images are not substituted for release candidates.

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
was accurate and was not reclassified as a successful drain; retry that exact
case without competing build load. S3 local repetition and new original GitHub
source/25-case candidate/Delivery remain pending. CH-C7 stays active.
