# 本轮执行证据

日期2026-12-23；源码 `dbbdf73c5a96e977f97b63b840d00da3e77b5fae`。Go在仓库根运行，npm在web运行。以下是真实命令退出码与输出摘录；完整临时日志不提交。最后修改只有文档，产品源码未变。

## go

`go test -count=1 -v ./internal/etl/server ./internal/etl/storage/...` → exit 1

```text
# golang.org/x/text/unicode/bidi
open /private/tmp/loopforge-openetl/go/pkg/mod/golang.org/x/text@v0.25.0/unicode/bidi/bidi.go: no such file or directory
# golang.org/x/sync/semaphore
open /private/tmp/loopforge-openetl/go/pkg/mod/golang.org/x/sync@v0.15.0/semaphore/semaphore.go: no such file or directory
FAIL	github.com/a8851625/openetl-go/internal/etl/storage [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/backup [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/factory [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/mysql [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/postgres [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/sqlite [build failed]
FAIL	github.com/a8851625/openetl-go/internal/etl/storage/sqlstore [build failed]
FAIL
```

## race

`go test -race -count=1 -run 'Submission|FirstRun|Verification|Recovery|RunHistory|ConnectionReference|MetricsAndHealth' -v ./internal/etl/server` → exit 1

```text
# github.com/a8851625/openetl-go/internal/etl/server
/private/tmp/loopforge-openetl/go/pkg/mod/github.com/!click!house/clickhouse-go/v2@v2.23.0/contributors/contributors.go:26:12: pattern list: no matching files found
# github.com/a8851625/openetl-go/internal/etl/server
/private/tmp/loopforge-openetl/go/pkg/mod/github.com/!click!house/clickhouse-go/v2@v2.23.0/resources/meta.go:33:12: pattern meta.yml: no matching files found
# github.com/a8851625/openetl-go/internal/etl/server
/private/tmp/loopforge-openetl/go/pkg/mod/golang.org/x/net@v0.40.0/publicsuffix/table.go:63:12: pattern data/children: no matching files found
# github.com/a8851625/openetl-go/internal/etl/server
/private/tmp/loopforge-openetl/go/pkg/mod/google.golang.org/protobuf@v1.34.2/internal/editiondefaults/defaults.go:11:12: pattern editions_defaults.binpb: no matching files found
FAIL	github.com/a8851625/openetl-go/internal/etl/server [setup failed]
FAIL
```

## vet

`go vet ./internal/etl/server ./internal/etl/storage/...` → exit 1

```text
/private/tmp/loopforge-openetl/go/pkg/mod/github.com/!click!house/clickhouse-go/v2@v2.23.0/contributors/contributors.go:26:12: pattern list: no matching files found
/private/tmp/loopforge-openetl/go/pkg/mod/github.com/!click!house/clickhouse-go/v2@v2.23.0/resources/meta.go:33:12: pattern meta.yml: no matching files found
/private/tmp/loopforge-openetl/go/pkg/mod/golang.org/x/net@v0.40.0/publicsuffix/table.go:63:12: pattern data/children: no matching files found
/private/tmp/loopforge-openetl/go/pkg/mod/google.golang.org/protobuf@v1.34.2/internal/editiondefaults/defaults.go:11:12: pattern editions_defaults.binpb: no matching files found
```

## web

`npm test` → exit 1

```text
node:internal/modules/cjs/loader:1520
  throw err;
  ^

Error: Cannot find module 'typescript'
Require stack:
- /Users/Admin/loopforge-workspace/runs/run-1797950158987426561/workspace/openetl-go/web/tests/load-typescript.cjs
- /Users/Admin/loopforge-workspace/runs/run-1797950158987426561/workspace/openetl-go/web/tests/dlq-replay-result.test.cjs
    at Module._resolveFilename (node:internal/modules/cjs/loader:1517:15)
    at wrapResolveFilename (node:internal/modules/cjs/loader:1071:27)
    at defaultResolveImplForCJSLoading (node:internal/modules/cjs/loader:1095:10)
    at resolveForCJSWithHooks (node:internal/modules/cjs/loader:1122:12)
```

## install

`npm ci` → exit 0

```text
To address issues that do not require attention, run:
  npm audit fix

To address all issues (including breaking changes), run:
  npm audit fix --force

Run `npm audit` for details.
npm warn allow-scripts 2 packages have install scripts not yet covered by allowScripts:
npm warn allow-scripts   esbuild@0.21.5 (postinstall: node install.js)
npm warn allow-scripts   fsevents@2.3.3 (install: (install scripts present))
npm warn allow-scripts
npm warn allow-scripts Run `npm approve-scripts --allow-scripts-pending` to review, or `npm approve-scripts <pkg>` to allow.
```

## go-clean

`GOMODCACHE=/tmp/openetl-audit-modules go test -count=1 -v ./internal/etl/server ./internal/etl/storage/...` → exit 0

```text
--- PASS: TestConnectionReferenceAPIUsesCurrentPersistedSpecs (0.12s)
--- PASS: TestFirstRunEmptyTableAndAcknowledgementBoundaries (0.00s)
--- PASS: TestFirstRunAPIUsesLatestRunAndDoesNotReuseResetGeneration (0.06s)
--- PASS: TestMetricsAndHealthExposeCurrentFailureSignals (0.09s)
--- PASS: TestRecoveryAPIAndScopedDLQDeletion (0.04s)
--- PASS: TestRecoveryReplayResultFailureRestartPreservesSinkAck (0.12s)
--- PASS: TestRecoveryAPIRowIdentityIsExact (0.03s)
--- PASS: TestRunHistoryStartupFailureAndSuccessRemainSeparate (0.05s)
--- PASS: TestRunHistoryPersistenceFailureVisibleAndRetry (0.06s)
--- PASS: TestRunHistoryShutdownBarrierAndFailure (0.04s)
--- PASS: TestSubmissionAPI (0.06s)
--- PASS: TestSubmissionAPISaveAndReadFailures (0.05s)
--- PASS: TestVerificationProjectionAndFreshness (0.00s)
--- PASS: TestVerificationAPIRecoveryErrorsAndConfiguration (0.05s)
--- PASS: TestVerificationConnectionRepairChangesRevision (0.05s)
ok  	github.com/a8851625/openetl-go/internal/etl/server	39.340s
--- PASS: TestConnectionReferenceTransactionsAcrossBackends (0.72s)
--- PASS: TestSubmissionReceipts (0.03s)
--- PASS: TestSubmissionMigrationAndReopen (0.06s)
--- PASS: TestSubmissionEncryptedDigestAndRotation (0.02s)
--- PASS: TestVerificationStorage (0.03s)
--- PASS: TestVerificationReopenAndMigration (0.03s)
ok  	github.com/a8851625/openetl-go/internal/etl/storage	6.010s
ok  	github.com/a8851625/openetl-go/internal/etl/storage/backup	5.830s
ok  	github.com/a8851625/openetl-go/internal/etl/storage/mysql	0.414s
ok  	github.com/a8851625/openetl-go/internal/etl/storage/postgres	0.434s
--- PASS: TestRunHistory (0.03s)
ok  	github.com/a8851625/openetl-go/internal/etl/storage/sqlite	4.258s
ok  	github.com/a8851625/openetl-go/internal/etl/storage/sqlstore	1.519s
=== RUN   TestDescriptorDSNMaskedInLinearAndDAGSpecs
--- PASS: TestDescriptorDSNMaskedInLinearAndDAGSpecs (0.05s)
quiesce_test.go:150: MYSQL_DSN not set
quiesce_test.go:182: MYSQL_DSN not set
quiesce_test.go:215: MYSQL_DSN not set
quiesce_test.go:150: POSTGRES_DSN not set
quiesce_test.go:182: POSTGRES_DSN not set
quiesce_test.go:215: POSTGRES_DSN not set
--- SKIP: TestAPIDrainMetadataBackends/mysql/ack_checkpoint (0.03s)
--- SKIP: TestAPIDrainMetadataBackends/mysql/timeout_fencing_retry (0.03s)
--- SKIP: TestAPIDrainMetadataBackends/mysql/persistence_failure_retry (0.03s)
--- SKIP: TestAPIDrainMetadataBackends/postgres/ack_checkpoint (0.03s)
--- SKIP: TestAPIDrainMetadataBackends/postgres/timeout_fencing_retry (0.03s)
--- SKIP: TestAPIDrainMetadataBackends/postgres/persistence_failure_retry (0.03s)
rollout_test.go:58: MYSQL_DSN not set
rollout_test.go:164: MYSQL_DSN not set
rollout_test.go:164: MYSQL_DSN not set
rollout_test.go:58: POSTGRES_DSN not set
```

## web-final

`npm test` → exit 0

```text
✔ multi-table snapshot preserves different real keys and does not spread a scalar cursor to other tables (0.230416ms)
✔ multi-table routing defaults cannot replace an imported target or explicitly edited keys (0.116792ms)
✔ source refresh preserves the chosen database and cannot invent a global cursor for multi-table data (0.131167ms)
✔ retained spec drafts redact secrets and preserve catalog/environment references (0.338ms)
ℹ tests 40
ℹ suites 0
ℹ pass 40
ℹ fail 0
ℹ cancelled 0
ℹ skipped 0
ℹ todo 0
ℹ duration_ms 1771.822792
```

## typecheck

`npm run typecheck` → exit 0

```text

> sync-canal-etl-ui@0.2.12-beta.27 typecheck
> tsc --noEmit

```

## lint

`npm run lint` → exit 0

```text
  104:9   warning  The 'metricsList' logical expression could make the dependencies of useMemo Hook (at line 123) change on every render. To fix this, wrap the initialization of 'metricsList' in its own useMemo() Hook  react-hooks/exhaustive-deps

/Users/Admin/loopforge-workspace/runs/run-1797950158987426561/workspace/openetl-go/web/src/pages/pipelines/PipelineDetailPage.tsx
  117:6  warning  React Hook useEffect has a missing dependency: 'pipeline'. Either include it or remove the dependency array  react-hooks/exhaustive-deps
  136:6  warning  React Hook useEffect has a missing dependency: 'pipeline'. Either include it or remove the dependency array  react-hooks/exhaustive-deps
  166:6  warning  React Hook useEffect has a missing dependency: 'pipeline'. Either include it or remove the dependency array  react-hooks/exhaustive-deps

/Users/Admin/loopforge-workspace/runs/run-1797950158987426561/workspace/openetl-go/web/src/pages/pipelines/shards-inline.tsx
  6:3  warning  't' is defined but never used. Allowed unused args must match /^_/u  @typescript-eslint/no-unused-vars

✖ 29 problems (0 errors, 29 warnings)

```

## build

`npm run build` → exit 0

```text
✓ 2184 modules transformed.
rendering chunks...
computing gzip size...
../resource/public/index.html                     0.90 kB │ gzip:   0.48 kB
../resource/public/assets/index-ByvisTDF.css     79.18 kB │ gzip:  13.87 kB
../resource/public/assets/index-CQueQgUS.js   1,139.47 kB │ gzip: 343.94 kB

(!) Some chunks are larger than 500 kB after minification. Consider:
- Using dynamic import() to code-split the application
- Use build.rollupOptions.output.manualChunks to improve chunking: https://rollupjs.org/configuration-options/#output-manualchunks
- Adjust chunk size limit for this warning via build.chunkSizeWarningLimit.
✓ built in 9.08s
```

## vet-final

`GOMODCACHE=/tmp/openetl-audit-modules go vet ./internal/etl/server ./internal/etl/storage/...` → exit 0

```text

```

## race-final

`GOMODCACHE=/tmp/openetl-audit-modules go test -race -count=1 -run 'Submission|FirstRun|Verification|Recovery|RunHistory|ConnectionReference|MetricsAndHealth' -v ./internal/etl/server` → exit 0

```text
--- PASS: TestConnectionReferenceAPIUsesCurrentPersistedSpecs (0.36s)
--- PASS: TestFirstRunEmptyTableAndAcknowledgementBoundaries (0.00s)
--- PASS: TestFirstRunAPIUsesLatestRunAndDoesNotReuseResetGeneration (0.87s)
--- PASS: TestMetricsAndHealthExposeCurrentFailureSignals (1.00s)
--- PASS: TestRecoveryAPIAndScopedDLQDeletion (0.37s)
--- PASS: TestRecoveryReplayResultFailureRestartPreservesSinkAck (1.57s)
--- PASS: TestRecoveryAPIRowIdentityIsExact (0.34s)
--- PASS: TestRunHistoryStartupFailureAndSuccessRemainSeparate (0.49s)
--- PASS: TestRunHistoryPersistenceFailureVisibleAndRetry (0.62s)
--- PASS: TestRunHistoryShutdownBarrierAndFailure (0.35s)
--- PASS: TestSubmissionAPI (1.01s)
--- PASS: TestSubmissionAPISaveAndReadFailures (0.86s)
--- PASS: TestVerificationProjectionAndFreshness (0.00s)
--- PASS: TestVerificationAPIRecoveryErrorsAndConfiguration (0.76s)
--- PASS: TestVerificationConnectionRepairChangesRevision (0.86s)
ok  	github.com/a8851625/openetl-go/internal/etl/server	19.897s
```

## 其他失败和未验证

初次 `npm run typecheck` exit127：`sh: tsc: command not found`，安装后重试成功。初次Go缓存缺少embed资源和源码；独立GOMODCACHE重试成功，没有删除平台缓存或修改go.sum。

`bash hack/e2e-health-ui.sh` exit125：

```text
Cannot connect to Podman.
Error: unable to connect to Podman socket: Get "http://d/v5.8.2/libpod/_ping": dial unix /private/tmp/loopforge-openetl/podman.sock: connect: connection refused
```

未进入应用/UI断言；其他容器UI和源目标对账未运行。MySQL/PostgreSQL测试包含无DSN的skip，不算三后端pass。前端40项包含纯函数和模拟request，不代替浏览器。lint29 warnings、build chunk warning保留。npm ci报告23项依赖漏洞（14 moderate/7 high/2 critical），未分析可达性或修改依赖，不据摘要推断产品根因。

本轮没有push/PR/GitHub Test，权威验证pending，非pass；下游verify须核对精确head全部jobs和Gate/Candidate/Delivery completed+success。现有候选CI覆盖p1-health/p1-references/p1-recovery/first-sync/multi-table和run_history；本任务不改CI。知识库搜索无匹配，未采用结论。
