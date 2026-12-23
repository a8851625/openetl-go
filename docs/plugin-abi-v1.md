# Plugin ABI v1

Plugin ABI v1 is the stable contract for third-party WASM plugins installed through `/api/v2/plugins/install`.

The plugin system is production-ready as an extension boundary, but an individual plugin is not production-certified until it has its own manifest, tests, docs, and runtime evidence.

## Manifest

Install requests may include a multipart `manifest` field containing JSON:

```json
{
  "name": "vip-order-enricher",
  "kind": "transform",
  "version": "1.0.0",
  "abi": "openetl.plugin.abi/v1",
  "min_runtime_version": "openetl-runtime/v1",
  "entrypoints": ["transform"],
  "deterministic": true,
  "functions": [{ "name": "transform", "deterministic": true }],
  "limits": { "timeout_ms": 1000, "memory_pages": 1024, "output_records": 2 },
  "capabilities": ["dimension_enrichment"],
  "config": [
    { "name": "vip_threshold", "type": "float", "required": false, "default": 10000 },
    { "name": "api_token", "type": "string", "secret": true }
  ]
}
```

The server validates explicit manifests before writing the WASM file. Legacy uploads without `manifest` are still accepted for compatibility, but they are reported as `manifest_validated=false` and should not be treated as certified plugins.

### Optional declarations (CH-C8 validation slice)

`deterministic` is an explicit boolean author promise for the plugin. Missing
means unknown, never true. Optional `functions` entries name a declared
entrypoint and can supply the same promise for that function; duplicate,
unmatched or conflicting declarations are rejected. Declared entrypoints must
exist in the WASM module. This metadata does not prove arbitrary guest code is
deterministic or provide exactly-once delivery.

`limits` applies to each guest invocation:

| Field | Unit / valid range | Missing behavior |
| --- | --- | --- |
| `timeout_ms` | milliseconds, 1–300000 | existing 30000 ms timeout |
| `memory_pages` | 64 KiB linear-memory pages per WASM module, 1–65536 | runtime default |
| `output_records` | transform records per invocation, 1–1000000 | existing unlimited count |

Unknown fields, duplicate JSON keys, null declarations, wrong types, zero and
out-of-range limits are rejected at install and stored-manifest load. Old
manifests and uploads without manifests remain accepted. Invalid stored
manifests are never silently downgraded to legacy metadata.

Extism/wazero terminates guest execution at the timeout and caps guest linear
memory growth. WASM `memory.grow` returns -1 at the cap; guest code must handle
allocation failures or trap. A guest that deliberately ignores allocation
failure cannot be certified as correctly handling it. These are per-module
guest limits, not process RSS or host allocation limits. Timeout starts after
acquiring the serialized plugin call lock. Guest traps/status/errors are
reported with plugin identity; cancellation/timeout is separately labelled.
Failed transform instances are recreated with the same limits for the next
input. This clears guest state; persistent guest state is outside this slice.

Transform arrays are decoded one record at a time. The first record beyond
`output_records` fails the entire invocation before decoding that record;
none of that invocation's output reaches the sink. The SDK still copies the
guest output bytes into host memory before record parsing. A record count cap
is not a host byte budget. Failures use the existing partial-transform/DLQ
path and remain at-least-once.

A transform config can set `require_deterministic: true`. This opt-in admission
check requires a validated, explicitly deterministic `transform` declaration
on every call, including after a same-name upgrade. Missing/false declarations
fail; ordinary transforms keep their existing compatibility behavior. This is
the admission boundary covered by this slice, not a global replay/idempotency
proof. Config values are isolated between serialized calls.

Real dependency-free WASM unit fixtures cover timeout, memory growth, output
limits, recovery, concurrent calls/upgrade and reload with SQLite metadata.
`hack/e2e-wasm-plugin.sh` additionally covers TypeScript WASM install/query,
0/1/N output, over-limit DLQ with no partial output, replay after upgrade and
restart. Run it in a working container environment; these checks alone do not
mark the full CH-C8 roadmap item delivered.

### C8.2: admission on replay-dependent paths / 幂等路径准入

The runtime requires validated, explicit determinism for the actual `read`,
`transform` or `write` export, plus `timeout_ms` and `memory_pages` (and
`output_records` for transforms). This policy is independent of `allow_unsafe`
and `require_deterministic: false`. Legacy uploads remain loadable but cannot
enter these protected paths.

Linear and DAG runtime construction protects dependency recomputation and paths
using ClickHouse, Doris, Elasticsearch, Redis or content-addressed S3 sinks.
Relational MySQL/PostgreSQL/JDBC paths with keys, metadata-derived keys or
upsert/replace modes are protected. Default relational modes are conservatively
protected too: CDC Update events can select upsert at execution time. Additive
`batch_mode: increment` without keys retains its existing non-idempotent boundary.
A DAG protects all plugin nodes when any sink needs replay absorption.

Start/restart admission precedes generation/run-history allocation. Explicit DLQ
replay, checkpoint reset/set and rollout with checkpoint reset validate before
sink opening or persistent lifecycle changes. Actual adapters bind the policy
outside caller configuration and recheck each call under the instance lock.
Successful admission also protects the plugin name for the manager's lifetime:
unsafe same-name installations fail before replacing WASM files or SQL metadata.
This conservative protection remains after a runner stops. Compliant limit
changes are accepted, compiled into a new instance and revalidated per call;
an output exceeding a reduced cap fails wholly through the existing DLQ path.
Source readers pin their instance; replacing it closes the old instance at a
serialized boundary, and subsequent reads report an error rather than EOF.
Restore a compliant plugin and restart from the preserved checkpoint, or use
explicit DLQ replay. Earlier acknowledged writes retain at-least-once semantics.

运行构建按目标吸收重放的契约强制准入；依赖重算与 DAG 共享分支也受保护。
缺少/false/旧未验证 manifest、实际入口不匹配、缺少或非法限额均明确拒绝，
普通配置无法关闭要求。准入与调用绑定实际实例的同一把锁；已准入名称在该
manager 生命周期内禁止不合规升级，拒绝发生在插件文件及 SQL 元数据替换前。
合规限额变化重新编译、逐调用检查；超限输出整体失败并保留 DLQ 语义。
source 固定旧实例，升级关闭旧实例后的错误不会静默变为 EOF；恢复合法插件后
按已有 checkpoint/replay 边界恢复。声明仍是作者承诺，不是代码确定性证明。

Tests are named `*_extism_test.go`: the suffix `*_wasm_test.go` selects GOARCH=wasm
and would omit these fixtures on Linux/macOS. Real WASM tests cover source/sink entrypoint admission and protected
upgrade refusal, stale-instance defense, reduced output caps, durable DLQ and
restart recovery. Lifecycle tests assert rejected reset/set/rollout/start leave
checkpoint, generation and runtime unchanged. The container fixture adds unsafe
upgrade rejection with persisted version/DLQ checks and compliant replay recovery.
PR #25 exact-head Test 50848339723 passed all 38 jobs, including the container
fixture executed by the source gate. See [the reconciled acceptance record](./beta28-certification.md).
This certifies the bounded A1–A5 slice; it does not mark all CH-C8 delivered,
certify distributed upgrades or authorize beta.28 publication.

## Compatibility Matrix

| Runtime support | Accepted ABI | Minimum runtime | Notes |
| --- | --- | --- | --- |
| OpenETL-Go Plugin ABI v1 | `openetl.plugin.abi/v1` | `openetl-runtime/v1` | Current stable contract |
| Future ABI values | rejected | rejected | Upload a plugin compiled for a supported ABI |

Required entrypoints:

| Kind | Entrypoint |
| --- | --- |
| `transform` | `transform` |
| `source` | `read` |
| `sink` | `write` |

Config field types are `string`, `int`, `bool`, `float`, `string_array`, and `map`.

## Runtime Contract

- Transform input is one JSON-encoded `core.Record`.
- Transform output may be empty, `null`, or `false` to drop the input.
- Transform output may be one record/data object or an array of record/data objects.
- Source plugins emit one JSON record per `read` call and return empty output at EOF.
- Sink plugins receive a JSON array of records in `write`.
- Plugin config is read through the host config bridge and is also captured in the manifest schema for UI/preflight/certification.

## Build And Install

Recommended production flow:

```sh
esbuild src/transform.ts \
  --bundle --platform=neutral --format=cjs --target=es2020 \
  --outfile=dist/transform.js
extism-js dist/transform.js \
  -i web/plugin-sdk/plugin-transform.d.ts \
  -o dist/transform.wasm
curl -F wasm=@dist/transform.wasm \
  -F name=vip-order-enricher \
  -F kind=transform \
  -F version=1.0.0 \
  -F manifest=<manifest.json \
  http://localhost:8000/api/v2/plugins/install
```

`extism-js` accepts bundled JavaScript, not raw TypeScript and not a `compile` subcommand. The repeatable compiler image in `hack/wasm-compiler.Dockerfile` pins esbuild, Extism JS PDK, and Binaryen with release checksums.

`/api/v2/plugins/compile` is limited to transform plugins. It uses pre-installed `esbuild` and `extism-js` binaries when available. Runtime `npx` fallback for `extism-js` is disabled by default and should only be enabled in trusted development environments.

Source and sink plugins must be compiled offline and installed through `/api/v2/plugins/install`.

## Deprecation Policy

- ABI v1 fields documented here are additive-stable.
- New optional manifest fields may be added without changing the ABI string.
- Removing or changing required entrypoints, transform output semantics, or supported field types requires a new ABI string.
- Unsupported ABI or `min_runtime_version` values are rejected at install time.

## Certification Gate

A plugin can be considered production-certified only when it has:

- explicit validated ABI v1 manifest
- typed config schema with secret markers
- component docs with operational limits and examples
- unit tests for manifest and transform/source/sink behavior
- repeatable e2e or certification evidence for failure, restart, DLQ/replay, and idempotency boundaries that apply to the plugin kind

The real ABI v1 transform certification fixture is
`web/plugin-sdk/examples/replay-matrix-transform/`; `hack/e2e-wasm-plugin.sh`
compiles it to real WASM and verifies install, 0/1/N output, secret config,
DLQ/replay, in-place upgrade, and restart reload.
