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
