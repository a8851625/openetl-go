package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/plugin/pluginsystem"
)

type connectorCertificationTarget struct {
	Kind         string
	Type         string
	DocPath      string
	Scripts      []string
	SecretFields []string
	Gates        map[string][]string
}

func TestConnectorCertificationKitProductionSet(t *testing.T) {
	targets := []connectorCertificationTarget{
		{
			Kind: "source", Type: "http", DocPath: "docs/components/source-http.md",
			Scripts:      []string{"hack/e2e-http-source.sh"},
			SecretFields: []string{"auth_token", "auth_pass", "oauth2_client_secret"},
			Gates:        productionSourceGates("partial", "partial"),
		},
		{
			Kind: "source", Type: "mysql_batch", DocPath: "docs/components/source-mysql_batch.md",
			Scripts:      []string{"hack/e2e.sh", "hack/e2e-mysql-postgres.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSourceGates("pass", "pass"),
		},
		{
			Kind: "source", Type: "mysql_cdc", DocPath: "docs/components/source-mysql_cdc.md",
			Scripts:      []string{"hack/e2e-cdc-mysql.sh", "hack/e2e-cdc-postgres.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSourceGates("pass", "pass"),
		},
		{
			Kind: "source", Type: "postgres_cdc", DocPath: "docs/components/source-postgres_cdc.md",
			Scripts:      []string{"hack/e2e-postgres-cdc.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSourceGates("partial", "pass"),
		},
		{
			Kind: "source", Type: "mysql_snapshot_cdc", DocPath: "docs/components/source-mysql_snapshot_cdc.md",
			Scripts:      []string{"hack/e2e-snapshot-cdc.sh", "hack/e2e-snapshot-cdc-clickhouse.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSourceGates("pass", "pass"),
		},
		{
			Kind: "sink", Type: "mysql", DocPath: "docs/components/sink-mysql.md",
			Scripts:      []string{"hack/e2e-cdc-mysql.sh", "hack/e2e-debezium-mysql.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSinkGates("pass", "pass", "pass"),
		},
		{
			Kind: "sink", Type: "postgres", DocPath: "docs/components/sink-postgres.md",
			Scripts:      []string{"hack/e2e-mysql-postgres.sh", "hack/e2e-cdc-postgres.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSinkGates("pass", "pass", "pass"),
		},
		{
			Kind: "sink", Type: "postgresql", DocPath: "docs/components/sink-postgres.md",
			Scripts:      []string{"hack/e2e-mysql-postgres.sh", "hack/e2e-cdc-postgres.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSinkGates("pass", "pass", "pass"),
		},
		{
			Kind: "sink", Type: "doris", DocPath: "docs/components/sink-doris.md",
			Scripts:      []string{"hack/e2e-doris.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSinkGates("pass", "pass", "pass"),
		},
		{
			Kind: "sink", Type: "clickhouse", DocPath: "docs/components/sink-clickhouse.md",
			Scripts:      []string{"hack/e2e-clickhouse.sh", "hack/e2e-snapshot-cdc-clickhouse.sh"},
			SecretFields: []string{"password"},
			Gates:        productionSinkGates("pass", "pass", "pass"),
		},
		{
			Kind: "source", Type: "kafka", DocPath: "docs/components/source-kafka.md",
			Scripts:      []string{"hack/e2e-kafka.sh", "hack/e2e-kafka-raw-ods.sh"},
			SecretFields: []string{"sasl_password"},
			Gates:        productionSourceGates("partial", "partial"),
		},
		{
			Kind: "sink", Type: "kafka", DocPath: "docs/components/sink-kafka.md",
			Scripts:      []string{"hack/e2e-kafka.sh", "hack/e2e-kafka-raw-ods.sh"},
			SecretFields: []string{"sasl_password"},
			Gates:        productionSinkGates("not_applicable", "partial", "pass"),
		},
		{
			Kind: "source", Type: "file", DocPath: "docs/components/source-file.md",
			Scripts: []string{"hack/e2e.sh"},
			Gates:   productionSourceGates("partial", "partial"),
		},
		{
			Kind: "sink", Type: "file_sink", DocPath: "docs/components/sink-file_sink.md",
			Scripts: []string{"hack/e2e.sh"},
			Gates:   productionSinkGates("not_applicable", "partial", "partial"),
		},
		{
			Kind: "sink", Type: "s3", DocPath: "docs/components/sink-s3.md",
			Scripts:      []string{"hack/e2e-s3-minio.sh"},
			SecretFields: []string{"secret_key"},
			Gates:        productionSinkGates("not_applicable", "partial", "pass"),
		},
	}

	descriptors := connectorDescriptorMap(connectorDescriptors())
	manifest, err := LoadConnectorEvidenceManifest()
	if err != nil {
		t.Fatalf("LoadConnectorEvidenceManifest: %v", err)
	}
	repoRoot := filepath.Clean("../../..")
	targetSet := make(map[string]bool, len(targets))
	for _, target := range targets {
		key := target.Kind + ":" + target.Type
		if targetSet[key] {
			t.Fatalf("duplicate certification target %s", key)
		}
		targetSet[key] = true
	}
	for key, desc := range descriptors {
		if (desc.Kind == "source" || desc.Kind == "sink") && desc.Maturity == "production" && !targetSet[key] {
			t.Errorf("production connector %s is missing from the certification target set", key)
		}
	}
	for key := range targetSet {
		desc, ok := descriptors[key]
		if !ok {
			t.Errorf("certification target %s has no descriptor", key)
			continue
		}
		if desc.Maturity != "production" {
			t.Errorf("certification target %s maturity = %q, want production", key, desc.Maturity)
		}
	}

	for _, target := range targets {
		t.Run(target.Kind+"/"+target.Type, func(t *testing.T) {
			desc, ok := descriptors[target.Kind+":"+target.Type]
			if !ok {
				t.Fatalf("descriptor missing")
			}
			record, ok := manifest.Record(target.Kind, target.Type)
			if !ok {
				t.Fatalf("evidence manifest record missing")
			}
			if record.Commit == "" || record.Image == "" || len(record.Dependencies) == 0 || record.FinishedAt == "" || record.ExpiresAt == "" {
				t.Fatalf("evidence record lacks freshness metadata: %#v", record)
			}
			certifyConnectorTarget(t, repoRoot, target, desc)
		})
	}
}

func TestPluginABIV1CertificationDocs(t *testing.T) {
	repoRoot := filepath.Clean("../../..")
	abiDoc := readCertificationDoc(t, repoRoot, "docs/plugin-abi-v1.md")
	required := []string{
		pluginsystem.ABIVersionV1,
		pluginsystem.MinRuntimeVersionV1,
		"Compatibility Matrix",
		"Deprecation Policy",
		"manifest_validated=false",
		"Source and sink plugins must be compiled offline",
		"esbuild src/transform.ts",
		"extism-js dist/transform.js",
	}
	for _, want := range required {
		if !strings.Contains(abiDoc, want) {
			t.Fatalf("docs/plugin-abi-v1.md missing %q", want)
		}
	}

	certDoc := readCertificationDoc(t, repoRoot, "docs/connector-certification.md")
	for _, want := range []string{"Plugin ABI v1 evidence", "Rules For Production Plugins", "TestPluginABIV1CertificationDocs", "feishu-sheet-source"} {
		if !strings.Contains(certDoc, want) {
			t.Fatalf("docs/connector-certification.md missing %q", want)
		}
	}

	sdkBody := readCertificationDoc(t, repoRoot, "web/plugin-sdk/src/index.ts")
	for _, want := range []string{"OPENETL_PLUGIN_ABI", "OPENETL_MIN_RUNTIME_VERSION", "definePluginManifest", "createExtismSourcePlugin"} {
		if !strings.Contains(sdkBody, want) {
			t.Fatalf("web/plugin-sdk/src/index.ts missing %q", want)
		}
	}
}

func TestWASMPluginCertificationFixture(t *testing.T) {
	repoRoot := filepath.Clean("../../..")
	files := []string{
		"hack/e2e-wasm-plugin.sh",
		"hack/wasm-compiler.Dockerfile",
		"web/plugin-sdk/plugin-transform.d.ts",
		"web/plugin-sdk/examples/replay-matrix-transform/replay-matrix-v1.ts",
		"web/plugin-sdk/examples/replay-matrix-transform/replay-matrix-v2.ts",
		"web/plugin-sdk/examples/replay-matrix-transform/plugin.d.ts",
		"web/plugin-sdk/examples/replay-matrix-transform/manifest-v1.json",
		"web/plugin-sdk/examples/replay-matrix-transform/manifest-v2.json",
		"web/plugin-sdk/examples/replay-matrix-transform/README.md",
	}
	for _, path := range files {
		if _, err := os.Stat(filepath.Join(repoRoot, path)); err != nil {
			t.Fatalf("WASM certification fixture missing %s: %v", path, err)
		}
	}

	for _, manifestPath := range []string{
		"web/plugin-sdk/examples/replay-matrix-transform/manifest-v1.json",
		"web/plugin-sdk/examples/replay-matrix-transform/manifest-v2.json",
	} {
		body := readCertificationDoc(t, repoRoot, manifestPath)
		for _, want := range []string{
			pluginsystem.ABIVersionV1,
			pluginsystem.MinRuntimeVersionV1,
			`"kind": "transform"`,
			`"transform"`,
			`"api_token"`,
			`"secret": true`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("%s missing %q", manifestPath, want)
			}
		}
	}

	e2e := readCertificationDoc(t, repoRoot, "hack/e2e-wasm-plugin.sh")
	for _, want := range []string{
		"extism-js /workspace/data-wasm-plugin/build/replay-matrix-v1.js",
		"wait_pipeline_stats 3 2",
		"output_records limit exceeded",
		"require_deterministic",
		"split-1-a",
		"secret_was_configured",
		"/api/v2/dlq/wasm-replay-matrix/replay",
		"Restart app and verify plugin reloads from storage",
	} {
		if !strings.Contains(e2e, want) {
			t.Fatalf("hack/e2e-wasm-plugin.sh missing %q", want)
		}
	}
	if strings.Contains(e2e, "extism-js compile ") {
		t.Fatal("hack/e2e-wasm-plugin.sh uses removed extism-js compile subcommand")
	}

	compiler := readCertificationDoc(t, repoRoot, "hack/wasm-compiler.Dockerfile")
	for _, want := range []string{
		"EXTISM_JS_VERSION=1.6.0",
		"ESBUILD_VERSION=0.25.6",
		"BINARYEN_VERSION=130",
		"sha256sum -c",
		"wasm-merge --version",
		"wasm-opt --version",
	} {
		if !strings.Contains(compiler, want) {
			t.Fatalf("hack/wasm-compiler.Dockerfile missing %q", want)
		}
	}

	ui := readCertificationDoc(t, repoRoot, "web/src/MyPluginsPage.tsx")
	for _, want := range []string{
		"esbuild src/transform.ts --bundle",
		"extism-js dist/transform.js -i plugin-transform.d.ts -o dist/transform.wasm",
	} {
		if !strings.Contains(ui, want) {
			t.Fatalf("web/src/MyPluginsPage.tsx missing current compiler guidance %q", want)
		}
	}
	if strings.Contains(ui, "extism-js compile src/transform.ts") {
		t.Fatal("web/src/MyPluginsPage.tsx uses removed extism-js compile subcommand")
	}
}

func TestFeishuSheetSourcePluginSampleCertification(t *testing.T) {
	repoRoot := filepath.Clean("../../..")
	files := []string{
		"web/plugin-sdk/examples/feishu-sheet-source/feishu-sheet-source.ts",
		"web/plugin-sdk/examples/feishu-sheet-source/manifest.json",
		"web/plugin-sdk/examples/feishu-sheet-source/README.md",
		"web/plugin-sdk/examples/feishu-sheet-source/pipeline.example.yaml",
		"web/plugin-sdk/examples/feishu-sheet-source/fixture.test.ts",
		"web/plugin-sdk/plugin-source.d.ts",
	}
	for _, path := range files {
		if _, err := os.Stat(filepath.Join(repoRoot, path)); err != nil {
			t.Fatalf("plugin sample missing %s: %v", path, err)
		}
	}

	manifestBody := readCertificationDoc(t, repoRoot, "web/plugin-sdk/examples/feishu-sheet-source/manifest.json")
	for _, want := range []string{
		pluginsystem.ABIVersionV1,
		pluginsystem.MinRuntimeVersionV1,
		`"kind": "source"`,
		`"read"`,
		"app_id",
		"app_secret",
		"spreadsheet_token",
		"sheet_range",
		"base_url",
		`"secret": true`,
	} {
		if !strings.Contains(manifestBody, want) {
			t.Fatalf("feishu-sheet-source manifest missing %q", want)
		}
	}

	sourceBody := readCertificationDoc(t, repoRoot, "web/plugin-sdk/examples/feishu-sheet-source/feishu-sheet-source.ts")
	for _, want := range []string{"createExtismSourcePlugin", "definePluginManifest", "export const read", "tenant_access_token", "value_range"} {
		if !strings.Contains(sourceBody, want) {
			t.Fatalf("feishu-sheet-source.ts missing %q", want)
		}
	}

	readme := readCertificationDoc(t, repoRoot, "web/plugin-sdk/examples/feishu-sheet-source/README.md")
	for _, want := range []string{"extism-js", "/api/v2/plugins/install", "plugin_feishu-sheet-source", "beta", "dev-only"} {
		if !strings.Contains(readme, want) {
			t.Fatalf("feishu-sheet-source README missing %q", want)
		}
	}

	pipeline := readCertificationDoc(t, repoRoot, "web/plugin-sdk/examples/feishu-sheet-source/pipeline.example.yaml")
	for _, want := range []string{"plugin_feishu-sheet-source", "project", "type_convert", "file_sink"} {
		if !strings.Contains(pipeline, want) {
			t.Fatalf("pipeline.example.yaml missing %q", want)
		}
	}
}

func productionSourceGates(schemaStatus, remoteStatus string) map[string][]string {
	return map[string][]string{
		"registered":           {"pass"},
		"config_schema":        {"pass"},
		"schedule_policy":      {"pass"},
		"schema_introspection": {schemaStatus},
		"checkpoint":           {"pass"},
		"remote_preflight":     {remoteStatus},
		"e2e_evidence":         {"pass", "partial"},
	}
}

func productionSinkGates(schemaStatus, replayStatus, remoteStatus string) map[string][]string {
	return map[string][]string{
		"registered":        {"pass"},
		"config_schema":     {"pass"},
		"schema_preflight":  {schemaStatus},
		"replay_absorption": {replayStatus},
		"remote_preflight":  {remoteStatus},
		"e2e_evidence":      {"pass", "partial"},
	}
}

func certifyConnectorTarget(t *testing.T, repoRoot string, target connectorCertificationTarget, desc ConnectorDescriptor) {
	t.Helper()
	if !desc.Registered {
		t.Fatalf("registered = false")
	}
	if desc.Maturity != "production" {
		t.Fatalf("maturity = %q, want production", desc.Maturity)
	}
	if len(desc.Fields) == 0 {
		t.Fatalf("config fields are empty")
	}
	for _, secret := range target.SecretFields {
		if !contains(desc.SecretFields, secret) {
			t.Fatalf("secret fields = %#v, want %q", desc.SecretFields, secret)
		}
	}
	for code, allowedStatuses := range target.Gates {
		gate, ok := readinessGate(desc, code)
		if !ok {
			t.Fatalf("readiness gate %q missing; gates=%#v", code, desc.Readiness.Gates)
		}
		if !contains(allowedStatuses, gate.Status) {
			t.Fatalf("gate %s status = %q, want one of %#v", code, gate.Status, allowedStatuses)
		}
		if gate.Status == "partial" && (gate.Evidence == "" || gate.Remediation == "") {
			t.Fatalf("partial gate %s must include evidence and remediation: %#v", code, gate)
		}
		if code == "e2e_evidence" && gate.EvidenceMetadata == nil {
			t.Fatalf("e2e_evidence gate missing evidence metadata: %#v", gate)
		}
	}

	evidenceGate, ok := readinessGate(desc, "e2e_evidence")
	if !ok {
		t.Fatalf("e2e_evidence gate missing")
	}
	docBody := readCertificationDoc(t, repoRoot, target.DocPath)
	if !strings.Contains(docBody, "## Evidence") {
		t.Fatalf("%s missing Evidence section", target.DocPath)
	}
	for _, script := range target.Scripts {
		if _, err := os.Stat(filepath.Join(repoRoot, script)); err != nil {
			t.Fatalf("certification script %s is not available: %v", script, err)
		}
		if !strings.Contains(evidenceGate.Evidence, script) {
			t.Fatalf("descriptor evidence %q does not mention %s", evidenceGate.Evidence, script)
		}
		if !strings.Contains(docBody, script) {
			t.Fatalf("%s does not mention %s", target.DocPath, script)
		}
	}
}

func connectorDescriptorMap(items []ConnectorDescriptor) map[string]ConnectorDescriptor {
	out := make(map[string]ConnectorDescriptor, len(items))
	for _, item := range items {
		out[item.Kind+":"+item.Type] = item
	}
	return out
}

func readinessGate(desc ConnectorDescriptor, code string) (ConnectorReadinessGate, bool) {
	for _, gate := range desc.Readiness.Gates {
		if gate.Code == code {
			return gate, true
		}
	}
	return ConnectorReadinessGate{}, false
}

func readCertificationDoc(t *testing.T, repoRoot, path string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(repoRoot, path))
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(body)
}
