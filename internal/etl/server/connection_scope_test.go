package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func TestConnectionBehaviorFieldDeprecation(t *testing.T) {
	s, ts := newTestHTTPServer(t)
	defer ts.Close()

	if err := s.store.SaveConnection(context.Background(), &storage.ConnectionEntry{
		Name:   "warehouse-mysql",
		Kind:   "sink",
		Type:   "mysql",
		Config: map[string]any{"host": "mysql", "user": "u", "database": "d", "batch_mode": "upsert", "pk_columns": []string{"id"}},
	}); err != nil {
		t.Fatalf("SaveConnection: %v", err)
	}

	spec := pipeline.Spec{
		Name:   "uses-conn-behavior",
		Source: pipeline.SourceSpec{Type: testPlainPreflightSource, Config: map[string]any{}},
		Sink: pipeline.SinkSpec{
			Connection: "warehouse-mysql",
			Config:     map[string]any{"table": "orders"},
		},
	}
	body := mustPipelineJSON(t, spec)
	resp, err := http.Post(ts.URL+"/api/v2/specs/validate", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Valid    bool     `json:"valid"`
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !out.Valid {
		t.Fatalf("expected valid spec")
	}
	foundBatch := false
	foundPK := false
	for _, w := range out.Warnings {
		if containsStr(w, "batch_mode") {
			foundBatch = true
		}
		if containsStr(w, "pk_columns") {
			foundPK = true
		}
	}
	if !foundBatch {
		t.Fatalf("expected deprecation warning for batch_mode, warnings=%v", out.Warnings)
	}
	if !foundPK {
		t.Fatalf("expected deprecation warning for pk_columns, warnings=%v", out.Warnings)
	}
}

func TestConnectionPureScopeNoDeprecation(t *testing.T) {
	s, ts := newTestHTTPServer(t)
	defer ts.Close()

	if err := s.store.SaveConnection(context.Background(), &storage.ConnectionEntry{
		Name:   "pure-mysql",
		Kind:   "sink",
		Type:   "mysql",
		Config: map[string]any{"host": "mysql", "user": "u", "database": "d"},
	}); err != nil {
		t.Fatalf("SaveConnection: %v", err)
	}

	spec := pipeline.Spec{
		Name:   "uses-pure-conn",
		Source: pipeline.SourceSpec{Type: testPlainPreflightSource, Config: map[string]any{}},
		Sink: pipeline.SinkSpec{
			Connection: "pure-mysql",
			Config:     map[string]any{"table": "orders", "batch_mode": "upsert", "pk_columns": []string{"id"}},
		},
	}
	body := mustPipelineJSON(t, spec)
	resp, err := http.Post(ts.URL+"/api/v2/specs/validate", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Valid    bool     `json:"valid"`
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !out.Valid {
		t.Fatalf("expected valid spec")
	}
	for _, w := range out.Warnings {
		if containsStr(w, "carries behavior field") {
			t.Fatalf("did not expect behavior-field deprecation, got: %s", w)
		}
	}
}

func TestConnectionBackwardCompatMergeStillWorks(t *testing.T) {
	s := newSchedulerTestServer(t)
	if err := s.store.SaveConnection(context.Background(), &storage.ConnectionEntry{
		Name:   "legacy-mysql",
		Kind:   "sink",
		Type:   "mysql",
		Config: map[string]any{"host": "mysql", "user": "u", "database": "d", "batch_mode": "upsert", "pk_columns": []string{"id"}},
	}); err != nil {
		t.Fatalf("SaveConnection: %v", err)
	}
	spec := &pipeline.Spec{
		Name:   "legacy",
		Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": "x.jsonl", "format": "json"}},
		Sink:   pipeline.SinkSpec{Connection: "legacy-mysql", Config: map[string]any{"table": "orders"}},
	}
	if err := s.resolvePipelineConnections(context.Background(), spec); err != nil {
		t.Fatalf("resolvePipelineConnections: %v", err)
	}
	// Behavior fields should still be merged for backward compat.
	if spec.Sink.Config["batch_mode"] != "upsert" {
		t.Fatalf("batch_mode not merged: %#v", spec.Sink.Config)
	}
	if _, ok := spec.Sink.Config["pk_columns"]; !ok {
		t.Fatalf("pk_columns not merged: %#v", spec.Sink.Config)
	}
	// Deprecation warnings should have been recorded.
	warns := s.connDeprecations.drain()
	if len(warns) == 0 {
		t.Fatalf("expected deprecation warnings")
	}
}

func TestFieldScopeAnnotationOnDescriptors(t *testing.T) {
	var mysqlSink *ConnectorDescriptor
	for i := range connectorDescriptors() {
		d := connectorDescriptors()[i]
		if d.Kind == "sink" && d.Type == "mysql" {
			mysqlSink = &d
			break
		}
	}
	if mysqlSink == nil {
		t.Fatal("mysql sink descriptor missing")
	}
	var hostScope, batchScope string
	for _, f := range mysqlSink.Fields {
		switch f.Name {
		case "host":
			hostScope = f.Scope
		case "batch_mode":
			batchScope = f.Scope
		}
	}
	if hostScope != FieldScopeConnection {
		t.Fatalf("host scope = %q, want connection", hostScope)
	}
	if batchScope != FieldScopeBehavior {
		t.Fatalf("batch_mode scope = %q, want behavior", batchScope)
	}
}

func TestMultiTableDescriptorAPIKeepsTaskFieldsOutOfConnectionScope(t *testing.T) {
	_, ts := newTestHTTPServer(t)
	defer ts.Close()
	response, err := http.Get(ts.URL + "/api/v2/plugins/schema")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("schema status %d", response.StatusCode)
	}
	var schema struct {
		Sources map[string][]ConfigField `json:"sources"`
		Sinks   map[string][]ConfigField `json:"sinks"`
	}
	if err := json.NewDecoder(response.Body).Decode(&schema); err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		fields []ConfigField
		names  []string
	}{
		{schema.Sources["mysql_snapshot_cdc"], []string{"tables", "pk_columns"}},
		{schema.Sinks["clickhouse"], []string{"table_template", "pk_columns_from_metadata", "version_mode", "version_column", "delete_column"}},
	} {
		byName := map[string]ConfigField{}
		for _, field := range check.fields {
			byName[field.Name] = field
		}
		for _, name := range check.names {
			if byName[name].Scope != FieldScopeBehavior {
				t.Errorf("%s must remain a task field after a connection refresh, scope=%q", name, byName[name].Scope)
			}
		}
		connectionFields := map[string]bool{"host": true, "port": true, "protocol": true, "user": true, "password": true, "database": true, "hosts": true, "tls": true, "tls_skip_verify": true}
		for _, field := range check.fields {
			want := FieldScopeBehavior
			if connectionFields[field.Name] {
				want = FieldScopeConnection
			}
			if field.Scope != want {
				t.Errorf("database sync field %s scope=%s want=%s; task behavior must survive a catalog refresh", field.Name, field.Scope, want)
			}
		}
		if byName["host"].Scope != FieldScopeConnection || byName["password"].Scope != FieldScopeConnection || !byName["password"].Secret {
			t.Fatal("connection credentials must keep their connection/secret contract")
		}
	}
}

func TestMultiTableLegacyConnectionBehaviorStillResolves(t *testing.T) {
	s, ts := newTestHTTPServer(t)
	defer ts.Close()
	for _, connection := range []*storage.ConnectionEntry{
		{Name: "legacy-source", Kind: "source", Type: "mysql_snapshot_cdc", Config: map[string]any{"host": "mysql", "database": "business", "pk_columns": map[string]any{"orders": "order_id"}}},
		{Name: "legacy-sink", Kind: "sink", Type: "clickhouse", Config: map[string]any{"host": "clickhouse", "database": "analytics", "table_template": "ods_{table}", "version_mode": "source_order", "delete_column": "_is_deleted"}},
	} {
		if err := s.store.SaveConnection(context.Background(), connection); err != nil {
			t.Fatal(err)
		}
	}
	spec := pipeline.Spec{Name: "legacy-multi", Source: pipeline.SourceSpec{Type: "mysql_snapshot_cdc", Connection: "legacy-source"}, Sink: pipeline.SinkSpec{Type: "clickhouse", Connection: "legacy-sink"}}
	if err := s.resolvePipelineConnections(context.Background(), &spec); err != nil {
		t.Fatal(err)
	}
	if spec.Sink.Config["table_template"] != "ods_{table}" || spec.Sink.Config["delete_column"] != "_is_deleted" || spec.Source.Config["pk_columns"] == nil {
		t.Fatalf("legacy catalog behavior was dropped: source=%v sink=%v", spec.Source.Config, spec.Sink.Config)
	}
}

// containsStr is a small helper to avoid importing strings just for one call.
func containsStr(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
