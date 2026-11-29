package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func TestSpecValidationMasksSecretsOnSuccessAndFailure(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(map[bool]string{false: "invalid", true: "valid"}[valid], func(t *testing.T) {
			_, ts := newTestHTTPServer(t)
			defer ts.Close()
			file := filepath.Join(t.TempDir(), "input.jsonl")
			if err := os.WriteFile(file, []byte("{\"id\":1}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			secret := "first-sync-validation-fixture-secret"
			spec := map[string]any{
				"name": "secret-response", "allow_unsafe": true,
				"source": map[string]any{"type": "file", "config": map[string]any{"path": file, "format": "json", "password": secret}},
				"sink":   map[string]any{"type": "file_sink", "config": map[string]any{"path": filepath.Join(t.TempDir(), "out.jsonl"), "format": "jsonl"}},
			}
			if !valid {
				spec["name"] = ""
			}
			body, _ := json.Marshal(map[string]any{"spec": spec})
			response, err := http.Post(ts.URL+"/api/v2/specs/validate", "application/json", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			data, _ := io.ReadAll(response.Body)
			want := http.StatusBadRequest
			if valid {
				want = http.StatusOK
			}
			if response.StatusCode != want {
				t.Fatalf("validation status=%d, want %d", response.StatusCode, want)
			}
			if strings.Contains(string(data), secret) {
				t.Fatal("validation response exposed a plaintext credential")
			}
			var decoded struct {
				Spec struct {
					Source struct{ Config map[string]any }
				}
			}
			if err := json.Unmarshal(data, &decoded); err != nil {
				t.Fatal(err)
			}
			masked := decoded.Spec.Source.Config["password"]
			if masked == "" || !isSecretPlaceholder(masked) {
				t.Fatal("validation response did not retain a masked secret field")
			}
		})
	}
}

func TestSpecValidationDoesNotEchoResolvedConnectionCredential(t *testing.T) {
	s, ts := newTestHTTPServer(t)
	defer ts.Close()
	secret := "first-sync-catalog-fixture-secret"
	if err := s.store.SaveConnection(t.Context(), &storage.ConnectionEntry{
		Name: "source", Kind: "source", Type: "mysql_snapshot_cdc",
		Config: map[string]any{"host": "localhost", "user": "etl", "password": secret, "database": "app"},
	}); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"spec": map[string]any{
		"name": "", "source": map[string]any{"type": "mysql_snapshot_cdc", "connection_ref": "source", "config": map[string]any{"tables": []string{"orders"}}},
		"sink": map[string]any{"type": "file_sink", "config": map[string]any{"path": filepath.Join(t.TempDir(), "out")}},
	}})
	response, err := http.Post(ts.URL+"/api/v2/specs/validate", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusBadRequest || strings.Contains(string(data), secret) {
		t.Fatal("invalid validation response exposed a resolved catalog credential")
	}
	stored, err := s.store.GetConnection(t.Context(), "source")
	if err != nil || stored == nil || stored.Config["password"] != secret {
		t.Fatal("masking changed the stored connection credential")
	}
}

func TestDAGSpecValidationMasksSecretsOnSuccessAndFailure(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(map[bool]string{false: "invalid", true: "valid"}[valid], func(t *testing.T) {
			_, ts := newTestHTTPServer(t)
			defer ts.Close()
			secret := "first-sync-dag-validation-fixture-secret"
			plugin := "file"
			if !valid {
				plugin = "missing_validation_source"
			}
			spec := map[string]any{"name": "dag-secret-response", "dag": map[string]any{
				"nodes": []map[string]any{
					{"id": "source", "kind": "source", "plugin": plugin, "config": map[string]any{"path": "input.jsonl", "password": secret}},
					{"id": "sink", "kind": "sink", "plugin": "file_sink", "config": map[string]any{"output_dir": t.TempDir(), "format": "jsonl"}},
				}, "edges": []map[string]any{{"from": "source", "to": "sink"}},
			}}
			status, response := pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
			want := http.StatusBadRequest
			if valid {
				want = http.StatusOK
			}
			data, _ := json.Marshal(response)
			var decoded struct {
				Spec struct {
					DAG struct {
						Nodes []struct{ Config map[string]any }
					}
				}
			}
			if err := json.Unmarshal(data, &decoded); err != nil {
				t.Fatal(err)
			}
			if status != want || strings.Contains(string(data), secret) || len(decoded.Spec.DAG.Nodes) == 0 || !isSecretPlaceholder(decoded.Spec.DAG.Nodes[0].Config["password"]) {
				t.Fatalf("DAG validation status=%d, want %d with masked credentials", status, want)
			}
		})
	}
}
