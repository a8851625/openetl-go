package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/google/uuid"
)

func TestPreRunChecksBatchMetadataDoesNotProveSelect(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM information_schema\.tables`).WithArgs("shop", "orders").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery("SELECT \\* FROM `shop`\\.`orders` LIMIT 0").WillReturnError(errors.New("SELECT denied: synthetic-password"))
	result := &PreflightResult{Passed: true}
	checkMySQLBatchTable(context.Background(), db, map[string]any{}, "shop", "orders", result)
	if result.Passed || !preflightIssuesContain(result, "source-table-select") {
		t.Fatalf("metadata must not prove SELECT: %#v", result)
	}
	if len(result.FieldIssues) != 1 || result.FieldIssues[0].Field != "source.config.table" || result.FieldIssues[0].Remediation == "" {
		t.Fatalf("missing table correction path: %#v", result.FieldIssues)
	}
	if strings.Contains(result.Issues[0].Message, "synthetic-password") {
		t.Fatal("driver detail leaked")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestPreRunChecksUnreadableGrantsRemainUnknown(t *testing.T) {
	mock, cleanup := withMySQLCDCPreflightMock(t)
	defer cleanup()
	mock.ExpectPing()
	mock.ExpectQuery(`SELECT @@binlog_format`).WillReturnRows(sqlmock.NewRows([]string{"format"}).AddRow("ROW"))
	mock.ExpectQuery(`SELECT @@binlog_row_image`).WillReturnRows(sqlmock.NewRows([]string{"image"}).AddRow("FULL"))
	mock.ExpectQuery(`SHOW GRANTS`).WillReturnError(errors.New("denied: synthetic-password"))
	mock.ExpectQuery(`SELECT @@server_id`).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	result := &PreflightResult{Passed: true}
	(&Server{}).checkMySQLCDC(context.Background(), &pipeline.Spec{Source: pipeline.SourceSpec{Type: "mysql_cdc", Config: map[string]any{"host": "mysql", "user": "sync"}}}, result)
	if !result.Passed || !preflightIssuesContain(result, "mysql-replication-grant-unknown") {
		t.Fatalf("unreadable grants must remain unknown: %#v", result)
	}
	for _, issue := range result.Issues {
		if strings.Contains(issue.Message, "synthetic-password") {
			t.Fatal("driver detail leaked")
		}
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestPreRunChecksConnectionResolutionPointsToReference(t *testing.T) {
	_, ts := newTestHTTPServer(t)
	defer ts.Close()
	spec := map[string]any{"name": "missing-connection", "source": map[string]any{"type": "file", "connection_ref": "missing-source"}, "sink": map[string]any{"type": "file_sink", "config": map[string]any{"output_dir": t.TempDir()}}}
	status, body := pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
	if status != http.StatusBadRequest {
		t.Fatalf("status=%d", status)
	}
	issue := pipelineContractIssue(t, pipelineContractIssues(t, body), "connection_resolution")
	if issue["field"] != "source.connection_ref" || issue["remediation"] == "" {
		t.Fatalf("missing correction location: %#v", issue)
	}
}

func TestPreRunChecksRealFileCorrectionAndRuntimeChange(t *testing.T) {
	_, ts := newTestHTTPServer(t)
	defer ts.Close()
	input := filepath.Join(t.TempDir(), "input.jsonl")
	if err := os.WriteFile(input, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sinkConfig := map[string]any{"output_dir": t.TempDir(), "format": "illegal"}
	spec := map[string]any{"name": "pre-run-file", "batch_size": 1, "checkpoint_interval_sec": 1,
		"source": map[string]any{"type": "file", "config": map[string]any{"path": input, "format": "json"}},
		"sink":   map[string]any{"type": "file_sink", "config": sinkConfig}}
	status, body := pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
	if status != 400 {
		t.Fatalf("invalid format status=%d", status)
	}
	issue := pipelineContractIssue(t, pipelineContractIssues(t, body), "sink-config-format")
	if issue["remediation"] == "" {
		t.Fatal("missing format correction")
	}
	sinkConfig["format"] = "jsonl"
	status, body = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
	if status != 200 || body["valid"] != true {
		t.Fatalf("corrected check status=%d", status)
	}
	payload := map[string]any{"spec": spec, "submission_key": uuid.NewString()}
	status, body = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines", payload)
	if status != 200 {
		t.Fatalf("save status=%d", status)
	}
	id := body["id"].(string)
	status, body = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines", payload)
	if status != 200 || body["id"] != id {
		t.Fatal("lost-response retry changed identity")
	}
	if err := os.Remove(input); err != nil {
		t.Fatal(err)
	}
	status, _ = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if status < 400 {
		t.Fatal("missing input after check was accepted as run success")
	}
	if err := os.WriteFile(input, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	status, _ = pipelineContractRequest(t, ts.URL, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if status != 200 {
		t.Fatalf("corrected start status=%d", status)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, detail := pipelineContractRequest(t, ts.URL, http.MethodGet, "/api/v2/pipelines/"+id, nil)
		stats, _ := detail["stats"].(map[string]any)
		if stats["records_written"] == float64(1) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("real sink acknowledgement not observed: %#v", detail)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for {
		_, history := pipelineContractRequest(t, ts.URL, http.MethodGet, "/api/v2/pipelines/"+id+"/history", nil)
		if rows, ok := history["history"].([]any); ok && len(rows) == 2 {
			latest := rows[0].(map[string]any)
			failed := rows[1].(map[string]any)
			if latest["finished_at"] != nil && latest["records_written"] == float64(1) && failed["last_error_code"] == "startup_failed" {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("run facts not persisted: %#v", history)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestPreRunChecksTransformSchemaRemainsUnverified(t *testing.T) {
	spec := &pipeline.Spec{Name: "mapped-schema-boundary",
		Source:     pipeline.SourceSpec{Type: testSchemaPreflightSource},
		Transforms: []pipeline.TransformSpec{{Type: "rename", Config: map[string]any{"mapping": map[string]any{"name": "renamed"}}}},
		Sink:       pipeline.SinkSpec{Type: testSchemaPreflightSink}}
	result := (&Server{}).RunPreflight(context.Background(), spec)
	for _, guidance := range result.Guidance {
		if guidance.Code == "post-transform-schema-unverified" && guidance.Action != "" {
			return
		}
	}
	t.Fatal("direct source schema must not certify arbitrary transform output")
}
