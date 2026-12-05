package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func diagnosticWait(t *testing.T, p func() bool) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for time.Now().Before(end) {
		if p() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("diagnostic acceptance timed out")
}
func TestDiagnosticAPIRealRunCorrelationAndObserverFailureDoesNotFence(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			f := newServerFaultFixture(t)
			s := f.server
			cfg := diagnostics.DefaultConfig()
			cfg.SampleEvery = 1
			s.diagnostics, _ = diagnostics.New(f.store, cfg)
			defer s.diagnostics.Close(context.Background())
			var input strings.Builder
			for i := 0; i < 20; i++ {
				fmt.Fprintf(&input, "{\"id\":%d,\"value\":\"private-business-canary\"}\n", i)
			}
			if err := os.WriteFile(f.sourcePath, []byte(input.String()), 0600); err != nil {
				t.Fatal(err)
			}
			spec := pipeline.Spec{Name: "diagnostic-real", Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": f.sourcePath, "format": "json"}}, Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(filepath.Dir(f.sourcePath), "out"), "format": "jsonl"}}, BatchSize: 1, CheckpointIntervalSec: 1}
			response := specCryptoRequest(t, s, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec})
			id, _ := decodeSpecCryptoResponse(t, response)["id"].(string)
			if response.Code != 200 || id == "" {
				t.Fatal(response.Body.String())
			}
			if fail {
				f.store.SetFailureInjector(func(op string) error {
					if op == "diagnostics.save" {
						return errors.New("postgres://token:secret@private/business-canary")
					}
					return nil
				})
			}
			response = specCryptoRequest(t, s, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
			if response.Code != 200 {
				t.Fatal(response.Body.String())
			}
			s.mu.RLock()
			runner := s.pipelines[id]
			s.mu.RUnlock()
			runner.Wait()
			if err := s.prepareRunHistory(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if stats := runner.Stats(); stats.RecordsWritten != 20 || stats.LastErrorCode != "" {
				t.Fatalf("observer changed data path: %+v", stats)
			}
			cp, err := f.store.LoadCheckpoint(context.Background(), id)
			if err != nil || cp == nil {
				t.Fatalf("checkpoint lost: %v", err)
			}
			diagnosticWait(t, func() bool {
				snap := s.diagnostics.Snapshot()
				return snap.Queue == 0 && snap.Saved+snap.SaveFailed == snap.Enqueued
			})
			response = specCryptoRequest(t, s, http.MethodGet, "/api/v2/events?pipeline_id="+id+"&limit=3", nil)
			if response.Code != 200 {
				t.Fatal(response.Body.String())
			}
			if strings.Contains(response.Body.String(), "private-business-canary") || strings.Contains(response.Body.String(), f.sourcePath) || strings.Contains(response.Body.String(), "token:secret") {
				t.Fatal("diagnostic data leaked")
			}
			if fail {
				if s.diagnostics.Snapshot().SaveFailed == 0 || s.diagnosticHealth().Status != "degraded" {
					t.Fatal("observer persistence failure hidden")
				}
				f.store.SetFailureInjector(nil)
				s.diagnosticBinding(id).Emit(context.Background(), "stop", "success", "stopped", 0, 0, "", "", "")
				diagnosticWait(t, func() bool { return s.diagnostics.Snapshot().Saved == 1 })
				return
			}
			var all []*storage.DiagnosticEvent
			after := int64(0)
			for {
				response = specCryptoRequest(t, s, http.MethodGet, fmt.Sprintf("/api/v2/events?pipeline_id=%s&limit=3&after=%d", id, after), nil)
				var page struct {
					Items []*storage.DiagnosticEvent `json:"items"`
					Next  int64                      `json:"next_after"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
					t.Fatal(err)
				}
				if len(page.Items) == 0 {
					break
				}
				if page.Next <= after {
					t.Fatal("cursor did not advance")
				}
				all = append(all, page.Items...)
				after = page.Next
			}
			kinds := map[string]int{}
			batches := map[string]bool{}
			var run string
			for _, e := range all {
				kinds[e.Kind]++
				if e.PipelineID != id || e.RunHistoryID == 0 {
					t.Fatal("lost history binding")
				}
				if run == "" {
					run = e.RunID
				}
				if run != e.RunID {
					t.Fatal("run mismatch")
				}
				if e.Kind == "sink_ack" {
					batches[e.BatchID] = true
				}
				if e.Kind == "checkpoint" && (e.PositionSHA256 == "" || !batches[e.BatchID]) {
					t.Fatal("checkpoint not linked to acknowledged batch")
				}
			}
			if kinds["start"] != 1 || kinds["end"] != 1 || kinds["sink_ack"] != 20 || kinds["checkpoint"] < 1 {
				t.Fatalf("missing boundaries: %v", kinds)
			}
			metrics := specCryptoRequest(t, s, http.MethodGet, "/metrics", nil)
			if !strings.Contains(metrics.Body.String(), "etl_diagnostic_events_total{kind=\"sink_ack\"} 20") || !strings.Contains(metrics.Body.String(), "etl_diagnostic_dropped_total 0") {
				t.Fatal("missing Prometheus event counters")
			}
			for _, query := range []string{"&after=-1", "&after=NaN", "&limit=0", "&limit=1001"} {
				response = specCryptoRequest(t, s, http.MethodGet, "/api/v2/events?pipeline_id="+id+query, nil)
				if response.Code != 400 {
					t.Fatal("invalid cursor accepted")
				}
			}
			restarted, err := NewServer(f.store, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			response = specCryptoRequest(t, restarted, http.MethodGet, "/api/v2/events?pipeline_id="+id+"&limit=100", nil)
			if response.Code != 200 || !strings.Contains(response.Body.String(), run) {
				t.Fatal("events lost on server restart")
			}
		})
	}
}
