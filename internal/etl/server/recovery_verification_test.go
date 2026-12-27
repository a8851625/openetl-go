package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/a8851625/openetl-go/internal/etl/orchestrator"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

func TestRecoveryVerificationBackends(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			store := retentionTestStore(t, backend, dir)
			job := uuid.NewString()
			defer func() { _ = store.DeletePipeline(ctx, job); _ = store.Close() }()
			spec := pipeline.Spec{Name: "recovery-" + job, Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": filepath.Join(dir, "input.jsonl"), "format": "json"}}, Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "out")}}}
			text, _ := yaml.Marshal(spec)
			if err := store.SavePipeline(ctx, &storage.PipelineRow{ID: job, Name: spec.Name, SpecYAML: string(text), Status: "stopped"}); err != nil {
				t.Fatal(err)
			}
			s, err := NewServer(store, dir)
			if err != nil {
				t.Fatal(err)
			}
			s.specs[job], s.pipelineNames[job] = &spec, spec.Name
			defer s.diagnostics.Close(ctx)
			runID, err := store.RecordRunStart(ctx, job)
			if err != nil {
				t.Fatal(err)
			}
			binding := s.diagnostics.Bind(job, runID)
			capture := func(id int, connection string) storage.DeadLetter {
				t.Helper()
				entry := pipeline.DLQEntry{JobName: job, Record: completeReplayRecord(id), Error: "same fixture error", RecoveryContext: core.RecoveryCaptureContext{Endpoint: "sink", ConnectionName: connection, ConnectionKnown: true}}
				if err := s.dlqWriter.WriteDLQ(diagnostics.WithBinding(ctx, binding), entry); err != nil {
					t.Fatal(err)
				}
				rows, err := s.dlqWriter.ReadFiltered(ctx, storage.DLQFilter{JobName: job, Limit: 100})
				if err != nil {
					t.Fatal(err)
				}
				hash, _ := storage.RecordHash(entry.Record)
				for _, row := range rows {
					if row.RecordHash == hash {
						return row
					}
				}
				t.Fatal("capture missing")
				return storage.DeadLetter{}
			}
			first, second := capture(1, "warehouse"), capture(2, "warehouse")
			duplicate := capture(1, "warehouse")
			if first.ID != duplicate.ID || first.RecoveryEventID != duplicate.RecoveryEventID || first.RecoveryEventID != second.RecoveryEventID {
				t.Fatal("duplicate capture lost exact scope identity")
			}
			if err := s.diagnostics.Close(ctx); err != nil {
				t.Fatal(err)
			}
			links := func(raw string, want int) runRecoveryLinks {
				t.Helper()
				response := httptest.NewRecorder()
				s.handleRunRecovery(response, httptest.NewRequest(http.MethodGet, "/history/recovery?"+raw, nil), job)
				if response.Code != want {
					t.Fatalf("association status %d want %d: %s", response.Code, want, response.Body.String())
				}
				var result runRecoveryLinks
				if want == 200 && json.Unmarshal(response.Body.Bytes(), &result) != nil {
					t.Fatal("invalid projection")
				}
				return result
			}
			query := "run_id=" + strconv.FormatInt(runID, 10)
			result := links(query, 200)
			if len(result.Events) != 1 || result.Events[0].ID != first.RecoveryEventID || len(result.Diagnostics) != 3 || result.Method != "persisted_capture_identity" {
				t.Fatalf("capture association lost: %+v", result)
			}
			for _, invalid := range []string{"run_id=0", "run_id=01", "run_id=9223372036854775808", query + "&" + query, query + "&error=private"} {
				links(invalid, 400)
			}
			links("run_id=9223372036854775807", 404)
			otherRun, _ := store.RecordRunStart(ctx, job)
			legacy := &storage.DiagnosticEvent{PipelineID: job, RunID: uuid.NewString(), RunHistoryID: otherRun, Kind: "dlq", Outcome: "success", LinkedID: diagnostics.Link(job, first.RecordHash), CreatedAt: time.Now().UTC()}
			if err := store.WriteDiagnosticEvent(ctx, legacy, time.Hour, 1000); err != nil {
				t.Fatal(err)
			}
			if got := links("run_id="+strconv.FormatInt(otherRun, 10), 200); len(got.Events) != 0 || got.Reason != "capture_association_unknown" {
				t.Fatal("legacy record hash invented an incident relationship")
			}
			original := &storage.CheckpointRecord{JobName: job, Source: "fixture", Position: json.RawMessage(`{"offset":42}`), Timestamp: time.Now().UTC()}
			if err := store.SaveCheckpoint(ctx, original); err != nil {
				t.Fatal(err)
			}
			original = retentionLoadCheckpoint(t, store, job)
			recovery, _ := s.recoveryStore()
			before, err := s.recoveryVerificationRevision(ctx, job)
			if err != nil {
				t.Fatal(err)
			}
			op, err := recovery.BeginRecoveryOperation(ctx, job, first.ID, "replay")
			if err != nil {
				t.Fatal(err)
			}
			if err := recovery.FinishRecoveryOperation(ctx, op, "failed", "controlled replay failure"); err != nil {
				t.Fatal(err)
			}
			after, err := s.recoveryVerificationRevision(ctx, job)
			if err != nil || before == after {
				t.Fatal("same backlog concealed replay state change")
			}
			report := &reconcileReport{Verdict: "match", FinishedAt: time.Now().UTC(), Verification: &verificationMetadata{Identity: verificationIdentity{RecoveryRevision: before}, State: "recent"}}
			if state, _ := verificationState(report, verificationIdentity{RecoveryRevision: after}, nil, time.Now()); state != "historical" {
				t.Fatal("failed replay retained fresh match")
			}
			outcomes := func() *recoveryOutcomeSummary {
				t.Helper()
				event, err := recovery.GetRecoveryEvent(ctx, first.RecoveryEventID)
				if err != nil {
					t.Fatal(err)
				}
				ops, err := recovery.ListRecoveryOperations(ctx, event.ID)
				if err != nil {
					t.Fatal(err)
				}
				out, err := s.recoveryOutcomes(ctx, event, ops)
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			states := func(out *recoveryOutcomeSummary) map[string]string {
				result := map[string]string{}
				for _, row := range out.Rows {
					result[row.RowID] = row.State
				}
				return result
			}
			if got := states(outcomes()); got[first.RowID] != "failed" || got[second.RowID] != "pending" {
				t.Fatalf("partial failure misreported: %v", got)
			}
			op, err = recovery.BeginRecoveryOperation(ctx, job, second.ID, "replay")
			if err != nil {
				t.Fatal(err)
			}
			if got := states(outcomes()); got[second.RowID] != "in_flight" {
				t.Fatal("missing terminal outcome hidden")
			}
			now := time.Now().UTC()
			second.RecoveryOperationID = op
			second.IdentityContext.ReplayState, second.IdentityContext.SinkAcknowledgedAt = core.DLQReplayStateSinkAcked, &now
			if err := s.dlqWriter.Update(ctx, second); err != nil {
				t.Fatal(err)
			}
			if err := recovery.AcknowledgeRecoveryOperation(ctx, op, now); err != nil {
				t.Fatal(err)
			}
			store.SetFailureInjector(func(point string) error {
				if point == "recovery.result" {
					return errors.New("controlled result persistence failure")
				}
				return nil
			})
			if err := s.finalizeRecoveryRow(ctx, second); err == nil {
				t.Fatal("result failure hidden")
			}
			if got := states(outcomes()); got[second.RowID] != "acked" {
				t.Fatal("unconfirmed cleanup reported recovered")
			}
			store.SetFailureInjector(nil)
			if err := s.finalizeRecoveryRow(ctx, second); err != nil {
				t.Fatal(err)
			}
			if got := states(outcomes()); got[second.RowID] != "replayed" || got[first.RowID] != "failed" {
				t.Fatalf("exact row outcome lost: %v", got)
			}
			retentionAssertCheckpointUnchanged(t, store, original)
			// Reopen the metadata store to prove durable linkage survives restart,
			// row removal and the absence of an active runner.
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			store = retentionTestStore(t, backend, dir)
			s, err = NewServer(store, dir)
			if err != nil {
				t.Fatal(err)
			}
			s.specs[job], s.pipelineNames[job] = &spec, spec.Name
			defer s.diagnostics.Close(ctx)
			if got := links(query, 200); len(got.Events) != 1 || got.Events[0].ReplayedRows != 1 {
				t.Fatal("restart lost precise capture association")
			}
		})
	}
}

func TestRecoveryVerificationRealRunnerCapture(t *testing.T) {
	for _, dag := range []bool{false, true} {
		t.Run(strconv.FormatBool(dag), func(t *testing.T) {

			f := newServerFaultFixture(t)
			s := f.server
			if err := os.WriteFile(f.sourcePath, []byte("{\"id\":1}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			spec := pipeline.Spec{Name: "real-recovery-capture", Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": f.sourcePath, "format": "json"}}, Sink: pipeline.SinkSpec{Type: replayFailingSinkType}, BatchSize: 1, CheckpointIntervalSec: 1}
			var submitted any = spec
			if dag {
				converted, err := orchestrator.ConvertLinearSpec(&spec)
				if err != nil {
					t.Fatal(err)
				}
				submitted = converted
			}
			response := specCryptoRequest(t, s, "POST", "/api/v2/pipelines", map[string]any{"spec": submitted})
			id, _ := decodeSpecCryptoResponse(t, response)["id"].(string)
			if response.Code != 200 || id == "" {
				t.Fatal(response.Body.String())
			}
			response = specCryptoRequest(t, s, "POST", "/api/v2/pipelines/"+id+"/start", nil)
			if response.Code != 200 {
				t.Fatal(response.Body.String())
			}
			s.pipelines[id].Wait()
			if err := s.prepareRunHistory(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if err := s.diagnostics.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			runs, _ := s.store.ListRunHistory(context.Background(), id, 20)
			response = specCryptoRequest(t, s, "GET", "/api/v2/pipelines/"+id+"/history/recovery?run_id="+strconv.FormatInt(runs[0].ID, 10), nil)
			var result runRecoveryLinks
			if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &result) != nil || len(result.Events) != 1 || result.Events[0].DLQOpenRows != 1 {
				t.Fatalf("real runner failed to bind committed capture: %s", response.Body.String())
			}
		})
	}
}
