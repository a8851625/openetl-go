package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/resourcebudget"
)

type admissionHoldingRunner struct {
	*testScheduledRunner
	finish         chan struct{}
	partialFailure bool
}

func (r *admissionHoldingRunner) Start(context.Context) error {
	r.mu.Lock()
	r.status = pipeline.StatusRunning
	r.done = make(chan struct{})
	done := r.done
	r.mu.Unlock()
	go func() { <-r.finish; r.mu.Lock(); r.status = pipeline.StatusCompleted; r.mu.Unlock(); close(done) }()
	if r.partialFailure {
		return errors.New("partial shard startup failure")
	}
	return nil
}
func (r *admissionHoldingRunner) ActiveRun() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.status == pipeline.StatusRunning
}
func registerAdmissionRunner(t *testing.T, s *Server, id string, r pipeline.RunnerInterface) {
	t.Helper()
	saveLifecycleTestPipeline(t, s, id, id, "stopped")
	s.mu.Lock()
	s.registerPipelineLocked(id, id, r, &pipeline.Spec{Name: id}, nil)
	s.mu.Unlock()
}
func TestResourceAdmissionAPIRejectAndRelease(t *testing.T) {
	s := newSchedulerTestServer(t)
	s.admissions = resourcebudget.NewAdmission(1)
	first := &admissionHoldingRunner{testScheduledRunner: newTestScheduledRunner(), finish: make(chan struct{})}
	second := &admissionHoldingRunner{testScheduledRunner: newTestScheduledRunner(), finish: make(chan struct{})}
	registerAdmissionRunner(t, s, "admission-first", first)
	registerAdmissionRunner(t, s, "admission-second", second)
	response := specCryptoRequest(t, s, http.MethodPost, "/api/v2/pipelines/admission-first/start", nil)
	if response.Code != 200 {
		t.Fatalf("start=%d %s", response.Code, response.Body.String())
	}
	response = specCryptoRequest(t, s, http.MethodPost, "/api/v2/pipelines/admission-second/start", nil)
	if response.Code != http.StatusTooManyRequests || !strings.Contains(response.Body.String(), `"code":"resource_admission_rejected"`) {
		t.Fatalf("admission reject=%d %s", response.Code, response.Body.String())
	}
	runs, err := s.store.ListRunHistory(context.Background(), "admission-second", 20)
	if err != nil || len(runs) != 0 {
		t.Fatalf("rejected request allocated a run: %+v err=%v", runs, err)
	}
	response = specCryptoRequest(t, s, http.MethodGet, "/api/v2/resources", nil)
	if response.Code != 200 || !strings.Contains(response.Body.String(), `"active_pipelines":1`) || !strings.Contains(response.Body.String(), `"waiting_pipelines":1`) {
		t.Fatalf("resource API=%d %s", response.Code, response.Body.String())
	}
	if s.admissionHealth().Status != "degraded" {
		t.Fatal("waiting admission invisible on health")
	}
	close(first.finish)
	first.Wait()
	if err = s.prepareRunHistory(context.Background(), "admission-first"); err != nil {
		t.Fatal(err)
	}
	response = specCryptoRequest(t, s, http.MethodPost, "/api/v2/pipelines/admission-second/start", nil)
	if response.Code != 200 {
		t.Fatalf("freed slot unavailable=%d %s", response.Code, response.Body.String())
	}
	close(second.finish)
	second.Wait()
	if err = s.prepareRunHistory(context.Background(), "admission-second"); err != nil {
		t.Fatal(err)
	}
	if snapshot := s.admissions.Snapshot(); snapshot.Active != 0 || snapshot.Waiting != 0 {
		t.Fatalf("slots leaked: %+v", snapshot)
	}
}
func TestResourceAdmissionPartialStartupHoldsUntilCleanup(t *testing.T) {
	s := newSchedulerTestServer(t)
	s.admissions = resourcebudget.NewAdmission(1)
	partial := &admissionHoldingRunner{testScheduledRunner: newTestScheduledRunner(), finish: make(chan struct{}), partialFailure: true}
	registerAdmissionRunner(t, s, "partial-admission", partial)
	if err := s.requestPipelineStart(context.Background(), "partial-admission", partial); err == nil {
		t.Fatal("partial startup failure accepted")
	}
	if snapshot := s.admissions.Snapshot(); snapshot.Active != 1 {
		t.Fatalf("cleanup released admission too early: %+v", snapshot)
	}
	close(partial.finish)
	partial.Wait()
	if err := s.prepareRunHistory(context.Background(), "partial-admission"); err != nil {
		t.Fatal(err)
	}
	runs, err := s.store.ListRunHistory(context.Background(), "partial-admission", 20)
	if err != nil || len(runs) != 1 || runs[0].Status != "failed" || runs[0].LastErrorCode != "startup_failed" || s.admissions.Snapshot().Active != 0 {
		t.Fatalf("partial startup history/slot=%+v err=%v", runs, err)
	}
}

func TestResourceAdmissionConfiguration(t *testing.T) {
	t.Setenv("ETL_MAX_RUNNING_PIPELINES", "2")
	s := newSchedulerTestServer(t)
	if s.admissions.Snapshot().Limit != 2 {
		t.Fatal("environment admission limit was ignored")
	}
	for _, invalid := range []string{"-1", "oops"} {
		t.Setenv("ETL_MAX_RUNNING_PIPELINES", invalid)
		if _, err := NewServer(s.store, t.TempDir()); err == nil {
			t.Fatal("invalid admission configuration accepted")
		}
	}
}

func TestResourceBudgetAPISpecRoundTrip(t *testing.T) {
	fixture := newServerFaultFixture(t)
	spec := &pipeline.Spec{Name: "resource-api", Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": fixture.sourcePath, "format": "json"}}, Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(filepath.Dir(fixture.sourcePath), "resource-out"), "format": "jsonl"}}, BatchSize: 1, BackpressureBuffer: 2, CheckpointIntervalSec: 1, ResourceBudget: &resourcebudget.Limits{MaxInFlightRecords: 2, MaxInFlightBytes: 8192, MaxBatchRecords: 1, MaxBatchBytes: 4096, MaxParallelism: 1}}
	response := specCryptoRequest(t, fixture.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec})
	if response.Code != 200 {
		t.Fatalf("budget create: %d %s", response.Code, response.Body.String())
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	response = specCryptoRequest(t, fixture.server, http.MethodGet, "/api/v2/pipelines/"+created.ID+"/spec", nil)
	var returned struct {
		Spec pipeline.Spec `json:"spec"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &returned); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || returned.Spec.ResourceBudget == nil || *returned.Spec.ResourceBudget != *spec.ResourceBudget {
		t.Fatalf("budget API dropped limits: %d %s", response.Code, response.Body.String())
	}
	spec.Name = "resource-invalid"
	spec.BatchSize = 2
	response = specCryptoRequest(t, fixture.server, http.MethodPost, "/api/v2/specs/validate", map[string]any{"spec": spec})
	if response.Code < 400 || !strings.Contains(response.Body.String(), "max_batch_records") {
		t.Fatalf("invalid batch cap accepted: %d %s", response.Code, response.Body.String())
	}
}
