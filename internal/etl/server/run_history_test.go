package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

type historyFailureRunner struct {
	*testScheduledRunner
	startup bool
}

func (r *historyFailureRunner) Start(ctx context.Context) error {
	if !r.startup {
		return r.testScheduledRunner.Start(ctx)
	}
	return errors.New("startup target unavailable token=secret")
}
func (r *historyFailureRunner) Stats() pipeline.Stats {
	if !r.startup {
		return pipeline.Stats{}
	}
	return pipeline.Stats{LastError: "startup target unavailable token=secret", LastErrorCode: "startup_failed", LastErrorRemediation: "Restore target and retry."}
}

func TestRunHistoryStartupFailureAndSuccessRemainSeparate(t *testing.T) {
	s := newSchedulerTestServer(t)
	id := "history-failure"
	saveLifecycleTestPipeline(t, s, id, id, "stopped")
	failed := &historyFailureRunner{testScheduledRunner: newTestScheduledRunner(), startup: true}
	if err := s.requestPipelineStart(context.Background(), id, failed); err == nil {
		t.Fatal("expected startup error")
	}
	runs, err := s.store.ListRunHistory(context.Background(), id, 20)
	if err != nil || len(runs) != 1 || runs[0].Status != "failed" || runs[0].LastErrorCode != "startup_failed" || runs[0].LastErrorRemediation == "" || strings.Contains(runs[0].LastError, "secret") {
		t.Fatalf("failed run=%+v err=%v", runs, err)
	}
	failedID := runs[0].ID
	runner := newTestScheduledRunner()
	if err = s.requestPipelineStart(context.Background(), id, runner); err != nil {
		t.Fatal(err)
	}
	runner.Wait()
	if err = s.prepareRunHistory(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	runs, err = s.store.ListRunHistory(context.Background(), id, 20)
	if err != nil || len(runs) != 2 || runs[0].LastError != "" || runs[1].ID != failedID || runs[1].LastError == "" {
		t.Fatalf("old failure overwritten: %+v err=%v", runs, err)
	}
	// A new Server over the same SQL store simulates control-plane restart.
	restarted, err := NewServer(s.store, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	restarted.mu.Lock()
	restarted.registerPipelineLocked(id, id, runner, &pipeline.Spec{Name: id}, nil)
	restarted.mu.Unlock()
	response := specCryptoRequest(t, restarted, http.MethodGet, "/api/v2/pipelines/"+id+"/history", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "startup_failed") || !strings.Contains(response.Body.String(), "Restore target and retry") {
		t.Fatalf("restart history API: %d %s", response.Code, response.Body.String())
	}
}

func TestRunHistoryPersistenceFailureVisibleAndRetry(t *testing.T) {
	s := newSchedulerTestServer(t)
	id := "history-retry"
	saveLifecycleTestPipeline(t, s, id, id, "stopped")
	raw := storage.UnwrapStorage(s.store).(*sqlite.Store)
	runner := newTestScheduledRunner()
	raw.SetFailureInjector(func(op string) error {
		if op == "run_history.start" {
			return errors.New("metadata outage")
		}
		return nil
	})
	if err := s.requestPipelineStart(context.Background(), id, runner); err == nil || runner.starts.Load() != 0 || !s.runHistoryPending(id) {
		t.Fatal("history start failure allowed IO or invisible")
	}
	raw.SetFailureInjector(func(op string) error {
		if op == "run_history.end" {
			return errors.New("metadata outage")
		}
		return nil
	})
	if err := s.requestPipelineStart(context.Background(), id, runner); err != nil {
		t.Fatal(err)
	}
	runner.Wait()
	value, _ := s.managedRunHistory.Load(id)
	state := value.(*managedRunHistory)
	<-state.settled
	if !s.runHistoryPending(id) || s.runHistoryHealth().Status != "degraded" {
		t.Fatal("completion persistence failure invisible")
	}
	originalFinished := *state.pending.FinishedAt
	s.mu.Lock()
	s.registerPipelineLocked(id, id, runner, &pipeline.Spec{Name: id}, nil)
	s.mu.Unlock()
	response := specCryptoRequest(t, s, http.MethodGet, "/api/v2/pipelines/"+id+"/history", nil)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"history_persistence_failed":true`) {
		t.Fatalf("pending API %d %s", response.Code, response.Body.String())
	}
	if err := s.requestPipelineStart(context.Background(), id, runner); err == nil || runner.starts.Load() != 1 {
		t.Fatal("restart overwrote unsaved history")
	}
	raw.SetFailureInjector(nil)
	if err := s.prepareRunHistory(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	runs, err := s.store.ListRunHistory(context.Background(), id, 20)
	if err != nil || len(runs) != 1 || runs[0].FinishedAt == nil || !runs[0].FinishedAt.Equal(originalFinished) || s.runHistoryPending(id) {
		t.Fatalf("retry changed completion: %+v err=%v", runs, err)
	}
	if err = s.requestPipelineStart(context.Background(), id, runner); err != nil {
		t.Fatal(err)
	}
	runner.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err = s.prepareRunHistory(ctx, id); err != nil {
		t.Fatal(err)
	}
}

func TestRunHistoryShutdownBarrierAndFailure(t *testing.T) {
	s := newSchedulerTestServer(t)
	id := "history-shutdown"
	saveLifecycleTestPipeline(t, s, id, id, "stopped")
	runner := newTestScheduledRunner()
	if err := s.requestPipelineStart(context.Background(), id, runner); err != nil {
		t.Fatal(err)
	}
	raw := storage.UnwrapStorage(s.store).(*sqlite.Store)
	raw.SetFailureInjector(func(op string) error {
		if op == "run_history.end" {
			return errors.New("metadata outage")
		}
		return nil
	})
	runner.Wait()
	if err := s.Shutdown(context.Background()); err == nil || !s.runHistoryPending(id) {
		t.Fatal("shutdown accepted unsaved completion")
	}
	raw.SetFailureInjector(nil)
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	runs, err := s.store.ListRunHistory(context.Background(), id, 20)
	if err != nil || len(runs) != 1 || runs[0].FinishedAt == nil || s.runHistoryPending(id) {
		t.Fatalf("shutdown returned before durable end: %+v err=%v", runs, err)
	}
}
