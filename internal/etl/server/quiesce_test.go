package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/mysql"
	"github.com/a8851625/openetl-go/internal/etl/storage/postgres"
)

const apiDrainProbeSinkType = "test_c7_drain_probe_sink"

type apiDrainProbe struct {
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	written  atomic.Int64
	mu       sync.Mutex
	closeErr error
}

var apiDrainProbes sync.Map

func init() {
	registry.RegisterSink(apiDrainProbeSinkType, func(config map[string]any) (core.Sink, error) {
		key, _ := config["probe"].(string)
		value, _ := apiDrainProbes.Load(key)
		probe, _ := value.(*apiDrainProbe)
		return apiDrainProbeSink{probe}, nil
	})
}

type apiDrainProbeSink struct{ probe *apiDrainProbe }

func (s apiDrainProbeSink) Name() string               { return apiDrainProbeSinkType }
func (s apiDrainProbeSink) Open(context.Context) error { return nil }
func (s apiDrainProbeSink) Write(ctx context.Context, records []core.Record) error {
	if s.probe == nil {
		return nil
	}
	s.probe.entered <- struct{}{}
	select {
	case <-s.probe.release:
		s.probe.written.Add(int64(len(records)))
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s apiDrainProbeSink) Close() error {
	if s.probe == nil {
		return nil
	}
	s.probe.mu.Lock()
	defer s.probe.mu.Unlock()
	return s.probe.closeErr
}

func newAPIDrainFixture(t *testing.T) (*serverFaultFixture, *apiDrainProbe, string) {
	t.Helper()
	f := newServerFaultFixture(t)
	if backend := os.Getenv("C7_TEST_METADATA_BACKEND"); backend != "" && backend != "sqlite" {
		var store faultStorage
		var err error
		switch backend {
		case "mysql":
			if os.Getenv("MYSQL_DSN") == "" {
				t.Skip("MYSQL_DSN not set")
			}
			store, err = mysql.New(os.Getenv("MYSQL_DSN"))
		case "postgres":
			if os.Getenv("POSTGRES_DSN") == "" {
				t.Skip("POSTGRES_DSN not set")
			}
			store, err = postgres.New(context.Background(), os.Getenv("POSTGRES_DSN"))
		default:
			t.Fatalf("unsupported test backend %s", backend)
		}
		if err != nil {
			t.Fatal(err)
		}
		f = newServerFaultFixture(t, store)
	}
	if err := os.WriteFile(f.sourcePath, []byte("{\"id\":1}\n{\"id\":2}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	probe := &apiDrainProbe{entered: make(chan struct{}, 10), release: make(chan struct{})}
	apiDrainProbes.Store(t.Name(), probe)
	t.Cleanup(func() {
		probe.once.Do(func() { close(probe.release) })
		f.server.StopAll()
		apiDrainProbes.Delete(t.Name())
	})
	spec := map[string]any{"name": "drain-api", "batch_size": 2,
		"source": map[string]any{"type": "file", "config": map[string]any{"path": f.sourcePath, "format": "json"}},
		"sink":   map[string]any{"type": apiDrainProbeSinkType, "config": map[string]any{"probe": t.Name()}}}
	created := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec})
	if created.Code != http.StatusOK {
		t.Fatalf("create: %d %s", created.Code, created.Body.String())
	}
	id, _ := decodeSpecCryptoResponse(t, created)["id"].(string)
	started := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if started.Code != http.StatusOK {
		t.Fatalf("start: %d %s", started.Code, started.Body.String())
	}
	select {
	case <-probe.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("real sink write did not enter")
	}
	return f, probe, id
}

func apiDrainRequest(s *Server, ctx context.Context, id string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	s.RegisterHTTPRoutes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v2/pipelines/"+id+"/pause", nil).WithContext(ctx))
	return w
}

func waitDrainDesired(t *testing.T, f *serverFaultFixture, id string) *storage.PipelineRow {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		row, err := f.store.GetPipeline(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if row.DesiredState == storage.PipelineDesiredPaused {
			return row
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("pause intent was not persisted")
	return nil
}

func TestAPIPauseWaitsForRealSinkAndCheckpoint(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- apiDrainRequest(f.server, context.Background(), id) }()
	row := waitDrainDesired(t, f, id)
	if row.ObservedState == "paused" {
		t.Fatal("unacknowledged runtime was persisted paused")
	}
	detail := specCryptoRequest(t, f.server, http.MethodGet, "/api/v2/pipelines/"+id, nil)
	if got := decodeSpecCryptoResponse(t, detail)["status"]; got != "draining" {
		t.Fatalf("status=%v", got)
	}
	select {
	case w := <-result:
		t.Fatalf("pause returned early: %d %s", w.Code, w.Body.String())
	default:
	}
	probe.once.Do(func() { close(probe.release) })
	w := <-result
	if w.Code != http.StatusOK {
		t.Fatalf("pause: %d %s", w.Code, w.Body.String())
	}
	body := decodeSpecCryptoResponse(t, w)
	if body["drained"] != true || body["generation"] != float64(row.Generation) {
		t.Fatalf("result=%v", body)
	}
	checkpoint, err := f.store.LoadCheckpoint(context.Background(), id)
	if err != nil || checkpoint == nil || probe.written.Load() != 2 {
		t.Fatalf("checkpoint=%v written=%d err=%v", checkpoint, probe.written.Load(), err)
	}
}

func TestAPIPauseDeadlineCannotFencePendingCommit(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	before, err := f.store.GetPipeline(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	w := apiDrainRequest(f.server, ctx, id)
	body := decodeSpecCryptoResponse(t, w)
	if w.Code != http.StatusGatewayTimeout || body["code"] != "pipeline_draining" || body["drained"] != false {
		t.Fatalf("deadline: %d %v", w.Code, body)
	}
	started := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if started.Code != http.StatusConflict {
		t.Fatalf("start while draining: %d %s", started.Code, started.Body.String())
	}
	reset := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/checkpoint/reset", nil)
	if reset.Code != http.StatusConflict {
		t.Fatalf("reset while draining: %d %s", reset.Code, reset.Body.String())
	}
	after, err := f.store.GetPipeline(context.Background(), id)
	if err != nil || after.Generation != before.Generation || after.DesiredState != "paused" {
		t.Fatalf("pending generation changed: before=%v after=%v err=%v", before, after, err)
	}
	probe.once.Do(func() { close(probe.release) })
	f.server.pipelines[id].Wait()
	retried := apiDrainRequest(f.server, context.Background(), id)
	if retried.Code != http.StatusOK {
		t.Fatalf("same pause retry: %d %s", retried.Code, retried.Body.String())
	}
}

func TestAPIPausePersistenceFailureIsVisibleAndRetryable(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	f.store.SetFailureInjector(func(operation string) error {
		if operation == "pipeline.observed_state" {
			return errors.New("injected observed-state failure")
		}
		return nil
	})
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- apiDrainRequest(f.server, context.Background(), id) }()
	waitDrainDesired(t, f, id)
	probe.once.Do(func() { close(probe.release) })
	w := <-result
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("save failure: %d %s", w.Code, w.Body.String())
	}
	f.store.SetFailureInjector(nil)
	retry := apiDrainRequest(f.server, context.Background(), id)
	if retry.Code != http.StatusOK {
		t.Fatalf("retry: %d %s", retry.Code, retry.Body.String())
	}
}

func TestAPIDrainMetadataBackends(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv("C7_TEST_METADATA_BACKEND", backend)
			t.Run("ack_checkpoint", TestAPIPauseWaitsForRealSinkAndCheckpoint)
			t.Run("timeout_fencing_retry", TestAPIPauseDeadlineCannotFencePendingCommit)
			t.Run("persistence_failure_retry", TestAPIPausePersistenceFailureIsVisibleAndRetryable)
		})
	}
}
