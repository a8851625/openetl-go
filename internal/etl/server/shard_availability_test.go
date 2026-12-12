package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/alert"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/telemetry"
)

const apiShardSourceType = "test_c7_shard_availability_source"

type apiShardProbe struct {
	failOpen  [4]atomic.Bool
	panicRead [4]chan struct{}
}

var apiShardProbes sync.Map

func init() {
	registry.RegisterSource(apiShardSourceType, func(config map[string]any) (core.Source, error) {
		key, _ := config["probe"].(string)
		value, ok := apiShardProbes.Load(key)
		if !ok {
			return nil, errors.New("test shard probe unavailable")
		}
		index, _ := config["shard_index"].(int)
		return &apiShardSource{probe: value.(*apiShardProbe), index: index}, nil
	})
}

type apiShardSource struct {
	probe *apiShardProbe
	index int
}

func (*apiShardSource) Name() string { return apiShardSourceType }
func (s *apiShardSource) Open(context.Context, *core.Checkpoint) (core.RecordReader, error) {
	if s.probe.failOpen[s.index].Load() {
		return nil, errors.New("controlled API shard startup failure")
	}
	return &apiShardReader{source: s}, nil
}

type apiShardReader struct {
	source *apiShardSource
	offset int
}

func (r *apiShardReader) Read(ctx context.Context) (core.Record, error) {
	if r.offset < 4 {
		r.offset++
		return core.Record{Data: map[string]any{"id": r.offset}}, nil
	}
	select {
	case <-ctx.Done():
		return core.Record{}, ctx.Err()
	case <-r.source.probe.panicRead[r.source.index]:
		panic("controlled API shard runtime failure")
	}
}
func (r *apiShardReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	rec, err := r.Read(ctx)
	if err != nil {
		return nil, err
	}
	return []core.Record{rec}, nil
}
func (r *apiShardReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{Source: apiShardSourceType, Position: json.RawMessage(`{"offset":4}`), Timestamp: time.Now().UTC()}, nil
}
func (r *apiShardReader) CheckpointForRecord(context.Context, core.Record) (core.Checkpoint, error) {
	return r.Snapshot(context.Background())
}
func (*apiShardReader) Close() error { return nil }

type apiShardAlertProbe struct{ events chan alert.Event }

func (*apiShardAlertProbe) Name() string                                  { return "api-shard-alert-probe" }
func (p *apiShardAlertProbe) Send(_ context.Context, e alert.Event) error { p.events <- e; return nil }

func TestAPIShardQuotaHealthMetricsAndShutdownAgree(t *testing.T) {
	f := newServerFaultFixture(t)
	probe := &apiShardProbe{}
	for i := range probe.panicRead {
		probe.panicRead[i] = make(chan struct{})
	}
	probe.failOpen[0].Store(true)
	probe.failOpen[1].Store(true)
	apiShardProbes.Store(t.Name(), probe)
	sink := &apiDrainProbe{entered: make(chan struct{}, 10), release: make(chan struct{})}
	apiDrainProbes.Store(t.Name(), sink)
	alerts := &apiShardAlertProbe{events: make(chan alert.Event, 32)}
	f.server.alertManager.Register(alerts)
	t.Cleanup(func() {
		sink.once.Do(func() { close(sink.release) })
		f.server.StopAll()
		f.server.alertManager.Close()
		apiShardProbes.Delete(t.Name())
		apiDrainProbes.Delete(t.Name())
	})
	spec := map[string]any{"name": "quota-api", "batch_size": 1,
		"parallelism": map[string]any{"max_unavailable_shard_ratio": .5, "sharding": map[string]any{"logical_shards": 4, "strategy": "round_robin"}, "execution": map[string]any{"max_active_shards": 4}},
		"source":      map[string]any{"type": apiShardSourceType, "config": map[string]any{"probe": t.Name()}},
		"sink":        map[string]any{"type": apiDrainProbeSinkType, "config": map[string]any{"probe": t.Name()}}}
	created := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec})
	if created.Code != http.StatusOK {
		t.Fatalf("create=%d %s", created.Code, created.Body)
	}
	id, _ := decodeSpecCryptoResponse(t, created)["id"].(string)
	started := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if started.Code != http.StatusOK {
		t.Fatalf("start=%d %s", started.Code, started.Body)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-sink.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("healthy API shard did not write")
		}
	}
	assertAPIShardMetric(t, f.server, "degraded", 2, false)
	health := specCryptoRequest(t, f.server, http.MethodGet, "/api/v2/health", nil)
	var healthBody map[string]string
	if err := json.Unmarshal(health.Body.Bytes(), &healthBody); err != nil {
		t.Fatal(err)
	}
	if healthBody["status"] != telemetry.HealthDegraded || healthBody["pipeline_quota-api"] != "degraded" {
		t.Fatal("partial health", healthBody)
	}
	close(probe.panicRead[2])
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		state := f.server.pipelines[id].Stats().ShardAvailability
		if state != nil && state.ThresholdExceeded {
			break
		}
		time.Sleep(time.Millisecond)
	}
	assertAPIShardMetric(t, f.server, "failed", 3, true)
	detail := specCryptoRequest(t, f.server, http.MethodGet, "/api/v2/pipelines/"+id, nil)
	if decodeSpecCryptoResponse(t, detail)["status"] != "draining" {
		t.Fatal("threshold hid pending physical drain", detail.Body)
	}
	prom := specCryptoRequest(t, f.server, http.MethodGet, "/metrics", nil)
	if !strings.Contains(prom.Body.String(), `etl_shard_threshold_exceeded{pipeline="quota-api"} 1`) || !strings.Contains(prom.Body.String(), `etl_pipeline_health{pipeline="quota-api",health="failed"} 0`) {
		t.Fatal("Prometheus quota/health disagree", prom.Body)
	}
	pauseCtx, pauseCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	paused := apiDrainRequest(f.server, pauseCtx, id)
	pauseCancel()
	if paused.Code != http.StatusGatewayTimeout || decodeSpecCryptoResponse(t, paused)["drained"] != false {
		t.Fatal("quota pause falsely confirmed drain", paused.Code, paused.Body)
	}
	start := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if start.Code != http.StatusConflict {
		t.Fatal("replacement started before threshold drain", start.Code, start.Body)
	}
	found := false
	deadline = time.Now().Add(time.Second)
	for !found && time.Now().Before(deadline) {
		select {
		case event := <-alerts.events:
			if event.Labels["code"] == "shard_unavailable_threshold_exceeded" {
				found = event.Level == alert.LevelError && event.Labels["generation"] == "1"
			}
		case <-time.After(10 * time.Millisecond):
		}
	}
	if !found {
		t.Fatal("quota alert missing generation/severity")
	}
	sink.once.Do(func() { close(sink.release) })
	f.server.pipelines[id].Wait()
	if f.server.pipelines[id].Status() != pipeline.StatusFailed {
		t.Fatal("partial API batch falsely completed")
	}
	f.server.StopAll()
	row, err := f.store.GetPipeline(context.Background(), id)
	if err != nil || row.ObservedState != "failed" || row.Status != "failed" || row.DesiredState != "stopped" {
		t.Fatal("shutdown hid failed runtime state", row, err)
	}
}

func assertAPIShardMetric(t *testing.T, s *Server, health string, count int, exceeded bool) {
	t.Helper()
	response := specCryptoRequest(t, s, http.MethodGet, "/api/v2/metrics", nil)
	var body struct {
		Pipelines []telemetry.PipelineMetrics `json:"pipelines"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Pipelines) != 1 {
		t.Fatal("missing quota metrics", body)
	}
	m := body.Pipelines[0]
	if m.Health != health || m.UnavailableShards != count || m.ShardThresholdExceeded != exceeded || m.MaxUnavailableShardRatio != .5 || m.ShardGeneration != 1 {
		t.Fatalf("quota metric=%+v", m)
	}
}

func TestAPIShardQuotaRejectsInvalidRatio(t *testing.T) {
	f := newServerFaultFixture(t)
	for _, ratio := range []float64{-1, 1} {
		spec := recoverySpec(false, "invalid-quota", f.sourcePath, t.TempDir(), "test-secret", "one")
		spec["parallelism"] = map[string]any{"count": 2, "max_unavailable_shard_ratio": ratio}
		for _, path := range []string{"/api/v2/specs/validate", "/api/v2/pipelines"} {
			w := specCryptoRequest(t, f.server, http.MethodPost, path, map[string]any{"spec": spec})
			if path == "/api/v2/pipelines" && w.Code != http.StatusBadRequest {
				t.Fatal("invalid quota created", w.Code, w.Body)
			}
			if !strings.Contains(w.Body.String(), "max_unavailable_shard_ratio") {
				t.Fatal("invalid quota field missing", path, w.Body)
			}
		}
	}
}

func TestAPIShardQuotaRejectsUnprovenDistributedProfile(t *testing.T) {
	f := newServerFaultFixture(t)
	f.server.SetDistributed(true)
	spec := recoverySpec(false, "remote-quota", f.sourcePath, t.TempDir(), "test-secret", "one")
	spec["parallelism"] = map[string]any{"count": 2, "max_unavailable_shard_ratio": .5}
	w := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines", map[string]any{"spec": spec})
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "remote drain is unproven") {
		t.Fatal("unsupported remote quota accepted", w.Code, w.Body)
	}
}

var _ io.Closer = (*apiShardReader)(nil)
