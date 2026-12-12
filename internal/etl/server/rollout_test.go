package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

func apiRolloutSpec(f *serverFaultFixture) map[string]any {
	return map[string]any{"name": "drain-api", "batch_size": 2,
		"source": map[string]any{"type": "file", "config": map[string]any{"path": f.sourcePath, "format": "json"}},
		"sink":   map[string]any{"type": "file_sink", "config": map[string]any{"output_dir": filepath.Join(filepath.Dir(f.sourcePath), "new-target"), "format": "jsonl"}}}
}

func apiRolloutRequest(t *testing.T, s *Server, ctx context.Context, id string, spec map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	data, err := json.Marshal(map[string]any{"id": id, "spec": spec})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.RegisterHTTPRoutes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/api/v2/pipelines", bytes.NewReader(data)).WithContext(ctx))
	return w
}

func waitAPIRolloutDrain(t *testing.T, s *Server, id string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.RLock()
		runner := s.pipelines[id]
		s.mu.RUnlock()
		if runner.Status() == pipeline.StatusDraining {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("old runtime did not enter drain")
}

func TestAPIRolloutWaitsAndRollbackRestoresCutoverAfterRestart(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{71}, 32))
	t.Setenv("ETL_SPEC_ENCRYPTION_KEY", key)
	cipher, _ := storage.NewSpecCipher("default", key, "")
	f.server.specStore = f.server.specStore.WithCipher(cipher)
	old := f.server.pipelines[id]
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- apiRolloutRequest(t, f.server, context.Background(), id, apiRolloutSpec(f)) }()
	waitAPIRolloutDrain(t, f.server, id)
	if f.server.pipelines[id] != old {
		t.Fatal("new runtime published before old ACK")
	}
	row, _ := f.store.GetPipeline(context.Background(), id)
	if !strings.Contains(row.SpecYAML, apiDrainProbeSinkType) {
		t.Fatal("new target persisted before drain")
	}
	select {
	case w := <-result:
		t.Fatalf("rollout returned before drain: %d %s", w.Code, w.Body)
	default:
	}
	probe.once.Do(func() { close(probe.release) })
	w := <-result
	if w.Code != http.StatusOK {
		t.Fatalf("rollout=%d %s", w.Code, w.Body)
	}
	cutover, _ := f.store.LoadCheckpoint(context.Background(), id)
	if cutover == nil || probe.written.Load() != 2 {
		t.Fatal("old ACK/checkpoint absent")
	}
	version, _ := f.store.GetPipelineVersion(context.Background(), id, 1)
	if !strings.HasPrefix(version.CutoverCheckpoint, "enc:v1:default:") {
		t.Fatal("private snapshot not encrypted")
	}
	for _, path := range []string{"/versions", "/versions/1", "/versions/1/diff", "/export"} {
		response := specCryptoRequest(t, f.server, http.MethodGet, "/api/v2/pipelines/"+id+path, nil)
		if response.Code != http.StatusOK {
			t.Fatalf("public %s: %d %s", path, response.Code, response.Body)
		}
		if strings.Contains(response.Body.String(), "cutover_checkpoint") || strings.Contains(response.Body.String(), version.CutoverCheckpoint) {
			t.Fatal("public API exposed private checkpoint", path)
		}
	}
	file, err := os.OpenFile(f.sourcePath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteString("{\"id\":3}\n{\"id\":4}\n")
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	started := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if started.Code != http.StatusOK {
		t.Fatalf("new target start=%d %s", started.Code, started.Body)
	}
	f.server.pipelines[id].Wait()
	if err := f.server.prepareRunHistory(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	advanced, _ := f.store.LoadCheckpoint(context.Background(), id)
	if advanced == nil || bytes.Equal(advanced.Position, cutover.Position) {
		t.Fatal("new target did not advance checkpoint")
	}
	newTarget, err := readAPIRolloutTarget(filepath.Join(filepath.Dir(f.sourcePath), "new-target"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(newTarget), "3") || !strings.Contains(string(newTarget), "4") {
		t.Fatal("new target missing suffix", string(newTarget))
	}
	restarted, err := NewServer(f.store, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { restarted.StopAll() })
	if err := restarted.RestoreFromDB(context.Background()); err != nil {
		t.Fatal(err)
	}
	rolled := specCryptoRequest(t, restarted, http.MethodPost, "/api/v2/pipelines/"+id+"/versions/1/rollback", nil)
	if rolled.Code != http.StatusOK {
		t.Fatalf("rollback=%d %s", rolled.Code, rolled.Body)
	}
	restored, _ := f.store.LoadCheckpoint(context.Background(), id)
	if restored == nil || !apiRolloutJSONEqual(restored.Position, cutover.Position) {
		t.Fatal("rollback used advanced new-target checkpoint", restored, cutover)
	}
	if probe.written.Load() != 2 {
		t.Fatal("rollback wrote before explicit start")
	}
	started = specCryptoRequest(t, restarted, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if started.Code != http.StatusOK {
		t.Fatalf("old target start=%d %s", started.Code, started.Body)
	}
	restarted.pipelines[id].Wait()
	if probe.written.Load() != 4 {
		t.Fatalf("old target suffix was not replayed: written=%d", probe.written.Load())
	}
	if after, _ := readAPIRolloutTarget(filepath.Join(filepath.Dir(f.sourcePath), "new-target")); !bytes.Equal(after, newTarget) {
		t.Fatal("rollback changed new target business data")
	}
}

func TestAPIRolloutTimeoutAndFaultKeepOldBoundary(t *testing.T) {
	for _, failure := range []string{"timeout", "pipeline.version"} {
		t.Run(failure, func(t *testing.T) {
			f, probe, id := newAPIDrainFixture(t)
			old := f.server.pipelines[id]
			before, _ := f.store.GetPipeline(context.Background(), id)
			ctx := context.Background()
			cancel := func() {}
			if failure == "timeout" {
				// Leave enough time for the real file preflight, then expire while
				// the old sink remains deliberately blocked at its ACK boundary.
				ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
			} else {
				f.store.SetFailureInjector(func(op string) error {
					if op == failure {
						return errors.New("c7 version fault")
					}
					return nil
				})
			}
			defer cancel()
			result := make(chan *httptest.ResponseRecorder, 1)
			go func() { result <- apiRolloutRequest(t, f.server, ctx, id, apiRolloutSpec(f)) }()
			waitAPIRolloutDrain(t, f.server, id)
			if failure != "timeout" {
				probe.once.Do(func() { close(probe.release) })
			}
			w := <-result
			want := http.StatusInternalServerError
			if failure == "timeout" {
				want = http.StatusGatewayTimeout
			}
			if w.Code != want {
				t.Fatalf("failure=%d want=%d %s", w.Code, want, w.Body)
			}
			row, _ := f.store.GetPipeline(context.Background(), id)
			versions, _ := f.store.ListPipelineVersions(context.Background(), id)
			if row.SpecYAML != before.SpecYAML || row.Generation != before.Generation || len(versions) != 1 || f.server.pipelines[id] != old {
				t.Fatal("failed rollout changed old spec/version/generation/runtime")
			}
			probe.once.Do(func() { close(probe.release) })
			old.Wait()
			f.store.SetFailureInjector(nil)
			retry := apiRolloutRequest(t, f.server, context.Background(), id, apiRolloutSpec(f))
			if retry.Code != http.StatusOK {
				t.Fatalf("retry=%d %s", retry.Code, retry.Body)
			}
		})
	}
}

func TestAPIRolloutMetadataBackends(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv("C7_TEST_METADATA_BACKEND", backend)
			t.Run("drain_restart_rollback", TestAPIRolloutWaitsAndRollbackRestoresCutoverAfterRestart)
			t.Run("timeout_atomic_fault_retry", TestAPIRolloutTimeoutAndFaultKeepOldBoundary)
		})
	}
}

func readAPIRolloutTarget(dir string) ([]byte, error) {
	var data []byte
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !strings.HasSuffix(path, ".jsonl") {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		data = append(data, content...)
		return nil
	})
	return data, err
}
func apiRolloutJSONEqual(left, right []byte) bool {
	var a, b any
	first, second := json.NewDecoder(bytes.NewReader(left)), json.NewDecoder(bytes.NewReader(right))
	first.UseNumber()
	second.UseNumber()
	return first.Decode(&a) == nil && second.Decode(&b) == nil && reflect.DeepEqual(a, b)
}

func TestAPIScheduleCutoverRejectsCapturedOldRuntime(t *testing.T) {
	f := newServerFaultFixture(t)
	id := createServerFaultPipeline(t, f, false, "schedule-cutover", "one")
	old := f.server.pipelines[id]
	w := specCryptoRequest(t, f.server, http.MethodPut, "/api/v2/pipelines/"+id+"/schedule", map[string]any{"type": "periodic", "interval_sec": 60})
	if w.Code != http.StatusOK {
		t.Fatalf("schedule=%d %s", w.Code, w.Body)
	}
	if f.server.pipelines[id] == old {
		t.Fatal("schedule reused old callback identity")
	}
	before, _ := f.store.GetPipeline(context.Background(), id)
	if err := f.server.requestPipelineStart(context.Background(), id, old); !errors.Is(err, pipeline.ErrRunnerStopping) {
		t.Fatal("old start capture accepted", err)
	}
	if _, err := f.server.quiescePipeline(context.Background(), id, "paused", old); !errors.Is(err, pipeline.ErrRunnerStopping) {
		t.Fatal("old pause capture accepted", err)
	}
	after, _ := f.store.GetPipeline(context.Background(), id)
	if before.Generation != after.Generation || before.DesiredState != after.DesiredState {
		t.Fatal("old callback changed replacement lifecycle")
	}
}

func TestAPIUpdateSourceCoordinatesResetsAndRollbackRestores(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	probe.once.Do(func() { close(probe.release) })
	f.server.pipelines[id].Wait()
	if err := f.server.prepareRunHistory(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	before, _ := f.store.LoadCheckpoint(context.Background(), id)
	input := filepath.Join(filepath.Dir(f.sourcePath), "other-input.jsonl")
	if err := os.WriteFile(input, []byte("{\"id\":99}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	spec := apiRolloutSpec(f)
	spec["source"].(map[string]any)["config"].(map[string]any)["path"] = input
	w := apiRolloutRequest(t, f.server, context.Background(), id, spec)
	if w.Code != http.StatusOK {
		t.Fatalf("source update=%d %s", w.Code, w.Body)
	}
	if decodeSpecCryptoResponse(t, w)["checkpoint_reset"] != true {
		t.Fatal("source reset missing from response")
	}
	if cp, _ := f.store.LoadCheckpoint(context.Background(), id); cp != nil {
		t.Fatal("carried old byte offset into another file", cp)
	}
	start := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/start", nil)
	if start.Code != http.StatusOK {
		t.Fatalf("new source=%d %s", start.Code, start.Body)
	}
	f.server.pipelines[id].Wait()
	data, err := readAPIRolloutTarget(filepath.Join(filepath.Dir(f.sourcePath), "new-target"))
	if err != nil || !strings.Contains(string(data), "99") {
		t.Fatal("new source first record skipped", string(data), err)
	}
	rolled := specCryptoRequest(t, f.server, http.MethodPost, "/api/v2/pipelines/"+id+"/versions/1/rollback", nil)
	if rolled.Code != http.StatusOK {
		t.Fatalf("rollback=%d %s", rolled.Code, rolled.Body)
	}
	restored, _ := f.store.LoadCheckpoint(context.Background(), id)
	if restored == nil || !apiRolloutJSONEqual(restored.Position, before.Position) {
		t.Fatal("old source point not restored", restored, before)
	}
}

func TestAPIConcurrentRolloutsSerializeOneGenerationBoundary(t *testing.T) {
	f, probe, id := newAPIDrainFixture(t)
	before, _ := f.store.GetPipeline(context.Background(), id)
	results := make(chan *httptest.ResponseRecorder, 2)
	for _, target := range []string{"one", "two"} {
		spec := apiRolloutSpec(f)
		spec["sink"].(map[string]any)["config"].(map[string]any)["output_dir"] = filepath.Join(filepath.Dir(f.sourcePath), target)
		go func() { results <- apiRolloutRequest(t, f.server, context.Background(), id, spec) }()
	}
	waitAPIRolloutDrain(t, f.server, id)
	probe.once.Do(func() { close(probe.release) })
	for i := 0; i < 2; i++ {
		w := <-results
		if w.Code != http.StatusOK {
			t.Fatalf("concurrent update=%d %s", w.Code, w.Body)
		}
	}
	after, _ := f.store.GetPipeline(context.Background(), id)
	versions, _ := f.store.ListPipelineVersions(context.Background(), id)
	if after.Generation != before.Generation+2 || len(versions) != 3 || probe.written.Load() != 2 {
		t.Fatal("concurrent cutovers lost a commit or overlapped old writes", after, len(versions), probe.written.Load())
	}
	if after.SpecYAML != versions[0].SpecYAML {
		t.Fatal("current and latest version disagree")
	}
}
