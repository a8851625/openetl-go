//go:build extism

package pluginsystem

import (
	"bytes"
	"context"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	_ "github.com/a8851625/openetl-go/internal/etl/source"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

func TestRealWASMProtectedUpgradeAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := sqlite.New(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m, err := NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { m.Close(ctx) }()
	yes := true
	timeout, pages, output := uint32(100), uint32(32), uint32(2)
	manifest := DefaultManifest("protected-upgrade", KindTransform, "1")
	manifest.Deterministic = &yes
	manifest.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages, OutputRecords: &output}
	wasm := limitsWASM(9999, 9998, 9997, 9996)
	expectRefusal := false
	install := func(validated bool) {
		t.Helper()
		before, err := store.GetPlugin(ctx, manifest.Name)
		if err != nil {
			t.Fatal(err)
		}
		var beforeWASM []byte
		if expectRefusal {
			if before == nil {
				t.Fatal("missing installed plugin")
			}
			beforeWASM, err = os.ReadFile(before.WASMPath)
			if err != nil {
				t.Fatal(err)
			}
		}
		attemptWASM := wasm
		if expectRefusal {
			// A distinct valid module makes accidental file replacement observable.
			attemptWASM = limitsWASM(8999, 8998, 8997, 8996)
		}
		err = m.InstallWithManifest(ctx, manifest, validated, attemptWASM)
		if expectRefusal {
			if err == nil {
				t.Fatal("unsafe upgrade published")
			}
			stored, loadErr := store.GetPlugin(ctx, manifest.Name)
			if loadErr != nil || stored == nil {
				t.Fatalf("stored plugin: %v", loadErr)
			}
			afterWASM, readErr := os.ReadFile(stored.WASMPath)
			if readErr != nil || !bytes.Equal(beforeWASM, afterWASM) || !reflect.DeepEqual(before, stored) {
				t.Fatalf("refusal changed WASM or persisted plugin metadata: %v", readErr)
			}
			parsed, parseErr := ParseManifestJSON(stored.ManifestJSON)
			if parseErr != nil || !parsed.DeterministicFor("transform") {
				t.Fatalf("rejected upgrade mutated storage: %v", parseErr)
			}
			// Simulate a stale instance restored outside normal installation.
			raw, _ := MarshalManifestJSON(manifest)
			lp, buildErr := buildLoadedPlugin(ctx, &storage.PluginEntry{Name: manifest.Name, Kind: string(manifest.Kind), Version: manifest.Version, ManifestJSON: raw, ManifestValidated: validated}, wasm)
			if buildErr != nil {
				t.Fatal(buildErr)
			}
			m.publishPlugin(ctx, manifest.Name, lp)
		} else if err != nil {
			t.Fatal(err)
		}
	}
	install(true)
	adapter := &pluginTransform{name: manifest.Name, manager: m, config: map[string]any{"allow_unsafe": true, "require_deterministic": false}}
	if err := adapter.RequireDeterministic(); err != nil {
		t.Fatal(err)
	}
	rec := fakeRecord()
	call := func() ([]core.Record, error) { return adapter.ApplyBatch(ctx, []core.Record{rec}) }
	if out, err := call(); err != nil || len(out) != 2 {
		t.Fatalf("valid %v %v", out, err)
	}
	// An in-flight call holds the same instance lock as its admission. Publication
	// may select a new instance; both boundaries must return only valid output.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			out, err := call()
			if err == nil && len(out) != 2 {
				t.Errorf("invalid output: %v", out)
			}
		}
	}()
	yes = false
	expectRefusal = true
	install(true)
	wg.Wait()
	assertRefused := func() {
		t.Helper()
		out, err := call()
		partial, ok := err.(core.PartialTransformError)
		if !ok || len(out) != 0 || len(partial.FailedRecords()) != 1 {
			t.Fatalf("rejected output lost DLQ record: %v %v", out, err)
		}
	}
	assertRefused()
	manifest.Deterministic = nil
	install(true)
	assertRefused()
	manifest.Deterministic = &yes
	yes = true
	install(false)
	assertRefused()
	manifest.Limits = nil
	install(true)
	assertRefused()
	manifest.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages, OutputRecords: &output}
	output = 1
	expectRefusal = false
	install(true)
	assertRefused()
	output = 2
	install(true)
	if out, err := call(); err != nil || len(out) != 2 {
		t.Fatalf("recovery %v %v", out, err)
	}
	m.Close(ctx)
	m, err = NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	adapter.manager = m
	if err := adapter.RequireDeterministic(); err != nil {
		t.Fatal(err)
	}
	if out, err := call(); err != nil || len(out) != 2 {
		t.Fatalf("reload %v %v", out, err)
	}
	// Verify the required policy remains independent of caller config.
	yes = false
	expectRefusal = true
	install(true)
	if err := adapter.RequireDeterministic(); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("restart accepted %v", err)
	}
}

func TestSourceReaderPreservesTerminalFailure(t *testing.T) {
	r := &pluginSourceReader{records: make(chan core.Record, 1), errors: make(chan error, 1)}
	r.records <- fakeRecord()
	close(r.records)
	r.errors <- context.Canceled
	close(r.errors)
	if _, err := r.Read(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Read(context.Background()); err != context.Canceled {
		t.Fatalf("failure became EOF: %v", err)
	}
}

func TestSourceBatchPreservesTerminalFailure(t *testing.T) {
	r := &pluginSourceReader{records: make(chan core.Record, 1), errors: make(chan error, 1)}
	r.records <- fakeRecord()
	close(r.records)
	r.errors <- context.Canceled
	close(r.errors)
	if batch, err := r.ReadBatch(context.Background(), 2); err != nil || len(batch) != 1 {
		t.Fatalf("batch %v %v", batch, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := r.Read(context.Background()); err != context.Canceled {
			t.Fatalf("terminal error became EOF: %v", err)
		}
	}
}

type admissionCountingSink struct{ written atomic.Int64 }

func (*admissionCountingSink) Name() string               { return "c82-counting" }
func (*admissionCountingSink) Open(context.Context) error { return nil }
func (*admissionCountingSink) Close() error               { return nil }
func (s *admissionCountingSink) Write(_ context.Context, records []core.Record) error {
	s.written.Add(int64(len(records)))
	return nil
}

func TestRealWASMRuntimeLimitUpgradeKeepsDurableDLQAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := sqlite.New(filepath.Join(dir, "runtime.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m, err := NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close(ctx)
	yes := true
	timeout, pages, output := uint32(100), uint32(32), uint32(2)
	manifest := DefaultManifest("c82-runtime", KindTransform, "1")
	manifest.Deterministic = &yes
	manifest.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages, OutputRecords: &output}
	install := func() {
		t.Helper()
		if err := m.InstallWithManifest(ctx, manifest, true, limitsWASM(9999, 9998, 9997, 9996)); err != nil {
			t.Fatal(err)
		}
	}
	install()
	m.RegisterTransforms()
	sink := &admissionCountingSink{}
	registry.RegisterSink("c82-counting", func(map[string]any) (core.Sink, error) { return sink, nil })
	input := filepath.Join(dir, "input.jsonl")
	if err := os.WriteFile(input, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	spec := &pipeline.Spec{Name: "c82-runtime", Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": input, "format": "json"}}, Transforms: []pipeline.TransformSpec{{Type: "plugin_c82-runtime", Config: map[string]any{"allow_unsafe": true, "require_deterministic": false}}}, Sink: pipeline.SinkSpec{Type: "c82-counting"}, Schedule: &pipeline.ScheduleConfig{Type: "dependency"}, BatchSize: 1, DLQ: &pipeline.DLQSpec{Enable: true}}
	cp := storage.NewCheckpointStoreAdapter(store)
	dlq := admissionDLQ{storage.NewDLQWriterAdapter(store)}
	runner, err := pipeline.NewRunner(spec, cp, dlq, nil)
	if err != nil {
		t.Fatal(err)
	}
	// A compliant limit change is revalidated on its own instance, not cached.
	output = 1
	install()
	if err := runner.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-runner.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("runtime did not settle")
	}
	if sink.written.Load() != 0 {
		t.Fatal("over-limit output reached sink")
	}
	items, err := store.ListDeadLetters(ctx, storage.DLQFilter{JobName: spec.Name, Limit: 10})
	if err != nil || len(items) != 1 {
		t.Fatalf("durable DLQ %v %v", items, err)
	}
	if !strings.Contains(items[0].Error, "output_records") {
		t.Fatalf("missing actionable failure: %s", items[0].Error)
	}
	// Fix limits and restart from the same input; DLQ stays visible until explicit replay.
	output = 2
	install()
	if err := cp.Delete(ctx, spec.Name); err != nil {
		t.Fatal(err)
	}
	runner, err = pipeline.NewRunner(spec, cp, dlq, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-runner.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("recovery did not settle")
	}
	if sink.written.Load() != 2 {
		t.Fatalf("recovery writes %d", sink.written.Load())
	}
	items, err = store.ListDeadLetters(ctx, storage.DLQFilter{JobName: spec.Name, Limit: 10})
	if err != nil || len(items) != 1 {
		t.Fatal("restart silently removed DLQ")
	}
}

type admissionDLQ struct{ *storage.DLQWriterAdapter }

func (d admissionDLQ) WriteDLQ(ctx context.Context, entry pipeline.DLQEntry) error {
	return d.WriteEntry(ctx, entry)
}

func TestRealWASMSourceSinkUpgradeAdmission(t *testing.T) {
	for _, kind := range []PluginKind{KindSource, KindSink} {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			store, err := sqlite.New(filepath.Join(dir, "db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			m, err := NewManager(store, filepath.Join(dir, "plugins"))
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close(ctx)
			yes := true
			timeout, pages := uint32(100), uint32(32)
			manifest := DefaultManifest("c82-"+string(kind), kind, "1")
			manifest.Deterministic = &yes
			manifest.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages}
			entry := requiredEntrypointForKind(kind)
			wasm := limitsWASMEntrypoint(entry, 9999, 9998, 0, 9996)
			if err := m.InstallWithManifest(ctx, manifest, true, wasm); err != nil {
				t.Fatal(err)
			}
			if err := m.requireDeterministic(manifest.Name, entry); err != nil {
				t.Fatal(err)
			}
			if kind == KindSink {
				if err := m.ExecSink(deterministicContext(ctx, true), manifest.Name, []core.Record{fakeRecord()}, nil); err != nil {
					t.Fatal(err)
				}
			}
			// Legacy metadata cannot replace the protected read/write export.
			yes = false
			if err := m.InstallWithManifest(ctx, manifest, true, wasm); err == nil {
				t.Fatal("unsafe read/write upgrade accepted")
			}
			yes = true
			timeout = 101
			if err := m.InstallWithManifest(ctx, manifest, true, wasm); err != nil {
				t.Fatal(err)
			}
			if kind == KindSource {
				reader, err := m.ExecSource(deterministicContext(ctx, true), manifest.Name, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := reader.Read(ctx); err != nil {
					t.Fatal(err)
				}
				reader.Close()
			} else {
				if err := m.ExecSink(deterministicContext(ctx, true), manifest.Name, []core.Record{fakeRecord()}, nil); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
