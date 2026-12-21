package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

type refusedDeterministicTransform struct{}

func (*refusedDeterministicTransform) Name() string { return "plugin_c82-refused" }
func (*refusedDeterministicTransform) Apply(_ context.Context, r core.Record) (core.Record, error) {
	panic("refused plugin executed")
}
func (*refusedDeterministicTransform) RequireDeterministic() error {
	return errors.New("plugin c82-refused entrypoint transform refused; install validated deterministic manifest")
}

func TestDeterministicLifecycleRefusalPreservesCheckpointAndRuntime(t *testing.T) {
	ctx := context.Background()
	s, ts := newTestHTTPServer(t)
	defer ts.Close()
	registry.RegisterTransform("plugin_c82-refused", func(map[string]any) (core.Transform, error) { return &refusedDeterministicTransform{}, nil })
	dir := t.TempDir()
	input := filepath.Join(dir, "input.jsonl")
	if err := os.WriteFile(input, []byte("{\"id\":1}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	spec := &pipeline.Spec{Name: "c82", Source: pipeline.SourceSpec{Type: "file", Config: map[string]any{"path": input, "format": "json"}}, Sink: pipeline.SinkSpec{Type: "file_sink", Config: map[string]any{"output_dir": filepath.Join(dir, "output"), "format": "jsonl"}}}
	runner, err := s.newRunner(spec)
	if err != nil {
		t.Fatal(err)
	}
	id := "c82-id"
	saveLifecycleTestPipeline(t, s, id, spec.Name, storage.PipelineDesiredStopped)
	s.pipelines[id] = runner
	s.specs[id] = spec
	cp := &storage.CheckpointRecord{JobName: id, Source: "file", Position: []byte(`{"offset":1}`)}
	if err := s.store.SaveCheckpoint(ctx, cp); err != nil {
		t.Fatal(err)
	}
	before, _ := s.store.LoadCheckpoint(ctx, id)
	rowBefore, _ := s.store.GetPipeline(ctx, id)
	spec.Transforms = []pipeline.TransformSpec{{Type: "plugin_c82-refused", Config: map[string]any{"allow_unsafe": true, "require_deterministic": false}}}
	for _, op := range []struct {
		name string
		run  func() error
	}{
		{"reset", func() error { _, err := s.resetManagedCheckpoint(ctx, id, runner); return err }},
		{"set", func() error {
			_, err := s.setManagedCheckpoint(ctx, id, runner, &storage.CheckpointRecord{JobName: id, Source: "file", Position: []byte(`{"offset":9}`)})
			return err
		}},
		{"rollout", func() error {
			return s.commitPreparedPipeline(ctx, id, spec.Name, "invalid", storage.PipelineDesiredStopped, runner, spec, nil, true, 0)
		}},
	} {
		t.Run(op.name, func(t *testing.T) {
			if err := op.run(); err == nil {
				t.Fatal("refused plugin admitted")
			}
			after, _ := s.store.LoadCheckpoint(ctx, id)
			rowAfter, _ := s.store.GetPipeline(ctx, id)
			if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(rowBefore, rowAfter) || s.pipelines[id] != runner {
				t.Fatal("refusal mutated checkpoint, lifecycle or runtime")
			}
		})
	}
	// Dependency recomputation protects even a file sink, before generation/history.
	spec.Schedule = &pipeline.ScheduleConfig{Type: "dependency"}
	if err := s.startManagedPipeline(ctx, id, runner); err == nil {
		t.Fatal("start admitted refused plugin")
	}
	rowAfter, _ := s.store.GetPipeline(ctx, id)
	if !reflect.DeepEqual(rowBefore, rowAfter) {
		t.Fatal("start advanced lifecycle")
	}
	// Restoring a compliant graph leaves checkpoint operations available.
	spec.Transforms = nil
	spec.Schedule = nil
	if _, err := s.resetManagedCheckpoint(ctx, id, runner); err != nil {
		t.Fatal(err)
	}
}
