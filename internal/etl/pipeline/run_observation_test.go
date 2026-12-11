package pipeline

import (
	"context"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/retry"
	"io"
	"sync"
	"testing"
	"time"
)

type observationSource struct{ records []core.Record }

func (s *observationSource) Name() string { return "observation-source" }
func (s *observationSource) Open(context.Context, *core.Checkpoint) (core.RecordReader, error) {
	return &observationReader{records: s.records}, nil
}

type observationReader struct {
	records []core.Record
	index   int
}

func (r *observationReader) Read(context.Context) (core.Record, error) {
	if r.index == len(r.records) {
		return core.Record{}, io.EOF
	}
	value := r.records[r.index]
	r.index++
	return value, nil
}
func (r *observationReader) Close() error { return nil }
func (r *observationReader) Snapshot(context.Context) (core.Checkpoint, error) {
	return core.Checkpoint{}, nil
}

type observationSink struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *observationSink) Name() string               { return "observation-sink" }
func (s *observationSink) Open(context.Context) error { return nil }
func (s *observationSink) Close() error               { return nil }
func (s *observationSink) Write(ctx context.Context, _ []core.Record) error {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRunObservationDoesNotAcknowledgeBlockedSinkAndResetsGeneration(t *testing.T) {
	records := []core.Record{{Operation: core.OpInsert, Data: map[string]any{"id": 1}, Metadata: core.Metadata{Table: "orders"}}, {Operation: core.OpInsert, Data: map[string]any{"id": 2}, Metadata: core.Metadata{Table: "items"}}}
	sink := &observationSink{entered: make(chan struct{}), release: make(chan struct{})}
	r := &Runner{spec: &Spec{Name: "observation", Source: SourceSpec{Type: "file"}}, source: &observationSource{records: records}, sink: sink, batchSize: 2, backpressureBuffer: 4, checkpointInterval: time.Second, flushInterval: 10 * time.Millisecond, retryConfig: retry.Config{MaxAttempts: 1}}
	r.SetRunGeneration(7)
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sink.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("write not reached")
	}
	observed := r.RunObservation()
	if observed.Generation != 7 || observed.StartedAt == nil || observed.Tables["orders"].Acknowledged != 0 || observed.Tables["items"].Acknowledged != 0 {
		t.Fatalf("blocked write observation: generation=%d started=%v tables=%v changed=%v", observed.Generation, observed.StartedAt, observed.Tables, observed.Changed)
	}
	close(sink.release)
	select {
	case <-r.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("run did not finish")
	}
	observed = r.RunObservation()
	if observed.Tables["orders"].Acknowledged != 1 || observed.Tables["items"].Acknowledged != 1 {
		t.Fatal("acknowledged tables missing")
	}
	observed.Tables["orders"] = TableDeliveryObservation{Acknowledged: 999}
	if r.RunObservation().Tables["orders"].Acknowledged != 1 {
		t.Fatal("caller mutated retained observation")
	}
	r.source = &observationSource{}
	r.SetRunGeneration(8)
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-r.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("empty run did not end")
	}
	observed = r.RunObservation()
	if observed.Generation != 8 || len(observed.Tables) != 0 {
		t.Fatal("previous generation acknowledgement leaked")
	}
}

func (r *observationReader) ReadBatch(ctx context.Context, n int) ([]core.Record, error) {
	var records []core.Record
	for len(records) < n {
		record, err := r.Read(ctx)
		if err != nil {
			if len(records) > 0 {
				return records, nil
			}
			return nil, err
		}
		records = append(records, record)
	}
	return records, nil
}
