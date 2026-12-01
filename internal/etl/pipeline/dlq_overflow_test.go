package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

// A failed record outside the bounded retry queue is recoverable only from
// the old source checkpoint. Queue drain must never acknowledge that gap.
func TestRunnerDLQOverflowRemainsBlockedAfterRecovery(t *testing.T) {
	for _, count := range []int{maxPendingDLQ + 1, maxPendingDLQ + 37} {
		t.Run(stringCount(count), func(t *testing.T) {
			store := newMemoryCPStore()
			dlq := &flakyDLQ{failing: true}
			r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
			r.sink = &recordingSink{alwaysFail: true}
			r.retryConfig.MaxAttempts = 1
			r.writeBatch(context.Background(), overflowRecords(count))
			if checkpointSaved(t, store, r.spec.Name) {
				t.Fatal("failed DLQ records must not advance the source checkpoint")
			}
			dlq.setFailing(false)
			r.sink = &recordingSink{}
			r.writeBatch(context.Background(), overflowRecords(count + 1)[count:])
			r.flushPendingDLQ() // idle/shutdown retry must retain the missing range
			r.flushPendingCheckpoint(context.Background(), true)
			dlq.mu.Lock()
			persisted := len(dlq.entries)
			dlq.mu.Unlock()
			if persisted != maxPendingDLQ {
				t.Fatalf("fixture persisted %d entries, want %d", persisted, maxPendingDLQ)
			}
			if checkpointSaved(t, store, r.spec.Name) {
				t.Fatal("checkpoint advanced past a record that reached neither sink nor durable DLQ")
			}
			r.mu.RLock()
			blocked, overflowed, dropped := r.checkpointBlocked, r.pendingDLQOverflowed, r.pendingDLQDropped
			r.mu.RUnlock()
			if !blocked || !overflowed || dropped != int64(count-maxPendingDLQ) {
				t.Fatalf("missing gap fact: blocked=%v overflowed=%v dropped=%d", blocked, overflowed, dropped)
			}
			if r.Status() != StatusFailed || r.Stats().LastErrorCode != "dlq_replay_required" {
				t.Fatalf("overflow must expose a failed/replay-required outcome: status=%s stats=%#v", r.Status(), r.Stats())
			}
		})
	}
}

func TestRunnerDLQOverflowPartialAndCompleteFlushRetainReplayGap(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &limitedRecoveryDLQ{}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = &recordingSink{alwaysFail: true}
	r.retryConfig.MaxAttempts = 1
	r.writeBatch(context.Background(), overflowRecords(maxPendingDLQ+1))
	for _, budget := range []int{0, 250, 750, 0} {
		dlq.setBudget(budget)
		drained, _ := r.flushPendingDLQ()
		if drained {
			t.Fatal("queue emptiness is not durability when an overflowed record is missing")
		}
		r.mu.RLock()
		blocked, overflowed, dropped := r.checkpointBlocked, r.pendingDLQOverflowed, r.pendingDLQDropped
		r.mu.RUnlock()
		if !blocked || !overflowed || dropped != 1 {
			t.Fatalf("flush lost the replay gap: blocked=%v overflowed=%v dropped=%d", blocked, overflowed, dropped)
		}
	}
}

func TestRunnerDLQWithinCapacityStillRecovers(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &flakyDLQ{failing: true}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	r.sink = &recordingSink{alwaysFail: true}
	r.retryConfig.MaxAttempts = 1
	r.writeBatch(context.Background(), overflowRecords(maxPendingDLQ))
	dlq.setFailing(false)
	r.sink = &recordingSink{}
	r.writeBatch(context.Background(), overflowRecords(maxPendingDLQ + 1)[maxPendingDLQ:])
	if !checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("a fully persisted queue with no overflow must still unblock")
	}
}

func TestRunnerDLQOverflowRestartReplaysFromDurableCheckpoint(t *testing.T) {
	store := newMemoryCPStore()
	dlq := &flakyDLQ{failing: true}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	if err := store.Save(context.Background(), core.Checkpoint{JobName: r.spec.Name, Position: json.RawMessage(`{"offset":0}`)}); err != nil {
		t.Fatal(err)
	}
	source := &overflowReplaySource{records: overflowRecords(maxPendingDLQ + 2)}
	r.source = source
	r.sink = &recordingSink{alwaysFail: true}
	r.retryConfig.MaxAttempts = 1
	r.batchSize = maxPendingDLQ + 1
	r.backpressureBuffer = 32
	r.flushInterval = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	wait := func() {
		t.Helper()
		select {
		case <-r.Done():
		case <-ctx.Done():
			t.Fatalf("runner did not finish: %#v", r.Stats())
		}
	}
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	wait()
	if r.Status() != StatusFailed {
		t.Fatalf("overflow status = %s, want failed", r.Status())
	}
	dlq.setFailing(false)
	sink := &overflowReplaySink{ids: make(map[int64]bool)}
	r.sink = sink
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	wait()
	if len(source.openOffsets) != 2 || source.openOffsets[0] != 0 || source.openOffsets[1] != 0 {
		t.Fatalf("restart did not reopen the original durable range: %v", source.openOffsets)
	}
	if len(sink.ids) != maxPendingDLQ+2 || !sink.ids[int64(maxPendingDLQ+1)] {
		t.Fatalf("source replay missed an overflowed record: delivered=%d", len(sink.ids))
	}
	cp, err := store.Load(context.Background(), r.spec.Name)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := checkpoint.UnwrapForSource(cp)
	if err != nil || raw == nil || string(raw.Position) != `{"offset":1002}` {
		t.Fatalf("replayed checkpoint = %#v, err=%v", raw, err)
	}
}

type overflowReplaySource struct {
	records     []core.Record
	openOffsets []int64
}

func (*overflowReplaySource) Name() string { return "overflow-replay" }
func (s *overflowReplaySource) Open(_ context.Context, cp *core.Checkpoint) (core.RecordReader, error) {
	var position struct {
		Offset int64 `json:"offset"`
	}
	if cp != nil {
		if err := json.Unmarshal(cp.Position, &position); err != nil {
			return nil, err
		}
	}
	s.openOffsets = append(s.openOffsets, position.Offset)
	return &overflowReplayReader{records: s.records[position.Offset:]}, nil
}

type overflowReplayReader struct {
	checkpointTestReader
	records []core.Record
	index   int
}

func (r *overflowReplayReader) Read(context.Context) (core.Record, error) {
	if r.index == len(r.records) {
		return core.Record{}, io.EOF
	}
	rec := r.records[r.index]
	r.index++
	return rec, nil
}

type overflowReplaySink struct {
	recordingSink
	ids map[int64]bool
}

func (s *overflowReplaySink) Write(_ context.Context, records []core.Record) error {
	for _, rec := range records {
		s.ids[rec.Metadata.Offset] = true
	}
	return nil
}

func overflowRecords(count int) []core.Record {
	records := make([]core.Record, count)
	for i := range records {
		records[i] = core.Record{Data: map[string]any{"id": i + 1}, Metadata: core.Metadata{Offset: int64(i + 1)}}
	}
	return records
}

func stringCount(count int) string {
	if count == maxPendingDLQ+1 {
		return "one_missing"
	}
	return "multiple_missing"
}

type limitedRecoveryDLQ struct {
	mu      sync.Mutex
	budget  int
	entries []DLQEntry
}

func (d *limitedRecoveryDLQ) setBudget(budget int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.budget = budget
}
func (d *limitedRecoveryDLQ) WriteDLQ(_ context.Context, entry DLQEntry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.budget == 0 {
		return errors.New("injected DLQ outage")
	}
	d.budget--
	d.entries = append(d.entries, entry)
	return nil
}
func (*limitedRecoveryDLQ) Close() error { return nil }
