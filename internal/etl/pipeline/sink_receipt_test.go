package pipeline

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/checkpoint"
	"github.com/a8851625/openetl-go/internal/etl/core"
)

// Model ClickHouse's acknowledgement lifecycle: any failed Write invalidates
// the latest token, including failure after an earlier table was written.
type receiptTestSink struct {
	recordingSink
	badID       int
	failBatch   bool
	partial     bool
	metadataErr bool
	last        map[string]any
	ackCalls    int
}

func (s *receiptTestSink) Write(_ context.Context, records []core.Record) error {
	s.last = nil
	if s.partial && len(records) > 1 {
		s.ackCalls++
		s.last = map[string]any{"token": "partial", "row_count": 1}
		return testPartialBatchError{}
	}
	if s.failBatch && len(records) > 1 {
		return core.ClassifiedError{Class: core.ErrorClassSchema, Err: errors.New("batch rejected")}
	}
	for _, rec := range records {
		if rec.Data["id"] == s.badID {
			return core.ClassifiedError{Class: core.ErrorClassSchema, Err: errors.New("bad row")}
		}
	}
	s.ackCalls++
	s.last = map[string]any{"token": fmt.Sprintf("ack-%d", s.ackCalls), "row_count": len(records)}
	return nil
}

func (s *receiptTestSink) SinkCommitMetadata(context.Context) (map[string]any, error) {
	if s.metadataErr || s.last == nil {
		return nil, errors.New("no acknowledged write")
	}
	return s.last, nil
}

func requireReceiptCheckpoint(t *testing.T, r *Runner, store *memoryCPStore, offset, written int) *checkpoint.Envelope {
	t.Helper()
	cp, err := store.Load(t.Context(), r.spec.Name)
	if err != nil || cp == nil {
		t.Fatalf("checkpoint missing: %v", err)
	}
	env, ok, err := checkpoint.ParseEnvelope(cp.Position)
	if err != nil || !ok || string(env.Source) != fmt.Sprintf(`{"offset":%d}`, offset) {
		t.Fatalf("checkpoint: %s %v", cp.Position, err)
	}
	if written > 0 && env.SinkCommit["record_count"] != float64(written) {
		t.Fatalf("written coverage: %#v", env.SinkCommit)
	}
	return env
}

func TestRunnerSinkReceiptsSurviveIsolationOrder(t *testing.T) {
	for _, bad := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("bad-%d", bad), func(t *testing.T) {
			store, dlq := newMemoryCPStore(), &captureDLQ{}
			r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
			s := &receiptTestSink{badID: bad, failBatch: true}
			r.sink = &SinkWriteHook{Sink: s, Hooks: &MetricsHooks{}}
			r.writeBatch(t.Context(), checkpointTestBatch())
			written := 1
			if bad == 0 {
				written = 2
			}
			env := requireReceiptCheckpoint(t, r, store, 2, written)
			if bad == 2 && s.last != nil {
				t.Fatal("failed last row did not invalidate mutable provider")
			}
			if bad == 0 && len(env.SinkCommit["writes"].([]any)) != 2 {
				t.Fatal("all-recovered isolation omitted a write receipt")
			}
			if r.Stats().RecordsDLQ != int64(2-written) {
				t.Fatalf("stats: %#v", r.Stats())
			}
		})
	}
}

func TestRunnerSinkReceiptsCoverThrottledAndLateDLQBoundaries(t *testing.T) {
	for _, rejectionOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("source-rejection-%v", rejectionOnly), func(t *testing.T) {
			store, dlq := newMemoryCPStore(), &flakyDLQ{failing: true}
			r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
			s := &receiptTestSink{badID: 2, failBatch: true}
			r.sink = s
			r.checkpointInterval, r.lastCheckpointSave = time.Hour, time.Now()
			first := checkpointTestBatch()
			first[0].Metadata.Table, first[1].Metadata.Table = "orders", "users"
			if rejectionOnly {
				first = first[1:]
				first[0].Rejection = &core.RecordRejection{Code: "parse", Message: "malformed source record"}
			}
			r.writeBatch(t.Context(), first)
			r.writeBatch(t.Context(), []core.Record{{Data: map[string]any{"id": 3}, Metadata: core.Metadata{Table: "orders", Offset: 3}}})
			if checkpointSaved(t, store, r.spec.Name) || r.flushPendingCheckpoint(t.Context(), true) {
				t.Fatal("DLQ gap was crossed")
			}
			dlq.setFailing(false)
			r.flushPendingDLQ()
			if !r.flushPendingCheckpoint(t.Context(), true) {
				t.Fatal("durable DLQ recovery did not release original boundary")
			}
			written := 2
			if rejectionOnly {
				written = 1
			}
			env := requireReceiptCheckpoint(t, r, store, 3, written)
			if !rejectionOnly && len(env.SinkCommit["writes"].([]any)) != 2 {
				t.Fatal("late DLQ recovery lost earlier acknowledged write")
			}
		})
	}
}

func TestRunnerSinkReceiptFailureStopsWithoutCheckpoint(t *testing.T) {
	store, dlq := newMemoryCPStore(), &flakyDLQ{failing: true}
	r := newCheckpointWriteBatchRunner(t, nil, store, dlq)
	s := &receiptTestSink{metadataErr: true}
	r.sink = s
	r.writeBatch(t.Context(), checkpointTestBatch())
	if checkpointSaved(t, store, r.spec.Name) || r.Status() != StatusFailed || r.Stats().LastErrorCode != "sink_commit_metadata_failed" {
		t.Fatalf("receipt failure: %#v", r.Stats())
	}
	s.metadataErr = false
	dlq.setFailing(false)
	r.flushPendingDLQ()
	r.writeBatch(t.Context(), []core.Record{{Data: map[string]any{"id": 3}, Metadata: core.Metadata{Offset: 3}}})
	if r.flushPendingCheckpoint(t.Context(), true) || checkpointSaved(t, store, r.spec.Name) {
		t.Fatal("later provider/DLQ recovery invented earlier acknowledgement")
	}
}

func TestRunnerSinkReceiptsUsePartialAcknowledgement(t *testing.T) {
	store := newMemoryCPStore()
	r := newCheckpointWriteBatchRunner(t, nil, store, &captureDLQ{})
	r.sink = &receiptTestSink{partial: true}
	r.writeBatch(t.Context(), checkpointTestBatch())
	requireReceiptCheckpoint(t, r, store, 2, 1)
}
