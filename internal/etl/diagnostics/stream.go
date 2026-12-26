// Package diagnostics exports a best-effort timeline without business payloads.
package diagnostics

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"encoding/json"
	"github.com/google/uuid"
)

type Config struct {
	Retention                       time.Duration
	MaxRows, QueueSize, SampleEvery int
}

func DefaultConfig() Config { return Config{24 * time.Hour, 10000, 256, 10} }
func (c Config) Validate() error {
	if c.Retention <= 0 || c.MaxRows < 1 || c.MaxRows > 1000000 || c.QueueSize < 1 || c.QueueSize > 10000 || c.SampleEvery < 1 {
		return fmt.Errorf("invalid diagnostic retention/queue/sampling configuration")
	}
	return nil
}

type Snapshot struct {
	Enqueued    uint64            `json:"enqueued"`
	Saved       uint64            `json:"saved"`
	Sampled     uint64            `json:"sampled_out"`
	Dropped     uint64            `json:"dropped"`
	Invalid     uint64            `json:"invalid"`
	SaveFailed  uint64            `json:"save_failed"`
	PurgeFailed uint64            `json:"purge_failed"`
	Queue       int               `json:"queue"`
	Capacity    int               `json:"queue_capacity"`
	Degraded    bool              `json:"degraded"`
	ByKind      map[string]uint64 `json:"saved_by_kind"`
}
type Stream struct {
	config                                                              Config
	store                                                               Store
	queue                                                               chan Event
	mu                                                                  sync.RWMutex
	started, closed                                                     bool
	done                                                                chan struct{}
	ctx                                                                 context.Context
	cancel                                                              context.CancelFunc
	enqueued, saved, sampled, dropped, invalid, saveFailed, purgeFailed atomic.Uint64
	writeUnhealthy, purgeUnhealthy                                      atomic.Bool
	kindMu                                                              sync.RWMutex
	byKind                                                              map[string]uint64
}

func New(store Store, c Config) (*Stream, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Stream{config: c, store: store, queue: make(chan Event, c.QueueSize), done: make(chan struct{}), ctx: ctx, cancel: cancel, byKind: map[string]uint64{}}, nil
}

type Batch struct {
	ID     string
	Sample bool
}
type batchKey struct{}
type bindingKey struct{}

// WithBinding carries runtime-owned identity to the durable DLQ adapter. It
// does not change the caller's deadline or the business persistence boundary.
func WithBinding(ctx context.Context, b *Binding) context.Context {
	return context.WithValue(ctx, bindingKey{}, b)
}

func BindingFrom(ctx context.Context) *Binding {
	b, _ := ctx.Value(bindingKey{}).(*Binding)
	return b
}

func WithBatch(ctx context.Context, b Batch) context.Context {
	return context.WithValue(ctx, batchKey{}, b)
}
func BatchFrom(ctx context.Context) Batch                { b, _ := ctx.Value(batchKey{}).(Batch); return b }
func CopyBatch(from, to context.Context) context.Context { return WithBatch(to, BatchFrom(from)) }
func Digest(data []byte) string                          { h := sha256.Sum256(data); return hex.EncodeToString(h[:]) }
func Link(pipeline, recordHash string) string            { return Digest([]byte(pipeline + ":" + recordHash)) }

type Binding struct {
	stream            *Stream
	PipelineID, RunID string
	HistoryID         int64
	seq               atomic.Uint64
}

func (s *Stream) Bind(pipeline string, history int64) *Binding {
	if s == nil {
		return nil
	}
	return &Binding{stream: s, PipelineID: pipeline, RunID: uuid.NewString(), HistoryID: history}
}
func (b *Binding) NewBatch() Batch {
	if b == nil {
		return Batch{}
	}
	return Batch{uuid.NewString(), b.seq.Add(1)%uint64(b.stream.config.SampleEvery) == 0}
}
func (b *Binding) Emit(ctx context.Context, kind, outcome, code string, records int64, attempt int, position, linked, target string) {
	if b == nil {
		return
	}
	batch := BatchFrom(ctx)
	e := Event{PipelineID: b.PipelineID, RunID: b.RunID, RunHistoryID: b.HistoryID, BatchID: batch.ID, Kind: kind, Outcome: outcome, Code: code, Records: records, Attempt: attempt, PositionSHA256: position, LinkedID: linked, TargetSHA256: target, CreatedAt: time.Now().UTC()}
	// Only successful batch events are sampled. Failures, DLQ, replay and
	// lifecycle boundaries are always offered to the bounded exporter.
	if outcome == "success" && batch.ID != "" && !batch.Sample && (kind == "sink_ack" || kind == "checkpoint") {
		b.stream.sampled.Add(1)
		return
	}
	b.stream.Emit(e)
}
func (s *Stream) Emit(e Event) {
	if s == nil {
		return
	}
	if ValidateEvent(&e) != nil {
		s.invalid.Add(1)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.dropped.Add(1)
		return
	}
	if !s.started {
		s.started = true
		go s.run()
	}
	select {
	case s.queue <- e:
		s.enqueued.Add(1)
	default:
		s.dropped.Add(1)
	}
}
func (s *Stream) run() {
	defer close(s.done)
	s.Purge()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case e, ok := <-s.queue:
			if !ok {
				return
			}
			ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
			var err error
			if s.store == nil {
				err = fmt.Errorf("diagnostic storage unavailable")
			} else {
				err = s.store.WriteDiagnosticEvent(ctx, &e, s.config.Retention, s.config.MaxRows)
			}
			cancel()
			if err != nil {
				s.saveFailed.Add(1)
				s.writeUnhealthy.Store(true)
			} else {
				s.saved.Add(1)
				s.writeUnhealthy.Store(false)
				s.kindMu.Lock()
				s.byKind[e.Kind]++
				s.kindMu.Unlock()
			}
		case <-ticker.C:
			s.Purge()
		case <-s.ctx.Done():
			s.dropped.Add(uint64(len(s.queue)))
			return
		}
	}
}
func (s *Stream) Purge() {
	ctx, cancel := context.WithTimeout(s.ctx, 2*time.Second)
	defer cancel()
	var err error
	if s.store == nil {
		err = fmt.Errorf("diagnostic storage unavailable")
	} else {
		_, err = s.store.PurgeDiagnosticEvents(ctx, time.Now().UTC().Add(-s.config.Retention), s.config.MaxRows)
	}
	s.purgeUnhealthy.Store(err != nil)
	if err != nil {
		s.purgeFailed.Add(1)
	}
}
func (s *Stream) Snapshot() Snapshot {
	if s == nil {
		return Snapshot{}
	}
	m := Snapshot{Enqueued: s.enqueued.Load(), Saved: s.saved.Load(), Sampled: s.sampled.Load(), Dropped: s.dropped.Load(), Invalid: s.invalid.Load(), SaveFailed: s.saveFailed.Load(), PurgeFailed: s.purgeFailed.Load(), Queue: len(s.queue), Capacity: cap(s.queue)}
	m.Degraded = s.writeUnhealthy.Load() || s.purgeUnhealthy.Load() || m.Dropped > 0 || m.Invalid > 0
	s.kindMu.RLock()
	m.ByKind = make(map[string]uint64, len(s.byKind))
	for k, v := range s.byKind {
		m.ByKind[k] = v
	}
	s.kindMu.RUnlock()
	return m
}
func (s *Stream) List(ctx context.Context, pipeline string, after int64, limit int) ([]*Event, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("diagnostic storage unavailable")
	}
	return s.store.ListDiagnosticEvents(ctx, pipeline, after, limit, time.Now().UTC().Add(-s.config.Retention))
}
func (s *Stream) Config() Config { return s.config }
func (s *Stream) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.queue)
		if !s.started {
			close(s.done)
		}
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		return fmt.Errorf("diagnostic drain: %w", ctx.Err())
	}
}

// RecordHash matches the stored DLQ identity without retaining the record.
func RecordHash(record any) string {
	data, err := json.Marshal(record)
	if err != nil {
		return ""
	}
	return Digest(data)
}

func (s *Stream) Start() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed && !s.started {
		s.started = true
		go s.run()
	}
}
