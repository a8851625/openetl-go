// Package resourcebudget bounds retained pipeline records, not arbitrary
// connector/plugin allocations or process RSS. Byte accounting uses JSON size.
package resourcebudget

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"gopkg.in/yaml.v3"
	"sync"
	"time"
)

type Limits struct {
	MaxInFlightRecords int64 `yaml:"max_inflight_records,omitempty" json:"max_inflight_records,omitempty"`
	MaxInFlightBytes   int64 `yaml:"max_inflight_bytes,omitempty" json:"max_inflight_bytes,omitempty"`
	MaxBatchRecords    int   `yaml:"max_batch_records,omitempty" json:"max_batch_records,omitempty"`
	MaxBatchBytes      int64 `yaml:"max_batch_bytes,omitempty" json:"max_batch_bytes,omitempty"`
	MaxParallelism     int   `yaml:"max_parallelism,omitempty" json:"max_parallelism,omitempty"`
}

func (l Limits) Defaults() Limits {
	if l.MaxInFlightRecords == 0 {
		l.MaxInFlightRecords = 10000
	}
	if l.MaxInFlightBytes == 0 {
		l.MaxInFlightBytes = 64 << 20
	}
	if l.MaxBatchRecords == 0 {
		l.MaxBatchRecords = 1000
	}
	if l.MaxBatchBytes == 0 {
		l.MaxBatchBytes = 8 << 20
	}
	if l.MaxParallelism == 0 {
		l.MaxParallelism = 4
	}
	return l
}

func (l Limits) Validate(batchSize, parallelism int) error {
	l = l.Defaults()
	if l.MaxInFlightRecords < 1 || l.MaxInFlightBytes < 1 || l.MaxBatchRecords < 1 || l.MaxBatchBytes < 1 || l.MaxParallelism < 1 {
		return fmt.Errorf("resource_budget limits must be positive")
	}
	if batchSize > l.MaxBatchRecords {
		return fmt.Errorf("batch_size %d exceeds resource_budget.max_batch_records %d", batchSize, l.MaxBatchRecords)
	}
	if parallelism > l.MaxParallelism {
		return fmt.Errorf("parallelism %d exceeds resource_budget.max_parallelism %d", parallelism, l.MaxParallelism)
	}
	if parallelism < 1 {
		parallelism = 1
	}
	if int64(batchSize) > l.MaxInFlightRecords/int64(parallelism) || l.MaxBatchBytes > l.MaxInFlightBytes/int64(parallelism) {
		return fmt.Errorf("resource_budget in-flight limits must fit one full batch per active worker")
	}
	return nil
}

type Snapshot struct {
	InFlightRecords  int64  `json:"inflight_records"`
	InFlightBytes    int64  `json:"inflight_bytes"`
	HighWaterRecords int64  `json:"inflight_records_high_water"`
	HighWaterBytes   int64  `json:"inflight_bytes_high_water"`
	WaitCount        int64  `json:"backpressure_wait_count"`
	WaitNanos        int64  `json:"backpressure_wait_ns"`
	Waiters          int64  `json:"backpressure_waiters"`
	Rejected         int64  `json:"resource_rejected_total"`
	Limits           Limits `json:"limits"`
}

type Pool struct {
	mu       sync.Mutex
	changed  chan struct{}
	snapshot Snapshot
}

func New(l Limits) *Pool {
	return &Pool{changed: make(chan struct{}), snapshot: Snapshot{Limits: l.Defaults()}}
}
func (p *Pool) Snapshot() Snapshot {
	if p == nil {
		return Snapshot{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snapshot
}
func EncodedSize(value any) (int64, error) {
	b, err := json.Marshal(value)
	if err != nil {
		return 0, fmt.Errorf("resource record size cannot be measured")
	}
	size := int64(len(b))
	if record, ok := value.(core.Record); ok {
		size += int64(len(record.Metadata.RawPayload))
	}
	return size, nil
}

func (p *Pool) Reject() {
	if p != nil {
		p.mu.Lock()
		p.snapshot.Rejected++
		p.mu.Unlock()
	}
}
func (p *Pool) CheckBatch(count int, bytes int64) error {
	if p == nil {
		return nil
	}
	l := p.snapshot.Limits
	if count > l.MaxBatchRecords || bytes > l.MaxBatchBytes {
		p.Reject()
		return fmt.Errorf("resource batch exceeds configured record/serialized-byte limit")
	}
	return nil
}

type Lease struct {
	pool           *Pool
	records, bytes int64
	once           sync.Once
}

func (l *Lease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		p := l.pool
		p.mu.Lock()
		defer p.mu.Unlock()
		p.snapshot.InFlightRecords -= l.records
		p.snapshot.InFlightBytes -= l.bytes
		close(p.changed)
		p.changed = make(chan struct{})
	})
}

func (p *Pool) Acquire(ctx context.Context, records, bytes int64) (*Lease, error) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	l := p.snapshot.Limits
	if records < 1 || bytes < 1 || records > l.MaxInFlightRecords || bytes > l.MaxInFlightBytes {
		p.snapshot.Rejected++
		p.mu.Unlock()
		return nil, fmt.Errorf("resource record exceeds configured in-flight limit")
	}
	started := time.Time{}
	defer func() {
		if !started.IsZero() {
			p.mu.Lock()
			p.snapshot.Waiters--
			p.snapshot.WaitNanos += time.Since(started).Nanoseconds()
			p.mu.Unlock()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return nil, err
		}
		if records <= l.MaxInFlightRecords-p.snapshot.InFlightRecords && bytes <= l.MaxInFlightBytes-p.snapshot.InFlightBytes {
			p.snapshot.InFlightRecords += records
			p.snapshot.InFlightBytes += bytes
			if p.snapshot.InFlightRecords > p.snapshot.HighWaterRecords {
				p.snapshot.HighWaterRecords = p.snapshot.InFlightRecords
			}
			if p.snapshot.InFlightBytes > p.snapshot.HighWaterBytes {
				p.snapshot.HighWaterBytes = p.snapshot.InFlightBytes
			}
			p.mu.Unlock()
			return &Lease{pool: p, records: records, bytes: bytes}, nil
		}
		if started.IsZero() {
			started = time.Now()
			p.snapshot.WaitCount++
			p.snapshot.Waiters++
		}
		changed := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.mu.Unlock()
			return nil, ctx.Err()
		case <-changed:
		}
		p.mu.Lock()
	}
}

// Strict budget keys prevent a misspelled limit from silently using defaults.
func (l *Limits) UnmarshalJSON(data []byte) error {
	type plain Limits
	var value plain
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return fmt.Errorf("invalid resource_budget fields: %w", err)
	}
	*l = Limits(value)
	return nil
}
func (l *Limits) UnmarshalYAML(node *yaml.Node) error {
	allowed := map[string]bool{"max_inflight_records": true, "max_inflight_bytes": true, "max_batch_records": true, "max_batch_bytes": true, "max_parallelism": true}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if !allowed[node.Content[i].Value] {
			return fmt.Errorf("unknown resource_budget field %q", node.Content[i].Value)
		}
	}
	type plain Limits
	var value plain
	if err := node.Decode(&value); err != nil {
		return err
	}
	*l = Limits(value)
	return nil
}
