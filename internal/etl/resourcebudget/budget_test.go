package resourcebudget

import (
	"context"
	"errors"
	"github.com/a8851625/openetl-go/internal/etl/core"
	"sync"
	"testing"
	"time"
)

func testLimits() Limits {
	return Limits{MaxInFlightRecords: 2, MaxInFlightBytes: 100, MaxBatchRecords: 1, MaxBatchBytes: 50, MaxParallelism: 1}
}
func TestPoolBackpressureAndRelease(t *testing.T) {
	pool := New(testLimits())
	lease, err := pool.Acquire(context.Background(), 2, 100)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan *Lease, 1)
	go func() {
		next, err := pool.Acquire(context.Background(), 1, 20)
		if err == nil {
			result <- next
		}
	}()
	deadline := time.Now().Add(time.Second)
	for pool.Snapshot().Waiters != 1 {
		if time.Now().After(deadline) {
			t.Fatal("waiter not observable")
		}
		time.Sleep(time.Millisecond)
	}
	if snapshot := pool.Snapshot(); snapshot.InFlightRecords != 2 || snapshot.InFlightBytes != 100 || snapshot.HighWaterRecords != 2 {
		t.Fatalf("bad bound: %+v", snapshot)
	}
	select {
	case <-result:
		t.Fatal("acquisition exceeded hard bound")
	default:
	}
	lease.Release()
	lease.Release()
	select {
	case next := <-result:
		next.Release()
	case <-time.After(time.Second):
		t.Fatal("release did not unblock producer")
	}
	snapshot := pool.Snapshot()
	if snapshot.InFlightRecords != 0 || snapshot.InFlightBytes != 0 || snapshot.Waiters != 0 || snapshot.WaitCount != 1 || snapshot.WaitNanos <= 0 {
		t.Fatalf("lease/wait accounting: %+v", snapshot)
	}
}
func TestPoolCancelAndConcurrentBound(t *testing.T) {
	pool := New(testLimits())
	held, err := pool.Acquire(context.Background(), 2, 100)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = pool.Acquire(ctx, 1, 10); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled acquisition accepted")
	}
	if _, err = pool.Acquire(context.Background(), 3, 1); err == nil {
		t.Fatal("oversized reservation accepted")
	}
	held.Release()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				lease, err := pool.Acquire(context.Background(), 1, 40)
				if err != nil {
					return
				}
				lease.Release()
			}
		}()
	}
	wg.Wait()
	snapshot := pool.Snapshot()
	if snapshot.InFlightRecords != 0 || snapshot.InFlightBytes != 0 || snapshot.HighWaterRecords > 2 || snapshot.HighWaterBytes > 100 {
		t.Fatalf("concurrent bound leaked: %+v", snapshot)
	}
}
func TestAdmissionLimitRejectRelease(t *testing.T) {
	gate := NewAdmission(1)
	release, err := gate.Acquire("one")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = gate.Acquire("two"); !errors.Is(err, ErrAdmissionRejected) {
		t.Fatal("concurrency admission not enforced")
	}
	if snapshot := gate.Snapshot(); snapshot.Active != 1 || snapshot.Waiting != 1 || snapshot.RejectedTotal != 1 {
		t.Fatalf("admission not visible: %+v", snapshot)
	}
	release()
	release()
	next, err := gate.Acquire("two")
	if err != nil {
		t.Fatal(err)
	}
	next()
	if snapshot := gate.Snapshot(); snapshot.Active != 0 || snapshot.Waiting != 0 {
		t.Fatalf("admission leak: %+v", snapshot)
	}
}

func TestEncodedSizeCountsRetainedRawPayload(t *testing.T) {
	record := core.Record{Data: map[string]any{"id": 1}}
	plain, err := EncodedSize(record)
	if err != nil {
		t.Fatal(err)
	}
	record.Metadata.RawPayload = make([]byte, 4096)
	retained, err := EncodedSize(record)
	if err != nil || retained != plain+4096 {
		t.Fatalf("raw payload bypassed byte budget: plain=%d retained=%d err=%v", plain, retained, err)
	}
}
