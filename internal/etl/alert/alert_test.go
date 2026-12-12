package alert

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestManagerDropsWhenQueueFull(t *testing.T) {
	m := &Manager{
		queue:       make(chan Event, 1),
		dedup:       map[string]time.Time{},
		dedupWindow: time.Hour, // avoid dedup interference across distinct titles
	}
	// Fill the queue without a consumer.
	m.Send(context.Background(), Event{Title: "first", JobName: "p1", Level: LevelError})
	// Second distinct fingerprint should drop.
	m.Send(context.Background(), Event{Title: "second", JobName: "p2", Level: LevelError})
	if got := m.Dropped(); got != 1 {
		t.Fatalf("Dropped()=%d want 1", got)
	}
}

func TestManagerConcurrentSendAndClose(t *testing.T) {
	m := NewManager()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.Send(context.Background(), Event{Title: "concurrent close", JobName: "p", Level: LevelWarning})
		}()
	}
	m.Close()
	wg.Wait()
	m.Close()
	m.Send(context.Background(), Event{Title: "after close", JobName: "p", Level: LevelError})
}

type generationAlertProbe struct{ events chan Event }

func (*generationAlertProbe) Name() string                            { return "generation-probe" }
func (p *generationAlertProbe) Send(_ context.Context, e Event) error { p.events <- e; return nil }
func TestManagerDedupKeepsGenerationBoundaries(t *testing.T) {
	m := NewManager()
	probe := &generationAlertProbe{events: make(chan Event, 4)}
	m.Register(probe)
	for _, generation := range []string{"1", "2", "2"} {
		m.Send(context.Background(), Event{Title: "threshold", JobName: "p", Level: LevelError, Labels: map[string]string{"generation": generation}})
	}
	m.Close()
	if len(probe.events) != 2 {
		t.Fatalf("generation events=%d want2", len(probe.events))
	}
}
