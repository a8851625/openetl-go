package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
	"github.com/google/uuid"
)

func TestDAGDiagnosticAckAllTargetsCheckpointAndObserverFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeline", true: "observer_failure"}[fail], func(t *testing.T) {
			e, store := budgetDAGFixture(t, 1, 1, 2)
			cfg := diagnostics.DefaultConfig()
			cfg.SampleEvery = 1
			stream, _ := diagnostics.New(store, cfg)
			binding := stream.Bind(uuid.NewString(), 0)
			NewDAGRunnerWrapper(e).SetDiagnostics(binding)
			if fail {
				store.SetFailureInjector(func(op string) error {
					if op == "diagnostics.save" {
						return errors.New("event storage unavailable")
					}
					return nil
				})
			}
			first := &dagBudgetSink{}
			second := &dagBudgetSink{entered: make(chan struct{}), allow: make(chan struct{})}
			e.sinks["sink0"] = first
			e.sinks["sink1"] = second
			if err := e.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			<-second.entered

			if !fail && stream.Snapshot().ByKind["checkpoint"] != 0 {
				t.Fatal("event claimed premature checkpoint")
			}

			close(second.allow)
			waitBudgetDAG(t, e)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := stream.Close(ctx); err != nil {
				t.Fatal(err)
			}
			cp, err := store.LoadCheckpoint(context.Background(), "dag-budget-src")
			if err != nil || cp == nil || first.rows != 1 || second.rows != 1 {
				t.Fatal("observer changed graph delivery")
			}
			if fail {
				if stream.Snapshot().SaveFailed == 0 || !stream.Snapshot().Degraded {
					t.Fatal("observer failure invisible")
				}
				return
			}
			events, err := stream.List(context.Background(), binding.PipelineID, 0, 100)
			if err != nil {
				t.Fatal(err)
			}
			acks := map[string]bool{}
			targets := map[string]bool{}
			checkpoints := 0
			for _, event := range events {
				if event.Kind == "sink_ack" {
					acks[event.BatchID] = true
					targets[event.TargetSHA256] = true
				}
				if event.Kind == "checkpoint" {
					checkpoints++
					if !acks[event.BatchID] || event.PositionSHA256 != diagnostics.Digest(cp.Position) {
						t.Fatal("graph checkpoint correlation/digest broken")
					}
				}
			}
			if len(acks) != 2 || len(targets) != 2 || checkpoints != 1 {
				t.Fatalf("incomplete graph timeline: %+v", events)
			}
		})
	}
}
