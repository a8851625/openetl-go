package pipeline

import (
	"context"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
)

func (r *Runner) SetDiagnostics(b *diagnostics.Binding) {
	r.mu.Lock()
	r.diagnosticBinding = b
	r.mu.Unlock()
}
func (pr *ParallelRunner) SetDiagnostics(b *diagnostics.Binding) {
	for _, r := range pr.instances {
		r.SetDiagnostics(b)
	}
}
func (r *Runner) emitDiagnostic(ctx context.Context, kind, outcome, code string, records int64, attempt int, position, linked string) {
	r.mu.RLock()
	b := r.diagnosticBinding
	r.mu.RUnlock()
	b.Emit(ctx, kind, outcome, code, records, attempt, position, linked, "")
}
func (r *Runner) diagnosticDLQ(ctx context.Context, rec core.Record, outcome string) {
	hash := diagnostics.RecordHash(rec)
	r.mu.RLock()
	b := r.diagnosticBinding
	r.mu.RUnlock()
	if b == nil {
		return
	}
	if diagnostics.BatchFrom(ctx).ID == "" {
		ctx = diagnostics.WithBatch(ctx, b.NewBatch())
	}
	code := ""
	if outcome == "failure" {
		code = "dlq_persistence_failed"
	}
	b.Emit(ctx, "dlq", outcome, code, 1, 0, "", diagnostics.Link(b.PipelineID, hash), "")
}
