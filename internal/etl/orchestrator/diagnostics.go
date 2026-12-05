package orchestrator

import (
	"context"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/diagnostics"
)

func (w *DAGRunnerWrapper) SetDiagnostics(b *diagnostics.Binding) {
	w.exec.runtimeMu.Lock()
	w.exec.diagnosticBinding = b
	w.exec.runtimeMu.Unlock()
}
func (e *DAGExecutor) diagnosticsBinding() *diagnostics.Binding {
	e.runtimeMu.RLock()
	b := e.diagnosticBinding
	e.runtimeMu.RUnlock()
	return b
}
func (e *DAGExecutor) emitDiagnostic(ctx context.Context, kind, outcome, code string, n int64, attempt int, position, target string) {
	e.diagnosticsBinding().Emit(ctx, kind, outcome, code, n, attempt, position, "", target)
}
func (e *DAGExecutor) diagnosticDLQ(ctx context.Context, rec core.Record, outcome string) {
	b := e.diagnosticsBinding()
	if b == nil {
		return
	}
	if diagnostics.BatchFrom(ctx).ID == "" {
		ctx = diagnostics.WithBatch(ctx, b.NewBatch())
	}
	hash := diagnostics.RecordHash(rec)
	code := ""
	if outcome == "failure" {
		code = "dlq_persistence_failed"
	}
	b.Emit(ctx, "dlq", outcome, code, 1, 0, "", diagnostics.Link(b.PipelineID, hash), "")
}
