package server

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
)

type firstRunTable struct {
	SourceTable   string `json:"source_table"`
	TargetTable   string `json:"target_table"`
	Read          int64  `json:"read"`
	Acknowledged  int64  `json:"acknowledged"`
	ReadComplete  bool   `json:"read_complete"`
	Resumed       bool   `json:"resumed"`
	EmptySnapshot bool   `json:"empty_snapshot"`
	TargetExists  *bool  `json:"target_exists"`
	Stage         string `json:"stage"`
}

type firstRunReport struct {
	PipelineID      string          `json:"pipeline_id"`
	Generation      int64           `json:"generation"`
	Status          string          `json:"status"`
	CurrentRunKnown bool            `json:"current_run_known"`
	Stage           string          `json:"stage"`
	Read            int64           `json:"read"`
	Acknowledged    int64           `json:"acknowledged"`
	Tables          []firstRunTable `json:"tables"`
	DLQCount        *int            `json:"dlq_count"`
	CheckedAt       time.Time       `json:"checked_at"`
	Truncated       bool            `json:"truncated"`
}

func tableFirstRunStage(table firstRunTable) string {
	if table.Acknowledged > 0 {
		return "written_pending_verification"
	}
	if table.Read > 0 {
		return "in_flight"
	}
	if table.EmptySnapshot {
		if table.TargetExists == nil {
			return "empty_source_target_unknown"
		}
		if !*table.TargetExists {
			return "empty_source_target_missing"
		}
		return "empty_source_pending_verification"
	}
	return "waiting_for_first_batch"
}

func (s *Server) handleFirstRun(w http.ResponseWriter, r *http.Request, id string, spec *pipeline.Spec, runner pipeline.RunnerInterface) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	row, err := s.pipelineLifecycle(r.Context(), id)
	if err != nil || row == nil {
		writeSubmissionFailure(w, 503, "first_run_unavailable", "cannot read current task state")
		return
	}
	result := firstRunReport{PipelineID: id, Generation: row.Generation, Status: row.ObservedState, Stage: "unknown", Tables: []firstRunTable{}, CheckedAt: time.Now().UTC()}
	if count, err := s.dlqWriter.Count(r.Context(), id); err == nil {
		result.DLQCount = &count
	}
	if runner != nil {
		result.Status = string(runner.Status())
	}
	observer, ok := runner.(interface {
		RunObservation() pipeline.RunObservation
	})
	if !ok {
		json.NewEncoder(w).Encode(result)
		return
	}
	observation := observer.RunObservation()
	result.CurrentRunKnown = observation.Generation == row.Generation && observation.StartedAt != nil && !observation.Changed
	result.Truncated = observation.Truncated
	if !result.CurrentRunKnown {
		if result.Status == "stopped" || row.Generation == 0 {
			result.Stage = "saved"
		}
		if result.Status == "failed" || result.Status == "restore_failed" {
			result.Stage = "needs_attention"
		}
		json.NewEncoder(w).Encode(result)
		return
	}
	stats := runner.Stats()
	result.Read, result.Acknowledged = stats.RecordsRead, stats.RecordsWritten // reset by Start; not cumulative metrics.
	names := map[string]bool{}
	if observation.Source != nil {
		result.Truncated = result.Truncated || observation.Source.Truncated
		for name := range observation.Source.Tables {
			names[name] = true
		}
	}
	for name := range observation.Tables {
		names[name] = true
	}
	if spec != nil {
		tables, _ := reconcileSourceTables(spec)
		for _, name := range tables {
			if name != "*" {
				names[name] = true
			}
		}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)
	probeCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	var target *reconcileSide
	openedTarget := false
	for _, name := range ordered {
		if len(result.Tables) >= 256 {
			result.Truncated = true
			break
		}
		delivery := observation.Tables[name]
		table := firstRunTable{SourceTable: name, Read: delivery.Read, Acknowledged: delivery.Acknowledged}
		if spec != nil {
			table.TargetTable = reconcileTargetTable(spec, name)
		}
		if observation.Source != nil {
			read, known := observation.Source.Tables[name]
			table.ReadComplete = known && read.Complete
			table.Resumed = read.Resumed
			table.EmptySnapshot = known && read.Complete && !read.Resumed && !read.Skipped && read.RowsEmitted == 0 && delivery.Read == 0 && delivery.Acknowledged == 0
		}
		if table.EmptySnapshot && spec != nil && table.TargetTable != "" {
			if !openedTarget {
				target, _ = s.openReconcileTarget(probeCtx, spec)
				openedTarget = true
				if target != nil {
					defer target.close()
				}
			}
			if target != nil {
				columnsFn := reconcileColumns
				if s.reconcileColumnsFn != nil {
					columnsFn = s.reconcileColumnsFn
				}
				if columns, _, err := columnsFn(probeCtx, target, table.TargetTable); err == nil {
					exists := len(columns) > 0
					table.TargetExists = &exists
				}
			}
		}
		table.Stage = tableFirstRunStage(table)
		result.Tables = append(result.Tables, table)
	}
	result.Stage = "waiting_for_first_batch"
	if result.Acknowledged > 0 {
		result.Stage = "written_pending_verification"
	} else if result.Read > 0 {
		result.Stage = "in_flight"
	} else {
		for _, table := range result.Tables {
			if table.EmptySnapshot {
				result.Stage = table.Stage
				break
			}
		}
	}
	if result.Status == "failed" || result.Status == "restore_failed" || (result.DLQCount != nil && *result.DLQCount > 0) {
		result.Stage = "needs_attention"
	}
	if (result.Status == "completed" || result.Status == "stopped") && result.Acknowledged == 0 && result.Stage == "waiting_for_first_batch" {
		result.Stage = "ended_without_ack"
	}
	if result.Truncated {
		result.Stage = "unknown"
	}
	json.NewEncoder(w).Encode(result)
}
