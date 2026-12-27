package server

import (
	"context"
	"sort"
	"strconv"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// These are delivery facts. Even completed cleanup does not establish that a
// business key/version is present in the target's current reconciliation scope.
type recoveryRowOutcome struct {
	RowID       string `json:"row_id"`
	RecordHash  string `json:"record_hash"`
	OperationID string `json:"operation_id,omitempty"`
	State       string `json:"state"`
	Reason      string `json:"reason"`
}

type recoveryOutcomeSummary struct {
	Rows        []recoveryRowOutcome `json:"rows"`
	RowsLimit   int                  `json:"rows_limit"`
	UnknownRows int64                `json:"unrepresented_rows"`
	Incomplete  bool                 `json:"incomplete"`
	Method      string               `json:"method"`
	ObservedAt  time.Time            `json:"observed_at"`
}

func (s *Server) recoveryOutcomes(ctx context.Context, event *storage.RecoveryEvent, operations []*storage.RecoveryOperation) (*recoveryOutcomeSummary, error) {
	rows, err := s.dlqWriter.ReadFiltered(ctx, storage.DLQFilter{JobName: event.PipelineID, RecoveryEventID: event.ID, Limit: recoveryInspectionLimit})
	if err != nil {
		return nil, err
	}
	out := &recoveryOutcomeSummary{Rows: []recoveryRowOutcome{}, RowsLimit: recoveryInspectionLimit,
		Incomplete: event.TrackingIncomplete || len(operations) == recoveryInspectionLimit || int64(len(rows)) != event.DLQOpenRows,
		Method:     "durable_dlq_and_operations"}
	byID := map[int64]recoveryRowOutcome{}
	latest := map[int64]*storage.RecoveryOperation{}
	ambiguous := map[int64]bool{}
	for _, op := range operations {
		if op.EventID != event.ID || op.PipelineID != event.PipelineID || op.Kind == "dry_run" {
			continue
		}
		previous := latest[op.DLQRowID]
		if previous == nil || op.StartedAt.After(previous.StartedAt) {
			latest[op.DLQRowID], ambiguous[op.DLQRowID] = op, false
		} else if op.StartedAt.Equal(previous.StartedAt) && op.ID != previous.ID {
			ambiguous[op.DLQRowID] = true // backend time precision is not an ordering proof.
		}
	}
	for id, op := range latest {
		row := recoveryRowOutcome{RowID: strconv.FormatInt(id, 10), RecordHash: op.RecordHash, OperationID: op.ID, State: "unknown", Reason: "operation_result_unknown"}
		switch op.State {
		case "completed":
			row.State, row.Reason = "replayed", "sink_ack_and_atomic_removal_recorded"
		case "failed", "not_attempted":
			row.State, row.Reason = "failed", "replay_not_completed"
		case "started":
			row.State, row.Reason = "in_flight", "operation_started_liveness_unknown"
		case "acked":
			row.State, row.Reason = "acked", "sink_ack_recorded_cleanup_unconfirmed"
		case "abandoned":
			row.State, row.Reason = "abandoned", "deliberate_removal"
		}
		if ambiguous[id] {
			row.State, row.Reason = "unknown", "operation_order_unknown"
		}
		byID[id] = row
	}
	for _, current := range rows {
		row, ok := byID[current.ID]
		if !ok {
			row = recoveryRowOutcome{RowID: current.RowID, RecordHash: current.RecordHash, State: "pending", Reason: "durable_dlq_row_remains"}
		}
		if current.RecoveryTrackingError != "" {
			row.State, row.Reason = "unknown", "recovery_tracking_incomplete"
		} else if current.IdentityContext.ReplayState == core.DLQReplayStateSinkAcked {
			row.State, row.Reason = "acked", "sink_ack_recorded_cleanup_unconfirmed"
		} else if row.State == "replayed" || row.State == "abandoned" {
			row.State, row.Reason = "unknown", "dlq_and_operation_disagree"
		}
		byID[current.ID] = row
	}
	ids := make([]int64, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if len(out.Rows) == recoveryInspectionLimit {
			out.Incomplete = true
			break
		}
		out.Rows = append(out.Rows, byID[id])
	}
	out.UnknownRows = event.RecordCount - int64(len(out.Rows))
	if out.UnknownRows < 0 {
		out.UnknownRows = 0
		out.Incomplete = true
	}
	out.Incomplete = out.Incomplete || out.UnknownRows > 0
	out.ObservedAt = time.Now().UTC()
	return out, nil
}
