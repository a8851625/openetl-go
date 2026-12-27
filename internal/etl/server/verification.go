package server

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"gopkg.in/yaml.v3"
)

const verificationFreshFor = time.Minute

type verificationIdentity struct {
	Generation          int64             `json:"generation"`
	SpecVersion         int               `json:"spec_version"`
	SpecRevision        string            `json:"spec_revision"`
	ConnectionRevisions map[string]string `json:"connection_revisions"`
	RunIdentity         string            `json:"run_identity"`
	Read                int64             `json:"read"`
	Written             int64             `json:"written"`
	Failed              int64             `json:"failed"`
	DLQ                 int               `json:"dlq"`
	RecoveryRevision    string            `json:"recovery_revision,omitempty"`
}

type verificationMetadata struct {
	Identity  verificationIdentity `json:"identity"`
	State     string               `json:"state"`
	Reason    string               `json:"reason"`
	Persisted bool                 `json:"persisted"`
	CheckedAt time.Time            `json:"checked_at"`
}

// Per-process HMAC revisions bind secret-bearing configuration without
// persisting a dictionary-testable hash. A new process cannot call an old
// result current, including a stopped task whose generation did not change.
func (s *Server) verificationRevision(value any) string {
	s.verificationOnce.Do(func() {
		if _, err := rand.Read(s.verificationKey[:]); err != nil {
			panic(err)
		}
	})
	data, _ := json.Marshal(value)
	hash := hmac.New(sha256.New, s.verificationKey[:])
	hash.Write(data)
	return hex.EncodeToString(hash.Sum(nil))
}

func (s *Server) verificationContext(ctx context.Context, id string, runner pipeline.RunnerInterface) (verificationIdentity, *pipeline.Spec, error) {
	identity := verificationIdentity{ConnectionRevisions: map[string]string{}}
	row, err := s.pipelineLifecycle(ctx, id)
	if err != nil {
		return identity, nil, err
	}
	identity.Generation = row.Generation
	text, err := s.specStore.Get(ctx, id)
	if err != nil {
		return identity, nil, err
	}
	identity.SpecRevision = s.verificationRevision(text)
	versions, err := s.store.ListPipelineVersions(ctx, id)
	if err != nil {
		return identity, nil, err
	}
	for _, version := range versions {
		if version.Version > identity.SpecVersion {
			identity.SpecVersion = version.Version
		}
	}
	var spec pipeline.Spec
	if err := yaml.Unmarshal([]byte(text), &spec); err != nil {
		return identity, nil, err
	}
	// Resolve from the saved spec, never merge a new connection into an already
	// resolved runtime config whose old values would override the repair.
	for _, endpoint := range []struct {
		typ    *string
		config *map[string]any
		ref    string
	}{
		{&spec.Source.Type, &spec.Source.Config, normalizedConnectionRef(spec.Source.Connection, spec.Source.ConnectionRef)},
		{&spec.Sink.Type, &spec.Sink.Config, normalizedConnectionRef(spec.Sink.Connection, spec.Sink.ConnectionRef)},
	} {
		if endpoint.ref == "" {
			continue
		}
		connection, err := s.store.GetConnection(ctx, endpoint.ref)
		if err != nil {
			return identity, nil, err
		}
		if connection == nil {
			return identity, nil, fmt.Errorf("verification connection unavailable")
		}
		identity.ConnectionRevisions[endpoint.ref] = s.verificationRevision([]any{connection.Kind, connection.Type, connection.Config, connection.UpdatedAt})
		if *endpoint.typ == "" {
			*endpoint.typ = connection.Type
		}
		if *endpoint.typ != connection.Type {
			return identity, nil, fmt.Errorf("verification connection type changed")
		}
		*endpoint.config = mergeConnectionConfig(connection, *endpoint.config)
	}
	run := "saved"
	if runner != nil {
		stats := runner.Stats()
		identity.Read, identity.Written, identity.Failed = stats.RecordsRead, stats.RecordsWritten, stats.RecordsFailed
		if observer, ok := runner.(interface {
			RunObservation() pipeline.RunObservation
		}); ok {
			observation := observer.RunObservation()
			if observation.Changed {
				return identity, nil, fmt.Errorf("verification run changed")
			}
			if observation.StartedAt != nil {
				run = observation.StartedAt.UTC().Format(time.RFC3339Nano)
			}
		}
	}
	identity.RunIdentity = s.verificationRevision(run)
	count, err := s.dlqWriter.Count(ctx, id)
	if err != nil {
		return identity, nil, err
	}
	identity.DLQ = count
	identity.RecoveryRevision, err = s.recoveryVerificationRevision(ctx, id)
	if err != nil {
		return identity, nil, err
	}
	return identity, &spec, nil
}

// A replay can fail or only persist an ACK while the backlog count stays the
// same. Bind summaries to durable recovery facts as well as live runner stats.
// Bounded inspection never silently certifies an uninspected range.
func (s *Server) recoveryVerificationRevision(ctx context.Context, id string) (string, error) {
	recovery, ok := s.recoveryStore()
	if !ok {
		return "", nil // optional capability for third-party storage implementations.
	}
	events, err := recovery.ListRecoveryEvents(ctx, storage.RecoveryFilter{PipelineID: id, Limit: recoveryInspectionLimit})
	if err != nil {
		return "", err
	}
	if len(events) == recoveryInspectionLimit {
		return "", fmt.Errorf("verification recovery scope exceeds inspection limit")
	}
	var facts []any
	total := 0
	for _, event := range events {
		operations, err := recovery.ListRecoveryOperations(ctx, event.ID)
		if err != nil {
			return "", err
		}
		total += len(operations)
		if len(operations) == recoveryInspectionLimit || total > 5000 {
			return "", fmt.Errorf("verification operation scope exceeds inspection limit")
		}
		facts = append(facts, []any{event.ID, event.State, event.AttemptCount, event.RecordCount, event.ReplayedRows, event.AbandonedRows, event.DLQOpenRows, event.TrackingIncomplete})
		for _, operation := range operations {
			facts = append(facts, []any{operation.ID, operation.Kind, operation.State, operation.StartedAt, operation.FinishedAt, operation.AcknowledgedAt})
		}
	}
	unassociated, err := recovery.ListUnassociatedRecoveryOperations(ctx, id)
	if err != nil {
		return "", err
	}
	if len(unassociated) == recoveryInspectionLimit || total+len(unassociated) > 5000 {
		return "", fmt.Errorf("verification operation scope exceeds inspection limit")
	}
	for _, operation := range unassociated {
		facts = append(facts, []any{operation.ID, operation.Kind, operation.State, operation.StartedAt, operation.FinishedAt, operation.AcknowledgedAt})
	}
	return s.verificationRevision(facts), nil
}

func sameVerificationIdentity(a, b verificationIdentity) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func verificationState(report *reconcileReport, current verificationIdentity, err error, now time.Time) (string, string) {
	if err != nil {
		return "unknown", "state_unavailable"
	}
	if !sameVerificationIdentity(report.Verification.Identity, current) {
		return "historical", "run_or_configuration_changed"
	}
	if now.Sub(report.FinishedAt) > verificationFreshFor || report.FinishedAt.After(now) {
		return "historical", "expired"
	}
	if report.Verification.State == "historical" {
		return "historical", report.Verification.Reason
	}
	if report.Verification.State == "unknown" {
		return "unknown", report.Verification.Reason
	}
	if report.Verdict == reconcileVerdictError {
		return "unknown", "read_failed"
	}
	return "recent", "bounded_observation"
}

// Explicit projection excludes row samples, all digests, SQL/error text and
// endpoints. No raw report round-trip can accidentally extend this whitelist.
func safeVerificationReport(report *reconcileReport) *reconcileReport {
	out := &reconcileReport{PipelineID: report.PipelineID, PipelineName: report.PipelineName, PipelineStat: report.PipelineStat,
		Source: reconcileSideInfo{Type: report.Source.Type, Dialect: report.Source.Dialect, Database: report.Source.Database},
		Target: reconcileSideInfo{Type: report.Target.Type, Dialect: report.Target.Dialect, Database: report.Target.Database},
		Deep:   report.Deep, Buckets: report.Buckets, Summary: report.Summary, Verdict: report.Verdict,
		Limits: reconcileLimits(), StartedAt: report.StartedAt, FinishedAt: report.FinishedAt, DurationMS: report.DurationMS,
		Verification: report.Verification, Tables: []reconcileTableReport{}}
	for _, table := range report.Tables {
		out.Tables = append(out.Tables, reconcileTableReport{SourceTable: table.SourceTable, TargetTable: table.TargetTable,
			Verdict: table.Verdict, SourceRows: table.SourceRows, TargetRows: table.TargetRows,
			SourceRowsKnown: table.SourceRowsKnown, TargetRowsKnown: table.TargetRowsKnown,
			SourceReadMode: table.SourceReadMode, TargetReadMode: table.TargetReadMode, DigestMethod: table.DigestMethod,
			DigestEncoding: table.DigestEncoding, ContentCompared: table.ContentCompared, ComparisonScope: table.ComparisonScope,
			RowDelta: table.RowDelta, ComparedColumns: table.ComparedColumns, TargetColumnsUsed: table.TargetColumnsUsed,
			MissingTargetColumns: table.MissingTargetColumns, ExtraTargetColumns: table.ExtraTargetColumns, DurationMS: table.DurationMS})
	}
	return out
}

func (s *Server) persistVerification(ctx context.Context, report *reconcileReport, before verificationIdentity, runner pipeline.RunnerInterface) error {
	store, ok := storage.UnwrapStorage(s.store).(storage.VerificationStore)
	if !ok {
		return fmt.Errorf("verification persistence unavailable")
	}
	current, _, err := s.verificationContext(ctx, report.PipelineID, runner)
	report.Verification = &verificationMetadata{Identity: before, State: "recent", Reason: "bounded_observation", CheckedAt: time.Now().UTC(), Persisted: true}
	if err != nil {
		report.Verification.State, report.Verification.Reason = "unknown", "state_unavailable"
	} else if !sameVerificationIdentity(before, current) {
		report.Verification.State, report.Verification.Reason = "historical", "changed_during_query"
	} else if report.Verdict == reconcileVerdictError {
		report.Verification.State, report.Verification.Reason = "unknown", "read_failed"
	}
	payload, err := json.Marshal(safeVerificationReport(report))
	if err != nil {
		return err
	}
	saved, err := store.SaveVerification(ctx, &storage.VerificationSummary{PipelineID: report.PipelineID, FinishedAt: report.FinishedAt, Summary: payload})
	if err != nil {
		return err
	}
	if !saved {
		report.Verification.Persisted = false
		report.Verification.State, report.Verification.Reason = "historical", "superseded"
	}
	return nil
}

func (s *Server) handleLatestVerification(w http.ResponseWriter, r *http.Request, id string, runner pipeline.RunnerInterface) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	store, ok := storage.UnwrapStorage(s.store).(storage.VerificationStore)
	if !ok {
		writeSubmissionFailure(w, 503, "verification_unavailable", "cannot read saved verification")
		return
	}
	saved, err := store.GetVerification(r.Context(), id)
	if err != nil {
		writeSubmissionFailure(w, 503, "verification_unavailable", "cannot read saved verification")
		return
	}
	if saved == nil {
		json.NewEncoder(w).Encode(map[string]any{"pipeline_id": id, "report": nil})
		return
	}
	var report reconcileReport
	if json.Unmarshal(saved.Summary, &report) != nil || report.PipelineID != id || report.Verification == nil {
		writeSubmissionFailure(w, 503, "verification_invalid", "saved verification is unreadable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	identity, spec, stateErr := s.verificationContext(ctx, id, runner)
	report.Verification.State, report.Verification.Reason = verificationState(&report, identity, stateErr, time.Now())
	// Reachability checks never turn the saved counts into a new comparison.
	if report.Verification.State == "recent" && report.Verdict != reconcileVerdictUnsupported {
		if err := s.probeVerification(ctx, spec); err != nil {
			report.Verification.State, report.Verification.Reason = "unknown", "read_unavailable"
		}
	}
	report.Verification.CheckedAt = time.Now().UTC()
	json.NewEncoder(w).Encode(map[string]any{"pipeline_id": id, "report": &report})
}

func (s *Server) probeVerification(ctx context.Context, spec *pipeline.Spec) error {
	for _, open := range []func(context.Context, *pipeline.Spec) (*reconcileSide, error){s.openReconcileSource, s.openReconcileTarget} {
		side, err := open(ctx, spec)
		if err != nil {
			return err
		}
		_, err = side.query(ctx, "SELECT 1 AS ok", []string{"ok"})
		side.close()
		if err != nil {
			return err
		}
	}
	return nil
}
