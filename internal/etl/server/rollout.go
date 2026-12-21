package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/orchestrator"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"gopkg.in/yaml.v3"
)

// commitPreparedPipeline is called with the per-ID lifecycle lock held. All
// validation/construction precedes entry, and a scheduler preparation cannot
// activate the candidate before the SQL boundary succeeds.
func (s *Server) commitPreparedPipeline(ctx context.Context, id, name, specYAML, status string, candidate pipeline.RunnerInterface, spec *pipeline.Spec, dag *orchestrator.PipelineSpec, reset bool, rollbackVersion int) error {
	if err := pipeline.ValidatePluginAdmission(spec, reset); err != nil {
		return err
	}
	if dag != nil {
		if err := orchestrator.ValidatePluginAdmission(dag, reset); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, apiDrainTimeout+5*time.Second)
	defer cancel()
	s.mu.RLock()
	old := s.pipelines[id]
	oldSpec, oldDAG := s.specs[id], s.dagSpecs[id]
	s.mu.RUnlock()
	row, err := s.store.GetPipeline(ctx, id)
	if err != nil {
		return err
	}
	expected := storage.RolloutExpectation{}
	if row != nil {
		expected.Generation = row.Generation
		versions, err := s.specStore.Versions(ctx, id)
		if err != nil {
			return err
		}
		if len(versions) == 0 {
			return storage.ErrCutoverCheckpointUnavailable
		}
		expected.Version = versions[0].Version
	}
	var schedule *orchestrator.ScheduleConfig
	if dag != nil {
		schedule = orchestratorSchedule(dag.Schedule)
	} else if spec != nil {
		schedule = orchestratorSchedule(spec.Schedule)
	}
	activation, err := s.prepareRuntimeSchedule(id, candidate, schedule)
	if err != nil {
		return fmt.Errorf("prepare pipeline schedule: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			s.rollbackRuntimeSchedule(activation, candidate)
		}
	}()
	if old != nil {
		if err := quiesceRuntime(ctx, storage.PipelineDesiredStopped, old); err != nil {
			return err
		}
		if !runtimeIsQuiescent(old) {
			return storage.ErrPipelineNotQuiescent
		}
		if err := s.prepareRunHistory(ctx, id); err != nil {
			return err
		}
	}
	keys := pipelineCheckpointKeys(id, oldSpec, oldDAG)
	keys = append(keys, pipelineCheckpointKeys(id, spec, dag)...)
	if rollbackVersion == 0 && rolloutCheckpointIncompatible(oldSpec, oldDAG, spec, dag) {
		reset = true
	}
	if isDeferredSchedule(schedule) {
		status = "scheduled"
	}
	if err := s.specStore.SaveRollout(ctx, id, name, specYAML, status, keys, reset, rollbackVersion, expected); err != nil {
		return fmt.Errorf("persist pipeline rollout: %w", err)
	}
	s.mu.Lock()
	s.registerPipelineLocked(id, name, candidate, spec, dag)
	s.mu.Unlock()
	if activation != nil && activation.replacement != nil {
		activation.oldRunner = activation.replacement.Commit()
	}
	committed = true
	return nil
}

func pipelineCheckpointKeys(id string, spec *pipeline.Spec, dag *orchestrator.PipelineSpec) []string {
	keys := []string{id}
	if spec != nil {

		if spec.Parallelism != nil {
			total := spec.Parallelism.Count
			if spec.Parallelism.Sharding != nil {
				total = spec.Parallelism.Sharding.LogicalShards
			}
			for i := 0; i < total; i++ {
				keys = append(keys, fmt.Sprintf("%s.shard-%d", id, i))
			}
		}
	}
	if dag != nil {
		for _, node := range dag.DAG.Nodes {
			if node != nil && node.Kind == orchestrator.KindSource {
				keys = append(keys, id+"-"+node.ID)
			}
		}
	}
	sort.Strings(keys)
	return keys
}

func writePipelineRolloutError(w http.ResponseWriter, err error) {
	status, code, remediation := http.StatusInternalServerError, "pipeline_rollout_failed", "Repair metadata storage and retry the same update. The old spec and checkpoint are retained."
	if errors.Is(err, pipeline.ErrDrainTimeout) || errors.Is(err, context.DeadlineExceeded) {
		status, code = http.StatusGatewayTimeout, "pipeline_draining"
		remediation = "Wait for the old generation to finish draining, then retry. Do not reset its checkpoint."
	}
	if errors.Is(err, pipeline.ErrDrainFailed) || errors.Is(err, storage.ErrPipelineNotQuiescent) {
		status, code = http.StatusConflict, "pipeline_drain_failed"
		remediation = "Repair runtime resources and restart with checkpoint/DLQ retained before retrying."
	}
	if errors.Is(err, storage.ErrPipelineGenerationFenced) {
		status, code = http.StatusConflict, "pipeline_generation_changed"
		remediation = "Reload the current spec and generation before retrying."
	}
	if errors.Is(err, storage.ErrCutoverCheckpointUnavailable) {
		status, code = http.StatusConflict, "cutover_checkpoint_unavailable"
		remediation = "Restore an intact metadata backup and its key, or arrange a reviewed source replay. Retain both targets."
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": err.Error(), "code": code, "remediation": remediation})
}

func (s *Server) commitPipelineSchedule(ctx context.Context, id, status string, runner pipeline.RunnerInterface, spec *pipeline.Spec, dag *orchestrator.PipelineSpec) error {
	var data []byte
	var err error
	if dag != nil {
		data, err = yaml.Marshal(dag)
	} else {
		data, err = pipeline.MarshalSpecYAML(spec)
	}
	if err != nil {
		return err
	}
	// A fresh identity prevents a callback captured by the old registration
	// from starting this replacement after it acquires the lifecycle lock.
	var candidate pipeline.RunnerInterface
	if dag != nil {
		var copy orchestrator.PipelineSpec
		if err := yaml.Unmarshal(data, &copy); err != nil {
			return err
		}
		dag = &copy
		exec, buildErr := orchestrator.NewDAGExecutor(runtimeDAGSpec(dag, id), s.cpAdapter, s.dlqWriter, s.alertManager)
		if buildErr != nil {
			return buildErr
		}
		candidate = orchestrator.NewDAGRunnerWrapper(exec)
	} else {
		var copy pipeline.Spec
		if err := yaml.Unmarshal(data, &copy); err != nil {
			return err
		}
		spec = &copy
		candidate, err = s.newRunner(runtimeSpec(spec, id))
		if err != nil {
			return err
		}
	}
	return s.commitPreparedPipeline(ctx, id, pipelineDisplayName(spec, dag, id), string(data), status, candidate, spec, dag, false, 0)
}

// Treat source coordinates or logical ownership changes conservatively: reset
// into replay rather than carrying an offset into another source/shard scope.
// Changing only execution concurrency or a sink preserves the source position.
func rolloutCheckpointIncompatible(old *pipeline.Spec, oldDAG *orchestrator.PipelineSpec, next *pipeline.Spec, nextDAG *orchestrator.PipelineSpec) bool {
	if old == nil && oldDAG == nil {
		return false
	}
	if (old != nil) != (next != nil) {
		return true
	}
	if old != nil {
		if !rolloutJSONSame(old.Source, next.Source) {
			return true
		}
		var a, b any
		if old.Parallelism != nil {
			a = old.Parallelism.Sharding
		}
		if next.Parallelism != nil {
			b = next.Parallelism.Sharding
		}
		return !rolloutJSONSame(a, b)
	}
	if oldDAG == nil || nextDAG == nil {
		return true
	}
	selectSources := func(dag *orchestrator.PipelineSpec) map[string]any {
		out := map[string]any{}
		for _, node := range dag.DAG.Nodes {
			if node != nil && node.Kind == orchestrator.KindSource {
				out[node.ID] = node
			}
		}
		return out
	}
	return !rolloutJSONSame(selectSources(oldDAG), selectSources(nextDAG))
}

func rolloutJSONSame(a, b any) bool {
	left, e1 := json.Marshal(a)
	right, e2 := json.Marshal(b)
	return e1 == nil && e2 == nil && bytes.Equal(left, right)
}

func (s *Server) checkCurrentRuntime(id string, runner pipeline.RunnerInterface) error {
	s.mu.RLock()
	current := s.pipelines[id]
	s.mu.RUnlock()
	if current != nil && current != runner {
		return fmt.Errorf("%w: runtime was replaced; reload current task", pipeline.ErrRunnerStopping)
	}
	return nil
}
