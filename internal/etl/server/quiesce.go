package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// Leave response time inside the HTTP server's write timeout. The runner's
// durable commit continues after this wait expires; a retry uses the same run.
const apiDrainTimeout = 20 * time.Second

type pipelineQuiesceResult struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Status        string `json:"status"`
	DesiredState  string `json:"desired_state"`
	ObservedState string `json:"observed_state"`
	Generation    int64  `json:"generation"`
	Drained       bool   `json:"drained"`
}

func runtimeIsQuiescent(runner pipeline.RunnerInterface) bool {
	if runner == nil {
		return true
	}
	if provider, ok := runner.(interface{ IsQuiescent() bool }); ok {
		return provider.IsQuiescent()
	}
	return runner.Status() != pipeline.StatusRunning && runner.Status() != pipeline.StatusDraining
}

func quiesceRuntime(ctx context.Context, desired string, runner pipeline.RunnerInterface) error {
	ctx, cancel := context.WithTimeout(ctx, apiDrainTimeout)
	defer cancel()
	if provider, ok := runner.(pipeline.ContextQuiescer); ok {
		if desired == storage.PipelineDesiredPaused {
			return provider.PauseContext(ctx)
		}
		return provider.StopContext(ctx)
	}
	status, done := runner.Status(), runner.Done()
	var err error
	if desired == storage.PipelineDesiredPaused {
		err = runner.Pause()
	} else {
		err = runner.Stop()
	}
	if err != nil {
		return err
	}
	if status == pipeline.StatusRunning || status == pipeline.StatusDraining {
		return pipeline.WaitForDrain(ctx, done)
	}
	return nil
}

func writePipelineQuiesceError(w http.ResponseWriter, runner pipeline.RunnerInterface, err error) {
	status, code, message := http.StatusInternalServerError, "pipeline_lifecycle_persistence", err.Error()
	remediation := "Repair metadata storage and retry the same task operation; retain its checkpoint and DLQ."
	if errors.Is(err, pipeline.ErrDrainTimeout) {
		status, code = http.StatusGatewayTimeout, "pipeline_draining"
		message = "The captured runtime is still draining; no completed pause/stop is confirmed."
		remediation = "Wait for the same task generation to finish, then retry this operation. Do not reset its checkpoint."
	} else if errors.Is(err, pipeline.ErrDrainFailed) {
		status, code, message = http.StatusConflict, "pipeline_drain_failed", err.Error()
		remediation = "Repair the reported runtime/storage failure and restart from the preserved checkpoint."
		var failure *pipeline.DrainError
		if errors.As(err, &failure) && failure.Code == "runtime_close_failed" {
			remediation = "Repair source/sink resources and restart the process to release them, retaining the checkpoint and DLQ."
		}
	} else if errors.Is(err, storage.ErrPipelineGenerationFenced) {
		status, code = http.StatusConflict, "pipeline_generation_changed"
		remediation = "Read the current task generation before retrying; this operation cannot confirm the replacement run."
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": message, "code": code,
		"status": runner.Status(), "drained": false, "remediation": remediation})
}
