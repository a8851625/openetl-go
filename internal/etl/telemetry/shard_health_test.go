package telemetry

import "testing"

func TestShardAvailabilityHealthUsesCurrentFacts(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   PipelineHealthInput
		want PipelineHealth
	}{
		{"partial_running", PipelineHealthInput{Status: "running", UnavailableShards: 1}, PipelineDegraded},
		{"threshold_draining", PipelineHealthInput{Status: "draining", UnavailableShards: 2, ShardThresholdExceeded: true}, PipelineFailed},
		{"recovered_generation", PipelineHealthInput{Status: "running"}, PipelineHealthy},
		{"normal_paused", PipelineHealthInput{Status: "paused"}, PipelinePaused},
		{"normal_completed", PipelineHealthInput{Status: "completed"}, PipelineCompleted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := DerivePipelineHealth(tc.in, DefaultHealthThresholds()); got != tc.want {
				t.Fatalf("health=%s want%s", got, tc.want)
			}
		})
	}
}
