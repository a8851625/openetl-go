package pipeline

import "testing"

func TestDeterministicSinkContracts(t *testing.T) {
	for _, tc := range []struct {
		kind     string
		config   map[string]any
		required bool
	}{
		{"mysql", nil, true}, {"mysql", map[string]any{"pk_columns": []string{"id"}}, true},
		{"postgres", map[string]any{"pk_columns_from_metadata": true, "allow_unsafe": true}, true},
		{"jdbc", map[string]any{"batch_mode": "replace"}, true},
		{"mysql", map[string]any{"batch_mode": "increment"}, false},
		{"clickhouse", map[string]any{"version_mode": "source_order", "require_deterministic": false}, true},
		{"file_sink", nil, false}, {"redis", nil, true},
	} {
		if got := SinkRequiresDeterministicPlugins(tc.kind, tc.config); got != tc.required {
			t.Fatalf("%s %v: %v", tc.kind, tc.config, got)
		}
	}
}
