package server

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/a8851625/openetl-go/internal/etl/plugin/pluginsystem"
)

// Report the declared object and a safe correction without reflecting arbitrary
// manifest values (including secret defaults) from parser/validator errors.
func writePluginManifestError(w http.ResponseWriter, name string, err error) {
	field, detail := "manifest", "invalid plugin manifest declaration"
	message := err.Error()
	switch {
	case strings.Contains(message, "duplicate manifest key"):
		detail = "duplicate manifest key; declare each key once"
	case strings.Contains(message, "unknown field"):
		detail = "unknown field in plugin manifest; use the documented declaration fields"
	case strings.Contains(message, "timeout_ms"):
		field, detail = "manifest.limits.timeout_ms", "timeout_ms must be in 1..300000"
	case strings.Contains(message, "memory_pages"):
		field, detail = "manifest.limits.memory_pages", "memory_pages must be in 1..65536"
	case strings.Contains(message, "output_records"):
		field, detail = "manifest.limits.output_records", "output_records must be in 1..1000000 and is supported for transforms only"
	case strings.Contains(message, "min_runtime_version"):
		field, detail = "manifest.min_runtime_version", "plugin min_runtime_version is required and must match "+pluginsystem.MinRuntimeVersionV1
	case strings.Contains(message, "ABI"):
		field, detail = "manifest.abi", "plugin ABI must match "+pluginsystem.ABIVersionV1
	case strings.Contains(message, "entrypoint") || strings.Contains(message, "must export"):
		field, detail = "manifest.entrypoints", "declare unique entrypoints: transform for transforms, read for sources, write for sinks"
	case strings.Contains(message, "config field"):
		field, detail = "manifest.config", "config fields require unique names and supported types/defaults"
	case strings.Contains(message, "kind"):
		field, detail = "manifest.kind", "manifest kind must match the install kind: source, sink or transform"
	case strings.Contains(message, "name"):
		field, detail = "manifest.name", "manifest name must match the install name"
	case strings.Contains(message, "version"):
		field, detail = "manifest.version", "manifest version must match the install version"
	}
	issue := PipelineIssue{Code: "invalid_plugin_manifest", Level: "error", Scope: "plugin", Plugin: name, Field: field,
		Message:     fmt.Sprintf("plugin %q: %s", name, detail),
		Remediation: "open My Plugins, correct " + field + " in the install/compile declaration and retry; consult /api/v2/plugins/schema plugin_abi for the supported contract; declaration checks do not prove guest execution or determinism"}
	writePipelineIssues(w, http.StatusBadRequest, "plugin_manifest", issue.Message, []PipelineIssue{issue}, nil)
}
