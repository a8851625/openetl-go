package pipeline

import (
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"strings"
)

// RequiresDeterministicPlugins follows replay absorption contracts, not allow_unsafe.
func RequiresDeterministicPlugins(spec *Spec) bool {
	if spec == nil {
		return false
	}
	if spec.Schedule != nil && spec.Schedule.Type == "dependency" {
		return true
	}
	return SinkRequiresDeterministicPlugins(spec.Sink.Type, spec.Sink.Config)
}

func SinkRequiresDeterministicPlugins(kind string, config map[string]any) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "clickhouse", "doris", "elasticsearch", "es", "redis", "s3":
		return true
	case "mysql", "postgres", "postgresql", "jdbc":
		if metadata, _ := config["pk_columns_from_metadata"].(bool); metadata {
			return true
		}
		switch keys := config["pk_columns"].(type) {
		case []string:
			if len(keys) > 0 {
				return true
			}
		case []any:
			if len(keys) > 0 {
				return true
			}
		case string:
			if strings.TrimSpace(keys) != "" {
				return true
			}
		}
		mode, _ := config["write_mode"].(string)
		batch, _ := config["batch_mode"].(string)
		// CDC Update events select upsert even when batch_mode defaults to insert.
		return mode == "upsert" || mode == "replace" || batch != "increment"
	}
	return false
}

// ValidatePluginAdmission runs before lifecycle/persistence side effects.
func ValidatePluginAdmission(spec *Spec, replay bool) error {
	if spec == nil || (!replay && !RequiresDeterministicPlugins(spec)) {
		return nil
	}
	for _, component := range []struct {
		kind   string
		config map[string]any
		source bool
	}{{spec.Source.Type, spec.Source.Config, true}, {spec.Sink.Type, spec.Sink.Config, false}} {
		if !strings.HasPrefix(component.kind, "plugin_") {
			continue
		}
		if component.source {
			source, err := registry.BuildSource(component.kind, component.config)
			if err != nil {
				return err
			}
			if err := registry.EnforceDeterminism(source, true); err != nil {
				return err
			}
		} else {
			sink, err := registry.BuildSink(component.kind, component.config)
			if err != nil {
				return err
			}
			err = registry.EnforceDeterminism(sink, true)
			_ = sink.Close()
			if err != nil {
				return err
			}
		}
	}
	for _, tc := range spec.Transforms {
		if !strings.HasPrefix(tc.Type, "plugin_") {
			continue
		}
		t, err := registry.BuildTransform(tc.Type, tc.Config)
		if err != nil {
			return err
		}
		err = registry.EnforceDeterminism(t, true)
		core.TransformChain{t}.CloseChain()
		if err != nil {
			return err
		}
	}
	return nil
}
