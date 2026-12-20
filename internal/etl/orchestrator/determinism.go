package orchestrator

import (
	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/pipeline"
	"github.com/a8851625/openetl-go/internal/etl/registry"
	"strings"
)

// A graph with replay absorption protects every plugin on the graph, including
// shared branches. Ordinary configuration cannot turn this policy off.
func requiresDeterministicPlugins(spec *PipelineSpec) bool {
	if spec.Schedule != nil && spec.Schedule.Type == "dependency" {
		return true
	}
	for _, node := range spec.DAG.Nodes {
		if node.Kind == KindSink && pipeline.SinkRequiresDeterministicPlugins(node.Plugin, node.Config) {
			return true
		}
	}
	return false
}

func ValidatePluginAdmission(spec *PipelineSpec, replay bool) error {
	if spec == nil || (!replay && !requiresDeterministicPlugins(spec)) {
		return nil
	}
	for _, node := range spec.DAG.Nodes {
		if !strings.HasPrefix(node.Plugin, "plugin_") {
			continue
		}
		var component any
		var err error
		switch node.Kind {
		case KindSource:
			component, err = registry.BuildSource(node.Plugin, node.Config)
		case KindTransform:
			component, err = registry.BuildTransform(node.Plugin, pipeline.InjectStateDefaults(spec.Name, node.ID, node.Config))
		case KindSink:
			component, err = registry.BuildSink(node.Plugin, node.Config)
		}
		if err != nil {
			return err
		}
		err = registry.EnforceDeterminism(component, true)
		if t, ok := component.(core.Transform); ok {
			core.TransformChain{t}.CloseChain()
		}
		if sink, ok := component.(core.Sink); ok {
			_ = sink.Close()
		}
		if err != nil {
			return err
		}
	}
	return nil
}
