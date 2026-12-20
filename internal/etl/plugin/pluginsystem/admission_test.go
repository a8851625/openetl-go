package pluginsystem

import (
	"strings"
	"testing"
)

func TestDeterministicAdmission(t *testing.T) {
	yes, no := true, false
	timeout, pages, output := uint32(10), uint32(32), uint32(2)
	for _, kind := range []PluginKind{KindSource, KindTransform, KindSink} {
		entry := requiredEntrypointForKind(kind)
		base := DefaultManifest("admission", kind, "1")
		base.Deterministic = &yes
		base.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages}
		if kind == KindTransform {
			base.Limits.OutputRecords = &output
		}
		for _, tc := range []struct {
			name    string
			mutate  func(*PluginMeta)
			allowed bool
		}{
			{"valid", func(*PluginMeta) {}, true},
			{"legacy", func(m *PluginMeta) { m.ManifestValidated = false }, false},
			{"missing", func(m *PluginMeta) { m.Manifest.Deterministic = nil }, false},
			{"false", func(m *PluginMeta) { m.Manifest.Deterministic = &no }, false},
			{"entry", func(m *PluginMeta) { m.Manifest.Entrypoints = []string{"other"} }, false},
			{"limits", func(m *PluginMeta) { m.Manifest.Limits = nil }, false},
			{"timeout", func(m *PluginMeta) { m.Manifest.Limits.TimeoutMS = nil }, false},
			{"memory", func(m *PluginMeta) { m.Manifest.Limits.MemoryPages = nil }, false},
			{"zero", func(m *PluginMeta) { zero := uint32(0); m.Manifest.Limits.TimeoutMS = &zero }, false},
		} {
			t.Run(string(kind)+"/"+tc.name, func(t *testing.T) {
				manifest := base
				limits := *base.Limits
				manifest.Limits = &limits
				meta := &PluginMeta{Name: "admission", Kind: kind, ManifestValidated: true, Manifest: &manifest}
				tc.mutate(meta)
				err := ValidateDeterministicAdmission(meta, entry)
				if (err == nil) != tc.allowed {
					t.Fatalf("admission: %v", err)
				}
				if err != nil && (!strings.Contains(err.Error(), "admission") || !strings.Contains(err.Error(), "install")) {
					t.Fatal(err)
				}
			})
		}
	}
}
