package pluginsystem

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestManifestDeclarations(t *testing.T) {
	base, _ := MarshalManifestJSON(DefaultManifest("fixture", KindTransform, "1"))
	for _, tc := range []struct {
		extra string
		valid bool
	}{
		{`"deterministic":true,"functions":[{"name":"transform","deterministic":true}],"limits":{"timeout_ms":10,"memory_pages":32,"output_records":2}`, true},
		{`"deterministic":false`, true},
		{`"Deterministic":true`, false},
		{`"limits":{"Timeout_MS":1}`, false},
		{`"config":[{"name":"options","type":"map","default":{"limits":null,"Deterministic":true}}]`, true},
		{`"deterministic":"true"`, false}, {`"deterministic":null`, false},
		{`"deterministic":true,"deterministic":false`, false},
		{`"limits":{"timeout_ms":0}`, false}, {`"limits":{"memory_pages":65537}`, false},
		{`"limits":{"output_records":-1}`, false}, {`"limits":{"timeout_ms":1.5}`, false},
		{`"limits":{"unknown":1}`, false}, {`"limits":{"timeout_ms":1,"timeout_ms":2}`, false},
		{`"functions":[{"name":"missing"}]`, false},
		{`"functions":[{"name":"transform"},{"name":"transform"}]`, false},
		{`"deterministic":true,"functions":[{"name":"transform","deterministic":false}]`, false},
		{`"functions":[{"name":"transform","unknown":true}]`, false},
		{`"unknown":true`, false},
	} {
		t.Run(tc.extra, func(t *testing.T) {
			raw := strings.TrimSuffix(base, "}") + "," + tc.extra + "}"
			installed, validated, err := NormalizeInstallManifest("fixture", KindTransform, "1", []byte(raw))
			stored, storedErr := ParseManifestJSON(raw)
			if (err == nil) != tc.valid || (storedErr == nil) != tc.valid {
				t.Fatalf("install=%v stored=%v", err, storedErr)
			}
			if tc.valid {
				a, _ := json.Marshal(installed)
				b, _ := json.Marshal(stored)
				if !validated || string(a) != string(b) {
					t.Fatal("install/storage mismatch")
				}
			}
		})
	}
	legacy, validated, err := NormalizeInstallManifest("fixture", KindTransform, "1", nil)
	if err != nil || validated || legacy.DeterministicFor("transform") {
		t.Fatal("legacy must not promise determinism")
	}
}
