//go:build extism

package pluginsystem

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
	"github.com/a8851625/openetl-go/internal/etl/storage/sqlite"
)

// Build a real, dependency-free WASM fixture. Imports use the Extism ABI.
// Input lengths select infinite execution or guest memory.grow failure;
// other inputs emit a deterministic two-record array through output_set.
func limitsWASM(timeoutLength, memoryLength, singleLength, dropLength int) []byte {
	return limitsWASMEntrypoint("transform", timeoutLength, memoryLength, singleLength, dropLength)
}

func limitsWASMEntrypoint(entry string, timeoutLength, memoryLength, singleLength, dropLength int) []byte {
	u := func(n int) []byte {
		var b []byte
		for {
			v := byte(n & 127)
			n >>= 7
			if n != 0 {
				v |= 128
			}
			b = append(b, v)
			if n == 0 {
				return b
			}
		}
	}
	str := func(s string) []byte { return append(u(len(s)), []byte(s)...) }
	section := func(id byte, b []byte) []byte { return append(append([]byte{id}, u(len(b))...), b...) }
	wasm := []byte{0, 97, 115, 109, 1, 0, 0, 0}
	types := []byte{5, 0x60, 0, 1, 0x7e, 0x60, 1, 0x7e, 1, 0x7e, 0x60, 2, 0x7e, 0x7f, 0, 0x60, 2, 0x7e, 0x7e, 0, 0x60, 0, 1, 0x7f}
	imports := []byte{5}
	for i, n := range []string{"input_length", "alloc", "store_u8", "output_set", "error_set"} {
		imports = append(imports, str("extism:host/env")...)
		imports = append(imports, str(n)...)
		imports = append(imports, 0)
		typeID := i
		if i == 4 {
			typeID = 5
		}
		imports = append(imports, byte(typeID))
	}
	// Replace error_set's type with a sixth function type (i64 -> void).
	types[0] = 6
	types = append(types, 0x60, 1, 0x7e, 0)
	wasm = append(wasm, section(1, types)...)
	wasm = append(wasm, section(2, imports)...)
	wasm = append(wasm, section(3, []byte{1, 4})...)
	wasm = append(wasm, section(5, []byte{1, 0, 1})...)
	exports := []byte{1}
	exports = append(exports, str(entry)...)
	exports = append(exports, 0, 5)
	wasm = append(wasm, section(7, exports)...)
	// Positive signed LEB128 constants require an extra zero when bit 6 is set.
	signed := func(n int) []byte {
		if n == -1 {
			return []byte{0x7f}
		}
		b := u(n)
		if b[len(b)-1]&64 != 0 {
			b[len(b)-1] |= 128
			b = append(b, 0)
		}
		return b
	}
	body := []byte{1, 1, 0x7e} // one i64 local: output allocation
	emitConst := func(op byte, n int) { body = append(body, op); body = append(body, signed(n)...) }
	emitText := func(s string) {
		emitConst(0x42, len(s))
		body = append(body, 0x10, 1, 0x21, 0)
		for i, c := range []byte(s) {
			body = append(body, 0x20, 0)
			emitConst(0x42, i)
			body = append(body, 0x7c)
			emitConst(0x41, int(c))
			body = append(body, 0x10, 2)
		}
	}
	body = append(body, 0x10, 0)
	emitConst(0x42, timeoutLength)
	body = append(body, 0x51, 0x04, 0x40, 0x03, 0x40, 0x0c, 0, 0x0b, 0x0b)
	body = append(body, 0x10, 0)
	emitConst(0x42, memoryLength)
	body = append(body, 0x51, 0x04, 0x40)
	emitConst(0x41, 32)
	body = append(body, 0x40, 0)
	emitConst(0x41, -1)
	body = append(body, 0x46, 0x04, 0x40)
	emitText("memory_pages limit exceeded")
	body = append(body, 0x20, 0, 0x10, 4)
	emitConst(0x41, 1)
	body = append(body, 0x0f, 0x0b, 0x0b)
	for _, tc := range []struct {
		length int
		output string
	}{{singleLength, `{"x":1}`}, {dropLength, `[]`}} {
		body = append(body, 0x10, 0)
		emitConst(0x42, tc.length)
		body = append(body, 0x51, 0x04, 0x40)
		emitText(tc.output)
		body = append(body, 0x20, 0)
		emitConst(0x42, len(tc.output))
		body = append(body, 0x10, 3)
		emitConst(0x41, 0)
		body = append(body, 0x0f, 0x0b)
	}
	output := `[{"x":1},{"x":2}]`
	emitText(output)
	body = append(body, 0x20, 0)
	emitConst(0x42, len(output))
	body = append(body, 0x10, 3)
	emitConst(0x41, 0)
	body = append(body, 0x0b)
	code := append([]byte{1}, u(len(body))...)
	code = append(code, body...)
	return append(wasm, section(10, code)...)
}

func TestRealWASMLimitsAndReload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := sqlite.New(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m, err := NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { m.Close(ctx) }()
	normal := core.Record{Data: map[string]any{"mode": "ok"}}
	timed := core.Record{Data: map[string]any{"mode": "infinite"}}
	memory := core.Record{Data: map[string]any{"mode": "grow"}}
	a, _ := json.Marshal(timed)
	b, _ := json.Marshal(memory)
	single := core.Record{Data: map[string]any{"mode": "one"}}
	drop := core.Record{Data: map[string]any{"mode": "zero-output"}}
	c, _ := json.Marshal(single)
	d, _ := json.Marshal(drop)
	wasm := limitsWASM(len(a), len(b), len(c), len(d))
	yes := true
	timeout, pages, count := uint32(100), uint32(32), uint32(2)
	manifest := DefaultManifest("fixture", KindTransform, "1")
	manifest.Deterministic = &yes
	manifest.Functions = []FunctionMetadata{{Name: "transform", Deterministic: &yes}}
	manifest.Limits = &ResourceLimits{TimeoutMS: &timeout, MemoryPages: &pages, OutputRecords: &count}
	install := func() {
		t.Helper()
		if err := m.InstallWithManifest(ctx, manifest, true, wasm); err != nil {
			t.Fatal(err)
		}
	}
	install()
	invalid := manifest
	invalid.Entrypoints = []string{"transform", "missing"}
	if err := m.InstallWithManifest(ctx, invalid, true, wasm); err == nil {
		t.Fatal("missing declared export accepted")
	}
	if err := m.InstallWithManifest(ctx, manifest, true, []byte("not wasm")); err == nil {
		t.Fatal("invalid WASM accepted")
	}
	call := func(rec core.Record) ([]core.Record, error) {
		return m.ExecTransformRecordsWithConfig(ctx, "fixture", rec, map[string]any{"require_deterministic": true})
	}
	for _, tc := range []struct {
		input core.Record
		count int
	}{{single, 1}, {drop, 0}} {
		got, err := call(tc.input)
		if err != nil || len(got) != tc.count {
			t.Fatalf("0/1 output: %v %v", got, err)
		}
	}
	expected, err := call(normal)
	if err != nil || len(expected) != 2 {
		t.Fatalf("normal=%v %v", expected, err)
	}
	for i := 0; i < 3; i++ {
		got, err := call(normal)
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("repeat %v %v", got, err)
		}
	}
	for _, cfg := range []map[string]any{{"marker": "first", "private": "value"}, {"marker": "second"}, nil} {
		if _, err := m.ExecTransformRecordsWithConfig(ctx, "fixture", normal, cfg); err != nil {
			t.Fatal(err)
		}
		lp := m.plugins["fixture"]
		lp.callMu.Lock()
		if len(lp.extism.Config) != len(cfg) || !reflect.DeepEqual(lp.hctx.Config, cfg) && !(len(lp.hctx.Config) == 0 && len(cfg) == 0) {
			lp.callMu.Unlock()
			t.Fatal("call config was not replaced in both bridges")
		}
		lp.callMu.Unlock()
	}
	meta, _ := m.Get("fixture")
	*meta.Manifest.Deterministic = false
	if _, err := call(normal); err != nil {
		t.Fatalf("query mutated runtime: %v", err)
	}
	start := time.Now()
	out, err := call(timed)
	if err == nil || !strings.Contains(err.Error(), "timeout") || out != nil || time.Since(start) > time.Second*2 {
		t.Fatalf("timeout %v %v", out, err)
	}
	if _, err := call(normal); err != nil {
		t.Fatalf("timeout recovery: %v", err)
	}
	out, err = call(memory)
	if err == nil || !strings.Contains(err.Error(), "memory_pages") || out != nil {
		t.Fatalf("memory %v %v", out, err)
	}
	if _, err := call(normal); err != nil {
		t.Fatalf("memory recovery: %v", err)
	}
	count = 1
	install()
	out, err = call(normal)
	if err == nil || !strings.Contains(err.Error(), "output_records") || out != nil {
		t.Fatalf("output %v %v", out, err)
	}
	adapter := &pluginTransform{name: "fixture", manager: m}
	out, err = adapter.ApplyBatch(ctx, []core.Record{normal})
	partial, ok := err.(core.PartialTransformError)
	if !ok || len(partial.FailedRecords()) != 1 || len(out) != 0 {
		t.Fatalf("limit failure not retained for DLQ: %v %v", out, err)
	}
	count = 2
	install()
	m.Close(ctx)
	m, err = NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := call(normal)
	if err != nil || !reflect.DeepEqual(got, expected) {
		t.Fatalf("reload %v %v", got, err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if _, err := call(normal); err != nil && !strings.Contains(err.Error(), "unloaded") {
					t.Errorf("concurrent invocation: %v", err)
				}
			}
		}()
	}
	install()
	wg.Wait()
	// Close races with calls without accessing a closed instance unsafely.
	wg.Add(1)
	go func() { defer wg.Done(); _, _ = call(normal) }()
	m.Close(ctx)
	wg.Wait()
	m, err = NewManager(store, filepath.Join(dir, "plugins"))
	if err != nil {
		t.Fatal(err)
	}
	yes = false
	install()
	if _, err := call(normal); err == nil {
		t.Fatal("upgraded nondeterministic plugin accepted")
	}
	manifest.Deterministic = nil
	manifest.Functions = nil
	install()
	if _, err := call(normal); err == nil {
		t.Fatal("undeclared determinism accepted")
	}
	if _, err := m.ExecTransformRecords(ctx, "fixture", normal); err != nil {
		t.Fatalf("ordinary compatibility: %v", err)
	}
	if err := m.Install(ctx, "fixture", KindTransform, "1", wasm); err != nil {
		t.Fatal(err)
	}
	if _, err := call(normal); err == nil {
		t.Fatal("legacy accepted in deterministic path")
	}
	// Invalid persisted declarations must never silently become a legacy manifest.
	path := filepath.Join(dir, "bad.wasm")
	if err := os.WriteFile(path, wasm, 0600); err != nil {
		t.Fatal(err)
	}
	entry := &storage.PluginEntry{Name: "bad", Kind: "transform", Version: "1", WASMPath: path, ManifestJSON: `{"limits":{"unknown":1}}`}
	if err := m.loadPlugin(ctx, entry); err == nil {
		t.Fatal("invalid stored manifest loaded")
	}
}

func TestBoundedOutputParsing(t *testing.T) {
	for _, raw := range []string{`[{"x":1},{"x":2}]`, `[{"x":1},this is deliberately not decoded]`} {
		out, err := pluginTransformOutputToRecordsLimited([]byte(raw), core.Record{}, 1)
		if err == nil || !strings.Contains(err.Error(), "output_records") || out != nil {
			t.Fatalf("%s: %v %v", raw, out, err)
		}
	}
	if _, err := pluginTransformOutputToRecordsLimited([]byte(`[] garbage`), core.Record{}, 1); err == nil {
		t.Fatal("trailing JSON accepted")
	}
}
