//go:build extism

package pluginsystem

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	extism "github.com/extism/go-sdk"
	"github.com/gogf/gf/v2/frame/g"

	"github.com/a8851625/openetl-go/internal/etl/core"
	"github.com/a8851625/openetl-go/internal/etl/storage"
)

// Manager manages the lifecycle of extism WASM plugins.
type Manager struct {
	store      storage.Storage
	pluginsDir string
	installMu  sync.Mutex
	mu         sync.RWMutex
	plugins    map[string]*loadedPlugin
	protected  map[string]string
}

type loadedPlugin struct {
	meta     *PluginMeta
	extism   *extism.Plugin
	hctx     *HostFunctionContext
	callMu   sync.Mutex
	recreate func(context.Context) (*extism.Plugin, error)
	closed   bool
}

// NewManager creates a new plugin manager.
func NewManager(store storage.Storage, pluginsDir string) (*Manager, error) {
	if err := os.MkdirAll(pluginsDir, 0755); err != nil {
		return nil, fmt.Errorf("create plugins dir: %w", err)
	}
	m := &Manager{
		store:      store,
		pluginsDir: pluginsDir,
		plugins:    map[string]*loadedPlugin{},
		protected:  map[string]string{},
	}
	m.loadFromStorage(context.Background())
	return m, nil
}

// Install installs a WASM plugin from bytes.
func (m *Manager) Install(ctx context.Context, name string, kind PluginKind, version string, wasmBytes []byte) error {
	manifest, manifestValidated, err := NormalizeInstallManifest(name, kind, version, nil)
	if err != nil {
		return err
	}
	return m.InstallWithManifest(ctx, manifest, manifestValidated, wasmBytes)
}

// InstallWithManifest installs a WASM plugin with explicit ABI manifest
// metadata. Legacy uploads can pass manifestValidated=false with a default
// manifest, but explicit manifests must have already passed ValidateManifest.
func (m *Manager) InstallWithManifest(ctx context.Context, manifest PluginManifest, manifestValidated bool, wasmBytes []byte) error {
	m.installMu.Lock()
	defer m.installMu.Unlock()
	if err := ValidateManifest(manifest); err != nil {
		return err
	}
	manifestJSON, err := MarshalManifestJSON(manifest)
	if err != nil {
		return err
	}
	// Validate executable and declared exports before touching persistent state.
	probeEntry := &storage.PluginEntry{Name: manifest.Name, Kind: string(manifest.Kind), Version: manifest.Version, ManifestJSON: manifestJSON, ManifestValidated: manifestValidated}
	probe, err := buildLoadedPlugin(ctx, probeEntry, wasmBytes)
	if err != nil {
		return fmt.Errorf("validate WASM: %w", err)
	}
	defer func() {
		if probe != nil {
			probe.extism.Close(context.Background())
		}
	}()
	if entry := m.protected[manifest.Name]; entry != "" {
		if err := ValidateDeterministicAdmission(probe.meta, entry); err != nil {
			return err
		}
	}
	wasmPath := filepath.Join(m.pluginsDir, manifest.Name+".wasm")
	if err := os.WriteFile(wasmPath, wasmBytes, 0644); err != nil {
		return fmt.Errorf("write wasm file: %w", err)
	}

	entry := &storage.PluginEntry{
		Name:              manifest.Name,
		Kind:              string(manifest.Kind),
		WASMPath:          wasmPath,
		Version:           manifest.Version,
		ABI:               manifest.ABI,
		MinRuntimeVersion: manifest.MinRuntimeVersion,
		ManifestJSON:      manifestJSON,
		ManifestValidated: manifestValidated,
		Enabled:           true,
	}
	if err := m.store.SavePlugin(ctx, entry); err != nil {
		return fmt.Errorf("save plugin to storage: %w", err)
	}

	// Publish the already validated instance, avoiding a second compilation
	// or a reload failure after storage accepted the install.
	probe.meta.Path = wasmPath
	probe.meta.Enabled = true
	m.publishPlugin(ctx, entry.Name, probe)
	probe = nil

	g.Log().Infof(ctx, "Plugin installed: %s (%s v%s)", manifest.Name, manifest.Kind, manifest.Version)
	return nil
}

// loadPlugin instantiates an extism plugin from a storage entry.
func (m *Manager) loadPlugin(ctx context.Context, entry *storage.PluginEntry) error {
	wasmBytes, err := os.ReadFile(entry.WASMPath)
	if err != nil {
		return fmt.Errorf("read wasm: %w", err)
	}

	lp, err := buildLoadedPlugin(ctx, entry, wasmBytes)
	if err != nil {
		return err
	}

	m.publishPlugin(ctx, entry.Name, lp)
	return nil
}

func (m *Manager) publishPlugin(ctx context.Context, name string, lp *loadedPlugin) {
	m.mu.Lock()
	previous := m.plugins[name]
	m.plugins[name] = lp
	m.mu.Unlock()
	if previous != nil {
		previous.callMu.Lock()
		previous.closed = true
		previous.extism.Close(ctx)
		previous.callMu.Unlock()
	}
}

func pluginMetaFromEntry(entry *storage.PluginEntry) (*PluginMeta, error) {
	kind := PluginKind(entry.Kind)
	if err := ValidateKind(kind); err != nil {
		return nil, err
	}
	version := entry.Version
	if version == "" {
		version = "1.0.0"
	}

	manifest := DefaultManifest(entry.Name, kind, version)
	manifestValidated := entry.ManifestValidated
	if entry.ManifestJSON != "" {
		parsed, err := ParseManifestJSON(entry.ManifestJSON)
		if err != nil {
			return nil, fmt.Errorf("invalid stored plugin manifest for %s: %w", entry.Name, err)
		} else {
			if parsed.Name != entry.Name || parsed.Kind != kind || parsed.Version != version {
				return nil, fmt.Errorf("stored plugin manifest identity mismatch for %s", entry.Name)
			}
			manifest = parsed
		}
	}
	abi := entry.ABI
	if abi == "" {
		abi = manifest.ABI
	}
	minRuntimeVersion := entry.MinRuntimeVersion
	if minRuntimeVersion == "" {
		minRuntimeVersion = manifest.MinRuntimeVersion
	}
	return &PluginMeta{
		Name:              entry.Name,
		Kind:              kind,
		Version:           version,
		ABI:               abi,
		MinRuntimeVersion: minRuntimeVersion,
		ManifestValidated: manifestValidated,
		Manifest:          &manifest,
		Enabled:           entry.Enabled,
		Path:              entry.WASMPath,
	}, nil
}

// loadFromStorage loads all enabled plugins from storage at startup.
func (m *Manager) loadFromStorage(ctx context.Context) {
	entries, err := m.store.ListPlugins(ctx)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.Enabled {
			continue
		}
		if err := m.loadPlugin(ctx, entry); err != nil {
			g.Log().Warningf(ctx, "Failed to load plugin %s: %v", entry.Name, err)
		} else {
			g.Log().Infof(ctx, "Loaded plugin: %s", entry.Name)
		}
	}
}

// Uninstall removes a plugin from storage and memory.
func (m *Manager) Uninstall(ctx context.Context, name string) error {
	m.installMu.Lock()
	defer m.installMu.Unlock()
	m.mu.Lock()
	lp := m.plugins[name]
	delete(m.plugins, name)
	m.mu.Unlock()
	if lp != nil {
		lp.callMu.Lock()
		lp.closed = true
		lp.extism.Close(ctx)
		lp.callMu.Unlock()
	}

	if err := m.store.DeletePlugin(ctx, name); err != nil {
		return fmt.Errorf("delete plugin from storage: %w", err)
	}

	wasmPath := filepath.Join(m.pluginsDir, name+".wasm")
	os.Remove(wasmPath)

	g.Log().Infof(ctx, "Plugin uninstalled: %s", name)
	return nil
}

// List returns metadata for all installed plugins.
func (m *Manager) List() []*PluginMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]*PluginMeta, 0, len(m.plugins))
	for _, lp := range m.plugins {
		result = append(result, clonePluginMeta(lp.meta))
	}
	return result
}

// Get returns metadata for a specific plugin.
func (m *Manager) Get(name string) (*PluginMeta, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	lp, ok := m.plugins[name]
	if !ok {
		return nil, fmt.Errorf("plugin %s not found", name)
	}
	return clonePluginMeta(lp.meta), nil
}

// ExecTransform runs a transform plugin on a single record.
// The WASM plugin must export a function named "transform" that accepts
// a JSON-encoded Record and returns either an empty output, one JSON-encoded
// Record/data object, or an array of Record/data objects.
func (m *Manager) ExecTransform(ctx context.Context, pluginName string, rec core.Record) (core.Record, error) {
	records, err := m.ExecTransformRecords(ctx, pluginName, rec)
	if err != nil {
		return rec, err
	}
	switch len(records) {
	case 0:
		return rec, core.ErrRecordFiltered
	case 1:
		return records[0], nil
	default:
		return rec, fmt.Errorf("plugin %s produced %d records; use batch execution for multi-output transform results", pluginName, len(records))
	}
}

// ExecTransformRecords runs a transform plugin on a single record and returns
// zero, one, or many output records according to Plugin ABI v1.
func (m *Manager) ExecTransformRecords(ctx context.Context, pluginName string, rec core.Record) ([]core.Record, error) {
	m.mu.RLock()
	lp, ok := m.plugins[pluginName]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("plugin %s not found", pluginName)
	}
	lp.callMu.Lock()
	defer lp.callMu.Unlock()
	setPluginConfigLocked(lp, nil)
	return execTransformRecordsLocked(ctx, pluginName, lp, rec)
}

func execTransformRecordsLocked(ctx context.Context, pluginName string, lp *loadedPlugin, rec core.Record) ([]core.Record, error) {

	if lp.closed {
		return nil, fmt.Errorf("plugin %s was unloaded; retry with current instance", pluginName)
	}
	input, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("marshal record: %w", err)
	}

	callCtx, cancel := context.WithTimeout(ctx, lp.extism.Timeout)
	defer cancel()
	status, output, err := lp.extism.CallWithContext(callCtx, "transform", input)
	if err == nil && status != 0 {
		err = fmt.Errorf("guest returned status %d", status)
	}
	if err != nil {
		reason := "call_failed"
		if callCtx.Err() != nil {
			reason = "timeout_or_cancelled"
		}
		// Cancellation closes a wazero module. Replace the instance so the next
		// input can run, preserving the limits and isolating guest state.
		if lp.recreate != nil {
			lp.extism.Close(context.Background())
			next, resetErr := lp.recreate(context.Background())
			if resetErr == nil {
				lp.extism = next
			} else {
				return nil, fmt.Errorf("plugin %s call failed: %w; recreate failed: %v", pluginName, err, resetErr)
			}
		}
		return nil, fmt.Errorf("plugin %s %s: %w", pluginName, reason, err)
	}

	var max uint32
	if lp.meta.Manifest != nil && lp.meta.Manifest.Limits != nil && lp.meta.Manifest.Limits.OutputRecords != nil {
		max = *lp.meta.Manifest.Limits.OutputRecords
	}
	records, err := pluginTransformOutputToRecordsLimited(output, rec, max)
	if err != nil {
		return nil, fmt.Errorf("parse plugin %s transform output: %w", pluginName, err)
	}
	return records, nil
}

// ExecTransformWithConfig runs a transform plugin with an updated config context.
// The config map is merged into the plugin's HostFunctionContext so that
// host_config_get() calls inside the WASM plugin can read the values.
func (m *Manager) ExecTransformWithConfig(ctx context.Context, pluginName string, rec core.Record, config map[string]any) (core.Record, error) {
	records, err := m.ExecTransformRecordsWithConfig(ctx, pluginName, rec, config)
	if err != nil {
		return rec, err
	}
	switch len(records) {
	case 0:
		return rec, core.ErrRecordFiltered
	case 1:
		return records[0], nil
	default:
		return rec, fmt.Errorf("plugin %s produced %d records; use batch execution for multi-output transform results", pluginName, len(records))
	}
}

// ExecTransformRecordsWithConfig runs a transform plugin with an updated config
// context and returns all output records.
func (m *Manager) ExecTransformRecordsWithConfig(ctx context.Context, pluginName string, rec core.Record, config map[string]any) ([]core.Record, error) {
	m.mu.RLock()
	lp, ok := m.plugins[pluginName]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("plugin %s not found", pluginName)
	}
	lp.callMu.Lock()
	defer lp.callMu.Unlock()
	if raw, exists := config["require_deterministic"]; exists {
		required, ok := raw.(bool)
		if !ok {
			return nil, fmt.Errorf("require_deterministic must be boolean")
		}
		if required && (!lp.meta.ManifestValidated || lp.meta.Manifest == nil || !lp.meta.Manifest.DeterministicFor("transform")) {
			return nil, fmt.Errorf("plugin %s requires an explicit validated deterministic transform declaration", pluginName)
		}
	}
	if deterministicRequired(ctx) {
		if err := ValidateDeterministicAdmission(lp.meta, "transform"); err != nil {
			return nil, err
		}
	}
	setPluginConfigLocked(lp, config)
	return execTransformRecordsLocked(ctx, pluginName, lp, rec)
}

func setPluginConfigLocked(lp *loadedPlugin, config map[string]any) {
	if lp.extism.Config == nil {
		lp.extism.Config = map[string]string{}
	}
	for key := range lp.extism.Config {
		delete(lp.extism.Config, key)
	}
	if lp.hctx != nil {
		lp.hctx.mu.Lock()
		lp.hctx.Config = make(map[string]any, len(config))
		lp.hctx.mu.Unlock()
	}
	for key, value := range config {
		raw, err := json.Marshal(value)
		if err != nil {
			raw = []byte(fmt.Sprintf("%v", value))
		}
		lp.extism.Config[key] = string(raw)
		if lp.hctx != nil {
			lp.hctx.mu.Lock()
			lp.hctx.Config[key] = value
			lp.hctx.mu.Unlock()
		}
	}
}

func pluginTransformOutputToRecords(output []byte, base core.Record) ([]core.Record, error) {
	return pluginTransformOutputToRecordsLimited(output, base, 0)
}

func pluginTransformOutputToRecordsLimited(output []byte, base core.Record, max uint32) ([]core.Record, error) {
	trimmed := string(bytesTrimSpace(output))
	switch {
	case trimmed == "", trimmed == "null", trimmed == "undefined", trimmed == "false":
		return nil, nil
	case len(trimmed) > 0 && trimmed[0] == '[':
		d := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
		if _, err := d.Token(); err != nil {
			return nil, err
		}
		var records []core.Record
		for d.More() {
			if max > 0 && uint32(len(records)) >= max {
				return nil, fmt.Errorf("output_records limit exceeded (%d)", max)
			}
			var item json.RawMessage
			if err := d.Decode(&item); err != nil {
				return nil, fmt.Errorf("array unmarshal: %w", err)
			}
			rec, err := pluginTransformRecordFromJSON(item, base)
			if err != nil {
				return nil, fmt.Errorf("result[%d]: %w", len(records), err)
			}
			records = append(records, rec)
		}
		if _, err := d.Token(); err != nil {
			return nil, err
		}
		if _, err := d.Token(); err != io.EOF {
			return nil, fmt.Errorf("trailing transform output")
		}
		return records, nil
	case len(trimmed) > 0 && trimmed[0] == '{':
		rec, err := pluginTransformRecordFromJSON(json.RawMessage(trimmed), base)
		if err != nil {
			return nil, err
		}
		return []core.Record{rec}, nil
	default:
		return nil, fmt.Errorf("result must be empty/null/false, a record or data object, or an array of records/data objects")
	}
}

func pluginTransformRecordFromJSON(raw json.RawMessage, base core.Record) (core.Record, error) {
	trimmed := string(bytesTrimSpace(raw))
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return base, fmt.Errorf("record output must be an object")
	}

	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return base, fmt.Errorf("record output unmarshal: %w", err)
	}

	if _, ok := probe["data"]; ok || pluginJSONHasAnyKey(probe, "before", "metadata", "operation") {
		out := base
		out.Data = clonePluginDataMap(base.Data)
		out.Before = clonePluginDataMap(base.Before)
		if _, hasData := probe["data"]; hasData {
			out.Data = nil
		}
		if _, hasBefore := probe["before"]; hasBefore {
			out.Before = nil
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return base, fmt.Errorf("record output unmarshal: %w", err)
		}
		return out, nil
	}

	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return base, fmt.Errorf("data output unmarshal: %w", err)
	}
	out := base
	out.Data = data
	return out, nil
}

func pluginJSONHasAnyKey(m map[string]json.RawMessage, keys ...string) bool {
	for _, key := range keys {
		if _, ok := m[key]; ok {
			return true
		}
	}
	return false
}

func clonePluginDataMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func bytesTrimSpace(in []byte) []byte {
	start := 0
	for start < len(in) {
		switch in[start] {
		case ' ', '\n', '\r', '\t':
			start++
		default:
			goto foundStart
		}
	}
	return nil
foundStart:
	end := len(in)
	for end > start {
		switch in[end-1] {
		case ' ', '\n', '\r', '\t':
			end--
		default:
			return in[start:end]
		}
	}
	return in[start:end]
}

// Close unloads all plugins.
func (m *Manager) Close(ctx context.Context) {
	m.installMu.Lock()
	defer m.installMu.Unlock()
	m.mu.Lock()
	plugins := make([]*loadedPlugin, 0, len(m.plugins))
	for _, lp := range m.plugins {
		plugins = append(plugins, lp)
	}
	m.plugins = map[string]*loadedPlugin{}
	m.mu.Unlock()
	for _, lp := range plugins {
		lp.callMu.Lock()
		lp.closed = true
		lp.extism.Close(ctx)
		lp.callMu.Unlock()
	}
}

func clonePluginMeta(meta *PluginMeta) *PluginMeta {
	raw, _ := json.Marshal(meta)
	var result PluginMeta
	_ = json.Unmarshal(raw, &result)
	return &result
}

func buildLoadedPlugin(ctx context.Context, entry *storage.PluginEntry, wasmBytes []byte) (*loadedPlugin, error) {
	meta, err := pluginMetaFromEntry(entry)
	if err != nil {
		return nil, err
	}
	manifest := extism.Manifest{
		Wasm: []extism.Wasm{
			extism.WasmData{Data: wasmBytes, Name: entry.Name},
		},
		Timeout:      30000,
		AllowedHosts: []string{},
	}

	if meta.Manifest.Limits != nil {
		limits := meta.Manifest.Limits
		if limits.TimeoutMS != nil {
			manifest.Timeout = uint64(*limits.TimeoutMS)
		}
		if limits.MemoryPages != nil {
			manifest.Memory = &extism.ManifestMemory{MaxPages: *limits.MemoryPages}
		}
	}
	config := extism.PluginConfig{
		// extism-js embeds a QuickJS runtime that requires WASI. No filesystem
		// preopens or allowed network hosts are granted by this manifest.
		EnableWasi: true,
	}

	// Build host functions for this plugin.
	hctx := NewHostFunctionContext("", entry.Name, nil)
	hostFuncs := buildHostFunctions(hctx)

	extismPlugin, err := extism.NewPlugin(ctx, manifest, config, hostFuncs)
	if err != nil {
		return nil, fmt.Errorf("create extism plugin: %w", err)
	}

	for _, name := range meta.Manifest.Entrypoints {
		if !extismPlugin.FunctionExists(name) {
			extismPlugin.Close(ctx)
			return nil, fmt.Errorf("plugin %s does not export declared entrypoint %q", entry.Name, name)
		}
	}
	return &loadedPlugin{
		meta:   meta,
		extism: extismPlugin,
		hctx:   hctx,
		recreate: func(ctx context.Context) (*extism.Plugin, error) {
			return extism.NewPlugin(ctx, manifest, config, hostFuncs)
		},
	}, nil
}

func (m *Manager) requireDeterministic(name, entry string) error {
	m.installMu.Lock()
	defer m.installMu.Unlock()
	m.mu.RLock()
	lp := m.plugins[name]
	m.mu.RUnlock()
	if lp == nil {
		return fmt.Errorf("plugin %s entrypoint %s not loaded; install and load a validated deterministic plugin", name, entry)
	}
	lp.callMu.Lock()
	defer lp.callMu.Unlock()
	if lp.closed {
		return fmt.Errorf("plugin %s unloaded; retry with current instance", name)
	}
	if err := ValidateDeterministicAdmission(lp.meta, entry); err != nil {
		return err
	}
	if m.protected == nil {
		m.protected = map[string]string{}
	}
	m.protected[name] = entry
	return nil
}
