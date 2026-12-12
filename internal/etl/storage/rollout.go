package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

const MaxCutoverCheckpointBytes = 4 << 20

var ErrCutoverCheckpointUnavailable = errors.New("cutover checkpoint proof unavailable")

// PipelineCutover is private recovery material. Only metadata backups carry it;
// public spec/version/diff/export endpoints must never expose it.
type PipelineCutover struct {
	Format      int                 `json:"format"`
	PipelineID  string              `json:"pipeline_id"`
	Version     int                 `json:"version"`
	SpecSHA256  string              `json:"spec_sha256"`
	Keys        []string            `json:"keys"`
	Checkpoints []*CheckpointRecord `json:"checkpoints"`
}

// PipelineRollout describes a prepared, drained control-plane cutover. The SQL
// capability checks both generation and version before changing any rows.
type PipelineRollout struct {
	ExpectedGeneration int64
	ExpectedVersion    int
	CutoverCheckpoint  string
	ResetCheckpoint    bool
	RestoreCheckpoint  bool
	CheckpointKeys     []string
	Checkpoints        []*CheckpointRecord
}

type RolloutStore interface {
	SavePipelineRollout(context.Context, *PipelineRow, string, PipelineRollout) error
}

type RolloutExpectation struct {
	Generation int64
	Version    int
}

func cutoverSpecHash(spec string) string {
	h := sha256.Sum256([]byte(spec))
	return hex.EncodeToString(h[:])
}

// SaveRollout must be called only after runtime drain and history settlement.
// keys is the explicit union of the old/new source and shard namespaces; no
// prefix query can accidentally capture another pipeline's checkpoint.
func (p *PipelineSpecStore) SaveRollout(ctx context.Context, id, name, spec, status string, keys []string, reset bool, rollbackVersion int, expected RolloutExpectation) error {
	store, ok := UnwrapStorage(p.store).(RolloutStore)
	if !ok {
		return fmt.Errorf("atomic pipeline rollout is unsupported by this metadata backend")
	}
	current, err := p.store.GetPipeline(ctx, id)
	if err != nil {
		return err
	}
	if current == nil {
		return p.SaveWithIDAndCheckpointReset(ctx, id, name, spec, status, reset)
	}
	versions, err := p.Versions(ctx, id)
	if err != nil {
		return err
	}
	if len(versions) == 0 {
		return fmt.Errorf("%w: current pipeline has no version", ErrCutoverCheckpointUnavailable)
	}
	latest := versions[0]
	if current.Generation != expected.Generation || latest.Version != expected.Version {
		return storageRolloutConflict()
	}
	keys = uniqueCheckpointKeys(keys)
	if err := p.validateCutoverKeys(ctx, id, keys); err != nil {
		return err
	}
	cutover := &PipelineCutover{Format: 1, PipelineID: id, Version: latest.Version, SpecSHA256: cutoverSpecHash(latest.SpecYAML), Keys: keys}
	for _, key := range keys {
		cp, err := p.store.LoadCheckpoint(ctx, key)
		if err != nil {
			return fmt.Errorf("load cutover checkpoint: %w", err)
		}
		if cp != nil {
			cutover.Checkpoints = append(cutover.Checkpoints, cp)
		}
	}
	raw, err := json.Marshal(cutover)
	if err != nil {
		return fmt.Errorf("encode cutover checkpoint")
	}
	if len(raw) > MaxCutoverCheckpointBytes {
		return fmt.Errorf("cutover checkpoint exceeds %d bytes; retain metadata and reduce the scoped checkpoint size", MaxCutoverCheckpointBytes)
	}
	storedCutover, err := p.encrypt(string(raw))
	if err != nil {
		return err
	}
	rollout := PipelineRollout{ExpectedGeneration: current.Generation, ExpectedVersion: latest.Version,
		CutoverCheckpoint: storedCutover, ResetCheckpoint: reset, CheckpointKeys: keys}
	if rollbackVersion > 0 {
		target, err := p.GetVersion(ctx, id, rollbackVersion)
		if err != nil {
			return err
		}
		if target == nil {
			return fmt.Errorf("%w: version does not exist", ErrCutoverCheckpointUnavailable)
		}
		if target.Version != latest.Version {
			proof, err := p.ReadCutover(target, id)
			if err != nil {
				return err
			}
			if err := p.validateCutoverKeys(ctx, id, proof.Keys); err != nil {
				return err
			}
			rollout.RestoreCheckpoint, rollout.ResetCheckpoint = true, false
			rollout.CheckpointKeys = uniqueCheckpointKeys(append(keys, proof.Keys...))
			rollout.Checkpoints = proof.Checkpoints
		}
	}
	storedSpec, err := p.encrypt(spec)
	if err != nil {
		return err
	}
	return store.SavePipelineRollout(ctx, &PipelineRow{ID: id, Name: name, SpecYAML: storedSpec, Status: status}, storedSpec, rollout)
}

func storageRolloutConflict() error {
	return fmt.Errorf("%w: pipeline changed while draining", ErrPipelineGenerationFenced)
}

func uniqueCheckpointKeys(keys []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, key := range keys {
		if key != "" && !seen[key] {
			seen[key] = true
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out
}

func (p *PipelineSpecStore) ReadCutover(v *PipelineVersion, id string) (*PipelineCutover, error) {
	if v == nil || v.CutoverCheckpoint == "" {
		return nil, fmt.Errorf("%w: this historical version predates cutover proof; retain targets and use a reviewed source replay", ErrCutoverCheckpointUnavailable)
	}
	if len(v.CutoverCheckpoint) > 2*MaxCutoverCheckpointBytes {
		return nil, fmt.Errorf("%w: oversized proof", ErrCutoverCheckpointUnavailable)
	}
	raw, err := p.decrypt(v.CutoverCheckpoint)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxCutoverCheckpointBytes {
		return nil, fmt.Errorf("%w: oversized proof", ErrCutoverCheckpointUnavailable)
	}
	var proof PipelineCutover
	if err := json.Unmarshal([]byte(raw), &proof); err != nil {
		return nil, fmt.Errorf("%w: malformed proof", ErrCutoverCheckpointUnavailable)
	}
	if proof.Format != 1 || proof.PipelineID != id || proof.Version != v.Version || proof.SpecSHA256 != cutoverSpecHash(v.SpecYAML) {
		return nil, fmt.Errorf("%w: proof does not match pipeline/version/spec", ErrCutoverCheckpointUnavailable)
	}
	allowed := map[string]bool{}
	for _, key := range proof.Keys {
		if !validCutoverKey(id, key) {
			return nil, fmt.Errorf("%w: checkpoint belongs to another namespace", ErrCutoverCheckpointUnavailable)
		}
		allowed[key] = true
	}
	seen := map[string]bool{}
	for _, cp := range proof.Checkpoints {
		if cp == nil || !allowed[cp.JobName] || seen[cp.JobName] || !json.Valid(cp.Position) {
			return nil, fmt.Errorf("%w: invalid checkpoint scope/payload", ErrCutoverCheckpointUnavailable)
		}
		seen[cp.JobName] = true
	}
	return &proof, nil
}

func validCutoverKey(id, key string) bool {
	if key == id {
		return true
	}
	if suffix, ok := strings.CutPrefix(key, id+".shard-"); ok {
		n, err := strconv.Atoi(suffix)
		return err == nil && n >= 0 && strconv.Itoa(n) == suffix
	}
	return strings.HasPrefix(key, id+"-") && len(key) > len(id)+1
}

func (p *PipelineSpecStore) validateCutoverKeys(ctx context.Context, id string, keys []string) error {
	for _, key := range keys {
		if !validCutoverKey(id, key) {
			return fmt.Errorf("%w: invalid checkpoint namespace", ErrCutoverCheckpointUnavailable)
		}
		if key == id {
			continue
		}
		owner, err := p.store.GetPipeline(ctx, key)
		if err != nil {
			return err
		}
		if owner != nil && owner.ID != id {
			return fmt.Errorf("%w: checkpoint namespace overlaps another pipeline", ErrCutoverCheckpointUnavailable)
		}
	}
	return nil
}
