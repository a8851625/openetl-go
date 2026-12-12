package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SubmissionReceipt contains only control-plane identity, never a spec or credentials.
// Hashes are internal comparison material and must not appear in API responses.
type SubmissionReceipt struct {
	KeyHash    string    `json:"key_hash"`
	SpecHash   string    `json:"spec_hash"`
	PipelineID string    `json:"pipeline_id"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

var ErrSubmissionConflict = errors.New("submission key was already used with a different spec")
var ErrSubmissionExpired = errors.New("submission receipt expired; inspect the original task before a new submission")

type SubmissionStore interface {
	GetSubmission(context.Context, string) (*SubmissionReceipt, error)
	SavePipelineWithSubmission(context.Context, *PipelineRow, string, *SubmissionReceipt) (*SubmissionReceipt, bool, error)
}

func SubmissionHash(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

// DecodeSubmissionDigest is internal comparison only. A configured cipher
// protects inline-credential request digests from offline dictionary comparison
// in metadata/backup; lookup responses never include this material.
func DecodeSubmissionDigest(value string, cipher *SpecCipher) (string, error) {
	if strings.HasPrefix(value, "enc:") {
		if cipher == nil {
			return "", ErrSpecEncryptionKeyUnavailable
		}
		var err error
		value, err = cipher.Decrypt(value)
		if err != nil {
			return "", err
		}
	}
	if len(value) != 64 {
		return "", fmt.Errorf("stored submission digest is invalid")
	}
	if _, err := hex.DecodeString(value); err != nil {
		return "", fmt.Errorf("stored submission digest is invalid")
	}
	return strings.ToLower(value), nil
}

func (p *PipelineSpecStore) SubmissionMatches(receipt *SubmissionReceipt, candidate string) (bool, error) {
	if receipt == nil {
		return false, fmt.Errorf("submission receipt is required")
	}
	digest, err := DecodeSubmissionDigest(receipt.SpecHash, p.cipher)
	return digest == candidate, err
}

func (p *PipelineSpecStore) GetSubmission(ctx context.Context, keyHash string) (*SubmissionReceipt, error) {
	store, ok := UnwrapStorage(p.store).(SubmissionStore)
	if !ok {
		return nil, errors.New("storage does not support durable submission receipts")
	}
	return store.GetSubmission(ctx, keyHash)
}

func (p *PipelineSpecStore) SaveWithSubmission(ctx context.Context, id, name, specYAML string, receipt *SubmissionReceipt) (*SubmissionReceipt, bool, error) {
	if receipt == nil {
		return nil, false, fmt.Errorf("submission receipt is required")
	}
	store, ok := UnwrapStorage(p.store).(SubmissionStore)
	if !ok {
		return nil, false, errors.New("storage does not support atomic submission receipts")
	}
	stored, err := p.encrypt(specYAML)
	if err != nil {
		return nil, false, err
	}
	protected := *receipt
	protected.SpecHash, err = p.encrypt(receipt.SpecHash)
	if err != nil {
		return nil, false, err
	}
	// A keyed create is a saved task, not an execution intent. A process restart
	// between commit and the separate start request must not start it implicitly.
	return store.SavePipelineWithSubmission(ctx, &PipelineRow{ID: id, Name: name, SpecYAML: stored,
		Status: PipelineDesiredStopped, DesiredState: PipelineDesiredStopped, ObservedState: PipelineDesiredStopped}, stored, &protected)
}
