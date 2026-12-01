package checkpoint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

// BuildSinkCommitMetadata describes the sink-acknowledged batch immediately
// preceding a checkpoint. It does not claim a cross-system transaction: the
// source position is still persisted after the sink acknowledgement, so a
// checkpoint-store failure deliberately causes at-least-once replay.
func BuildSinkCommitMetadata(ctx context.Context, sink core.Sink, records []core.Record, node string) (map[string]any, error) {
	meta, err := buildSinkCommitMetadata(sink, records, node)
	if err != nil {
		return nil, err
	}
	if provider, ok := sink.(core.SinkCommitMetadataProvider); ok {
		native, err := provider.SinkCommitMetadata(ctx)
		if err != nil {
			return nil, fmt.Errorf("sink commit metadata: %w", err)
		}
		if len(native) > 0 {
			meta["native"] = native
		}
	}
	return meta, nil
}

func buildSinkCommitMetadata(sink core.Sink, records []core.Record, node string) (map[string]any, error) {
	payload, err := json.Marshal(records)
	if err != nil {
		return nil, fmt.Errorf("marshal sink-committed batch: %w", err)
	}
	sum := sha256.Sum256(payload)
	meta := map[string]any{
		"acknowledged":      true,
		"sink":              sink.Name(),
		"record_count":      len(records),
		"last_batch_sha256": hex.EncodeToString(sum[:]),
	}
	if node != "" {
		meta["node"] = node
	}
	if len(records) > 0 {
		last := records[len(records)-1]
		meta["last_record"] = map[string]any{
			"source":    last.Metadata.Source,
			"table":     last.Metadata.Table,
			"partition": last.Metadata.Partition,
			"offset":    last.Metadata.Offset,
		}
	}
	return meta, nil
}

// SinkWriteReceipt freezes one acknowledged Write (or the acknowledged subset
// proven by a PartialBatchError). Failed writes never produce a receipt.
type SinkWriteReceipt struct {
	Acknowledged bool           `json:"acknowledged"`
	Sink         string         `json:"sink"`
	RecordCount  int            `json:"record_count"`
	BatchSHA256  string         `json:"last_batch_sha256"`
	LastRecord   map[string]any `json:"last_record,omitempty"`
	Native       map[string]any `json:"native,omitempty"`
}

func CaptureSinkWriteReceipt(ctx context.Context, sink core.Sink, records []core.Record) (SinkWriteReceipt, error) {
	meta, err := BuildSinkCommitMetadata(ctx, sink, records, "")
	if err != nil {
		return SinkWriteReceipt{}, err
	}
	receipt := SinkWriteReceipt{Acknowledged: true, Sink: sink.Name(), RecordCount: len(records), BatchSHA256: meta["last_batch_sha256"].(string)}
	receipt.LastRecord, _ = meta["last_record"].(map[string]any)
	if native, ok := meta["native"].(map[string]any); ok {
		// Providers may reuse nested maps for their next Write. Serialization
		// both validates persistability and detaches this receipt from them.
		payload, err := json.Marshal(native)
		if err != nil {
			return SinkWriteReceipt{}, fmt.Errorf("freeze sink commit metadata: %w", err)
		}
		decoder := json.NewDecoder(bytes.NewReader(payload))
		decoder.UseNumber()
		if err := decoder.Decode(&receipt.Native); err != nil {
			return SinkWriteReceipt{}, fmt.Errorf("freeze sink commit metadata: %w", err)
		}
	}
	return receipt, nil
}

// BuildSinkCommitMetadataFromReceipts never asks a mutable provider to prove
// earlier writes. The last captured native block remains at its legacy path;
// writes records all acknowledgements when a checkpoint spans multiple calls.
func BuildSinkCommitMetadataFromReceipts(sink core.Sink, records []core.Record, receipts []SinkWriteReceipt, node string) (map[string]any, error) {
	meta, err := buildSinkCommitMetadata(sink, records, node)
	if err != nil {
		return nil, err
	}
	count := 0
	for _, receipt := range receipts {
		if !receipt.Acknowledged || receipt.Sink != sink.Name() || receipt.RecordCount <= 0 || receipt.RecordCount > len(records)-count || len(receipt.BatchSHA256) != sha256.Size*2 {
			return nil, fmt.Errorf("sink acknowledgement receipts do not cover the committed records")
		}
		payload, err := json.Marshal(records[count : count+receipt.RecordCount])
		if err != nil {
			return nil, fmt.Errorf("marshal receipt records: %w", err)
		}
		sum := sha256.Sum256(payload)
		if hex.EncodeToString(sum[:]) != receipt.BatchSHA256 {
			return nil, fmt.Errorf("sink acknowledgement receipt does not match the committed records")
		}
		count += receipt.RecordCount
	}
	if count != len(records) {
		return nil, fmt.Errorf("sink acknowledgement receipts cover %d of %d committed records", count, len(records))
	}
	if len(receipts) > 0 {
		if native := receipts[len(receipts)-1].Native; len(native) > 0 {
			meta["native"] = native
		}
	}
	if len(receipts) > 1 {
		meta["writes"] = append([]SinkWriteReceipt(nil), receipts...)
	}
	return meta, nil
}
