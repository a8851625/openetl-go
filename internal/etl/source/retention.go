package source

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/a8851625/openetl-go/internal/etl/core"
)

const retentionRemediation = "Keep the pipeline stopped and preserve metadata/checkpoint and DLQ. Restore the missing source history in the same position domain, then restart from the original checkpoint and reconcile business keys/versions. If history is irrecoverable, report the gap; do not reset or resume from current to hide it. See docs/source-retention-replay.md."

func retentionGap(source, detail string) error {
	return core.NewCheckpointValidationError("checkpoint."+source+".retention_gap", detail, retentionRemediation)
}

// A bounded digest detects replacement/rewrites near the acknowledged cursor.
// It is not a hash of the whole file: the source contract still requires an
// immutable retained prefix. ReadAt does not disturb buffered CSV/JSON reads.
const fileCursorWindow = int64(4096)

func fileCursorDigest(f *os.File, offset int64) (string, error) {
	start := offset - fileCursorWindow
	if start < 0 {
		start = 0
	}
	buf := make([]byte, offset-start)
	if _, err := f.ReadAt(buf, start); err != nil {
		return "", retentionGap("file", fmt.Sprintf("source file no longer retains byte cursor %d", offset))
	}
	digest := sha256.Sum256(buf)
	return hex.EncodeToString(digest[:]), nil
}

func validateRetainedFile(f *os.File, cp *core.Checkpoint) error {
	if cp == nil {
		return nil
	}
	var pos filePosition
	if err := json.Unmarshal(cp.Position, &pos); err != nil {
		return err
	}
	stat, err := f.Stat()
	if err != nil {
		return err
	}
	if stat.Size() < pos.ByteOffset {
		return retentionGap("file", fmt.Sprintf("checkpoint byte cursor %d exceeds retained file size %d (truncated or expired input)", pos.ByteOffset, stat.Size()))
	}
	if pos.CursorSHA256 != "" {
		digest, err := fileCursorDigest(f, pos.ByteOffset)
		if err != nil {
			return err
		}
		if digest != pos.CursorSHA256 {
			return retentionGap("file", fmt.Sprintf("source file content changed at checkpoint byte cursor %d", pos.ByteOffset))
		}
	}
	return nil
}

// Closed record and error channels can become ready together. Drain the
// producer's error before reporting completion, so a missing log cannot race
// into EOF. Nonterminal errors keep their original retry behavior.
func readSourceChannels(ctx context.Context, records <-chan core.Record, errs <-chan error) (core.Record, error) {
	for {
		select {
		case err, ok := <-errs:
			if ok && err != nil {
				return core.Record{}, err
			}
			if !ok {
				errs = nil
			}
		default:
		}
		select {
		case rec, ok := <-records:
			if ok {
				return rec, nil
			}
			// Producers send their final error before closing records.
			select {
			case err, ok := <-errs:
				if ok && err != nil {
					return core.Record{}, err
				}
			default:
			}
			return core.Record{}, io.EOF
		case err, ok := <-errs:
			if ok && err != nil {
				return core.Record{}, err
			}
			if !ok {
				errs = nil
			}
		case <-ctx.Done():
			return core.Record{}, ctx.Err()
		}
	}
}
