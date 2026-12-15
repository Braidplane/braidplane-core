package pgoutput

import (
	"bytes"
	"context"
)

// Commit holds the complete row images from one committed transaction.
// End is eligible for checkpointing only after durable capture.
type Commit struct {
	End     uint64
	Changes []Change
}

// ReadChanges verifies the enrollment and decodes each complete transaction.
// Apply the byte budget to both wire messages and materialized row images.
// A malformed image invalidates the batch. A transaction that exceeds the
// output limit can be retried from the previous complete commit.
//
// Always close the stream after one call. Read-ahead can consume messages
// beyond the returned prefix. Reconnect from the last durably saved End,
// even if the previous call succeeded. Never acknowledge the read position.
func (w Window) ReadChanges(ctx context.Context, rel Relation, next func(context.Context) ([]byte, error)) ([]Commit, error) {
	if !bytes.Equal(w.Relation, rel.Message) {
		return nil, errRelation
	}
	ctx, cancel := context.WithTimeout(ctx, maxDuration)
	defer cancel()
	raw, err := w.Read(ctx, next)
	if err != nil {
		return nil, err
	}
	var result []Commit
	remaining := w.Bytes
	for _, tx := range raw {
		commit := Commit{End: tx.End}
		for _, message := range tx.Changes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			change, err := rel.Layout.Decode(message)
			if err != nil {
				return nil, err
			}
			remaining -= imageBytes(change.Before) + imageBytes(change.After)
			if remaining < 0 {
				if len(result) == 0 {
					return nil, ErrTooLarge
				}
				return result, nil
			}
			commit.Changes = append(commit.Changes, change)
		}
		result = append(result, commit)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// Charge each field for its pointer, string header and text, even when
// the underlying value is shared with the old image.
func imageBytes(row []*string) int {
	n := len(row) * 24
	for _, v := range row {
		if v != nil {
			n += len(*v)
		}
	}
	return n
}
