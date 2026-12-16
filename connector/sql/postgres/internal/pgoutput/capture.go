package pgoutput

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

// Capture is the private plaintext for one encrypted checkpoint. After zero
// denotes a complete initial snapshot, including an empty table. Otherwise
// End comes from the final commit, never from a caller's WAL high-water mark.
// JSON encodes each non-null []byte as base64. This keeps even control-heavy
// text within the store's 16 MiB ceiling and preserves NULL versus empty text.
type Capture struct {
	Version      int
	Source       [32]byte
	After, End   uint64
	Snapshot     [][][]byte
	Transactions []CapturedTransaction
}

type CapturedTransaction struct {
	End     uint64
	Changes []CapturedChange
}

type CapturedChange struct {
	Before, After [][]byte
}

// EncodeSnapshot accepts only the completed result of SnapshotTable.Copy.
// The caller supplies the slot's consistent point after a successful copy.
func (r Relation) EncodeSnapshot(p Primary, point uint64, rows [][][]byte) ([]byte, error) {
	id, err := r.Identity(p)
	if err != nil {
		return nil, err
	}
	if point == 0 || len(rows) > snapshotRows {
		return nil, errSnapshotLimit
	}
	if rows == nil {
		return nil, errSnapshot
	}
	left := snapshotLimit
	for _, row := range rows {
		if len(row) != r.Layout.Columns {
			return nil, errTuple
		}
		left -= 24 * (1 + len(row))
		for _, field := range row {
			left -= len(field)
			if left < 0 {
				return nil, errSnapshotLimit
			}
			if !utf8.Valid(field) || bytes.IndexByte(field, 0) >= 0 {
				return nil, errTuple
			}
		}
		for _, k := range r.Layout.Key {
			if row[k] == nil {
				return nil, errKey
			}
		}
	}
	return encode(Capture{Version: 1, Source: id.Digest, End: point, Snapshot: rows})
}

// EncodeChanges consumes the complete commits from ReadChanges. An idle
// read has nothing to save. On error no prefix or position may be saved.
func (r Relation) EncodeChanges(p Primary, after uint64, commits []Commit) ([]byte, uint64, error) {
	id, err := r.Identity(p)
	if err != nil {
		return nil, 0, err
	}
	if after == 0 || len(commits) == 0 || len(commits) > maxRows {
		return nil, 0, ErrWindow
	}
	b := Capture{Version: 1, Source: id.Digest, After: after, End: after}
	rows, left := maxRows, maxBytes
	for _, tx := range commits {
		if tx.End <= b.End || len(tx.Changes) == 0 || len(tx.Changes) > rows {
			return nil, 0, ErrWindow
		}
		rows -= len(tx.Changes)
		entry := CapturedTransaction{End: tx.End}
		for _, c := range tx.Changes {
			if c.Before == nil && c.After == nil ||
				c.Before != nil && len(c.Before) != r.Layout.Columns ||
				c.After != nil && len(c.After) != r.Layout.Columns {
				return nil, 0, errTuple
			}
			left -= imageBytes(c.Before) + imageBytes(c.After)
			if left < 0 {
				return nil, 0, ErrTooLarge
			}
			if err := r.Layout.checkKey(c); err != nil {
				return nil, 0, err
			}
			before, err := fields(c.Before)
			if err != nil {
				return nil, 0, err
			}
			afterImage, err := fields(c.After)
			if err != nil {
				return nil, 0, err
			}
			entry.Changes = append(entry.Changes, CapturedChange{Before: before, After: afterImage})
		}
		b.Transactions = append(b.Transactions, entry)
		b.End = tx.End
	}
	data, err := encode(b)
	if err != nil {
		return nil, 0, err
	}
	return data, b.End, nil
}

func fields(image []*string) ([][]byte, error) {
	if image == nil {
		return nil, nil
	}
	row := make([][]byte, len(image))
	for i, v := range image {
		if v != nil {
			row[i] = []byte(*v)
			if !utf8.Valid(row[i]) || bytes.IndexByte(row[i], 0) >= 0 {
				return nil, errTuple
			}
		}
	}
	return row, nil
}

func encode(b Capture) ([]byte, error) {
	data, err := json.Marshal(b)
	if err != nil {
		return nil, errTuple.With(err)
	}
	// Leave room for the authenticated owner, nonce and tag.
	if len(data) > 15<<20 {
		return nil, ErrTooLarge
	}
	return data, nil
}
