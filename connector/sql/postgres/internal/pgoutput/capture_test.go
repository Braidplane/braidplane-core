package pgoutput

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEncodeCapture(t *testing.T) {
	t.Parallel()
	w, frames := fixture(t)
	r := Relation{
		publicationName: "feed",
		Publication:     Publication{PublicationOID: 3, TableOID: 16385},
		Layout:          Layout{TableOID: 16385, Columns: 2, Key: []int{0}},
		Message:         w.Relation,
	}
	p := Primary{SystemID: "123", Timeline: 1, Database: "sales", DatabaseOID: 2, LoginOID: 4, Slot: "orders"}
	id, err := r.Identity(p)
	require.NoError(t, err)
	for _, rows := range [][][][]byte{
		{},
		{{[]byte("1"), nil}, {[]byte("2"), {}}},
		{{[]byte("3"), bytes.Repeat([]byte{1}, snapshotLimit-73)}},
	} {
		data, err := r.EncodeSnapshot(p, w.After, rows)
		require.NoError(t, err)
		var b Capture
		require.NoError(t, json.Unmarshal(data, &b))
		require.Equal(t, Capture{Version: 1, Source: id.Digest, End: w.After, Snapshot: rows}, b)
	}
	for _, rows := range [][][][]byte{
		nil,
		{{}},
		{{nil, nil}},
		{{[]byte("1"), {0}}},
		{{[]byte("1"), bytes.Repeat([]byte{1}, snapshotLimit-72)}},
	} {
		data, err := r.EncodeSnapshot(p, w.After, rows)
		require.Error(t, err)
		require.Nil(t, data)
	}
	w.Bytes = maxBytes
	tx, err := w.ReadChanges(t.Context(), r, sequence(frames...))
	require.NoError(t, err)
	data, end, err := r.EncodeChanges(p, w.After, tx)
	require.NoError(t, err)
	require.Equal(t, tx[1].End, end)
	var b Capture
	require.NoError(t, json.Unmarshal(data, &b))
	require.Equal(t, id.Digest, b.Source)
	require.Equal(t, w.After, b.After)
	require.Equal(t, end, b.End)
	require.Nil(t, b.Snapshot)
	require.Len(t, b.Transactions, 2)
	require.Equal(t, tx[0].End, b.Transactions[0].End)
	old := [][]byte{[]byte("1"), []byte("10")}
	updated := [][]byte{[]byte("1"), []byte("11")}
	require.Equal(t, []CapturedChange{{After: old}, {Before: old, After: updated}, {Before: updated}}, b.Transactions[0].Changes)
	require.Equal(t, []CapturedChange{{After: [][]byte{[]byte("2"), []byte("20")}}}, b.Transactions[1].Changes)
	keyChange := Change{Before: tx[0].Changes[0].After, After: tx[1].Changes[0].After}
	key, empty := "1", ""
	for _, bad := range [][]Commit{
		nil,
		{tx[0], tx[0]},
		{tx[0], {End: end}},
		{tx[0], {End: end, Changes: []Change{{}}}},
		{tx[0], {End: end, Changes: []Change{keyChange}}},
		{{End: end, Changes: make([]Change, maxRows+1)}},
	} {
		data, end, err := r.EncodeChanges(p, w.After, bad)
		require.Error(t, err)
		require.Nil(t, data)
		require.Zero(t, end)
	}

	for _, value := range []string{"\x00", "\xff", string(bytes.Repeat([]byte{'a'}, maxBytes))} {
		change := Change{After: []*string{&key, &value}}
		data, end, err := r.EncodeChanges(p, w.After, []Commit{{End: w.Through, Changes: []Change{change}}})
		require.Error(t, err)
		require.Nil(t, data)
		require.Zero(t, end)
	}
	update := Change{Before: []*string{&key, nil}, After: []*string{&key, &empty}}
	data, _, err = r.EncodeChanges(p, w.After, []Commit{{End: w.Through, Changes: []Change{update}}})
	require.NoError(t, err)
	var saved Capture
	require.NoError(t, json.Unmarshal(data, &saved))
	change := saved.Transactions[0].Changes[0]
	require.Nil(t, change.Before[1])
	require.Equal(t, []byte{}, change.After[1])
}
