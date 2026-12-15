package pgoutput

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

// PostgreSQL 18.6, pgoutput v1, items(id integer primary key,
// price numeric(38,4), note text) with replica identity FULL.
const (
	insertItem = "49000040014e0003740000000131740000001a3131313131313131313131313131313131313131312e313233346e"
	updateItem = "55000040014f0003740000000131740000001a3131313131313131313131313131313131313131312e313233346e4e0003740000000131740000001a3131313131313131313131313131313131313131312e313233347400000000"
	deleteItem = "44000040014f0003740000000131740000001a3131313131313131313131313131313131313131312e313233347400000000"
)

func decodeItem(t *testing.T, raw string) []byte {
	t.Helper()
	wire, err := hex.DecodeString(raw)
	require.NoError(t, err)
	return wire
}

func TestFullImages(t *testing.T) {
	t.Parallel()
	layout := Layout{TableOID: 16385, Columns: 3, Key: []int{0}}
	wire := decodeItem(t, insertItem)
	insert, err := layout.Decode(wire)
	require.NoError(t, err)
	clear(wire)
	require.Nil(t, insert.Before)
	require.Equal(t, "111111111111111111111.1234", *insert.After[1])
	require.Nil(t, insert.After[2])
	update, err := layout.Decode(decodeItem(t, updateItem))
	require.NoError(t, err)
	require.Equal(t, insert.After, update.Before)
	require.NotNil(t, update.After[2])
	require.Empty(t, *update.After[2])
	deleted, err := layout.Decode(decodeItem(t, deleteItem))
	require.NoError(t, err)
	require.Nil(t, deleted.After)
	require.Equal(t, update.After, deleted.Before)
	require.Equal(t, "1", *deleted.Before[0])
}

func TestUnchangedToastAndCompositeKey(t *testing.T) {
	t.Parallel()
	layout := Layout{TableOID: 16385, Columns: 3, Key: []int{0, 1}}
	// Shortened old text value. The final 'u' references it.
	msg := decodeItem(t, "55000040014f000374000000013274000000013374000000036f6c644e000374000000013274000000013375")
	change, err := layout.Decode(msg)
	require.NoError(t, err)
	require.Equal(t, "old", *change.After[2])
	msg[len(msg)-2] = '4'
	_, err = layout.Decode(msg)
	require.ErrorIs(t, err, errKey)
	layout.Key = []int{0}
	msg = decodeItem(t, "55000040014f00037400000001327400000001336e4e000374000000013274000000013375")
	_, err = layout.Decode(msg)
	require.Error(t, err)
}

func TestRejectMalformedChanges(t *testing.T) {
	t.Parallel()
	layout := Layout{TableOID: 16385, Columns: 3, Key: []int{0}}
	for _, raw := range []string{insertItem, updateItem, deleteItem} {
		wire := decodeItem(t, raw)
		for i := range wire {
			got, err := layout.Decode(wire[:i])
			require.Error(t, err)
			require.Zero(t, got)
		}
		_, err := layout.Decode(append(wire, 0))
		require.ErrorIs(t, err, errTuple)
	}
	for _, raw := range []string{"6e6e6e", "756e6e", "7400000001ff6e6e", "74ffffffff6e6e", "7400000001006e6e", "626e6e"} {
		_, err := layout.Decode(decodeItem(t, "49000040014e0003"+raw))
		require.Error(t, err)
	}
	for _, keys := range [][]int{nil, {-1}, {0, 0}, {3}, {2}} {
		layout.Key = keys
		_, err := layout.Decode(decodeItem(t, insertItem))
		require.ErrorIs(t, err, errKey)
	}
}
