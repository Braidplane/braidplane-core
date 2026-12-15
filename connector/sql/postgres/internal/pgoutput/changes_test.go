package pgoutput

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodedCommitBounds(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	rel := Relation{Message: w.Relation, Layout: Layout{TableOID: 16385, Columns: 2, Key: []int{0}}}
	wireBytes := w.Bytes
	require.Less(t, wireBytes, 255)
	w.Bytes = 255
	got, err := w.ReadChanges(t.Context(), rel, sequence(f...))
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Len(t, got[0].Changes, 3)
	require.Equal(t, "1", *got[0].Changes[2].Before[0])
	require.Nil(t, got[0].Changes[2].After)
	require.Equal(t, "2", *got[1].Changes[0].After[0])

	// Four two-column images of 51 bytes each in the first transaction.
	w.Bytes = wireBytes
	got, err = w.ReadChanges(t.Context(), rel, sequence(f...))
	require.NoError(t, err)
	require.Len(t, got, 1)
	w.Bytes = 204
	got, err = w.ReadChanges(t.Context(), rel, sequence(f...))
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, uint64(0x1bd36a8), got[0].End)
	w.Bytes--
	got, err = w.ReadChanges(t.Context(), rel, sequence(f...))
	require.ErrorIs(t, err, ErrTooLarge)
	require.Nil(t, got)

	w.Bytes = maxBytes
	f[7][5] = 'X'
	got, err = w.ReadChanges(t.Context(), rel, sequence(f...))
	require.ErrorIs(t, err, errTuple)
	require.Nil(t, got)
}

func TestReadAheadRequiresReconnect(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	rel := Relation{Message: w.Relation, Layout: Layout{TableOID: 16385, Columns: 2, Key: []int{0}}}
	// Both transactions fit on the wire, but only one fits after decoding.
	consumed := 0
	next := sequence(f...)
	batch, err := w.ReadChanges(t.Context(), rel, func(ctx context.Context) ([]byte, error) {
		consumed++
		return next(ctx)
	})
	require.NoError(t, err)
	require.Equal(t, len(f), consumed)
	require.Len(t, batch, 1)
	w.After = batch[0].End
	// A new connection emits the relation again before its first row.
	rest, err := w.ReadChanges(t.Context(), rel, sequence(f[6], f[1], f[7], f[8]))
	require.NoError(t, err)
	require.Len(t, rest, 1)
	require.Equal(t, w.Through, rest[0].End)
	require.Equal(t, "2", *rest[0].Changes[0].After[0])
}
