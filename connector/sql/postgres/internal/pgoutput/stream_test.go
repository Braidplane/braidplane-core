package pgoutput

import (
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStreamQuietTail(t *testing.T) {
	t.Parallel()
	w, frames := fixture(t)
	rel := Relation{Message: w.Relation, Layout: Layout{TableOID: 16385, Columns: 2, Key: []int{0}}}
	for i, frame := range frames {
		frames[i] = make([]byte, 25+len(frame))
		frames[i][0] = 'w'
		copy(frames[i][25:], frame)
	}
	keepalive := func(end uint64) []byte {
		data := make([]byte, 18)
		data[0] = 'k'
		binary.BigEndian.PutUint64(data[1:], end)
		return data
	}
	pause := keepalive(w.Through)
	quiet, err := w.ReadStream(t.Context(), rel, sequence(pause))
	require.NoError(t, err)
	require.Empty(t, quiet)

	// A keepalive cannot split a transaction or advance the saved end.
	prefix := [][]byte{keepalive(w.After), frames[0], pause}
	prefix = append(prefix, frames[1:6]...)
	got, err := w.ReadStream(t.Context(), rel, sequence(append(prefix, keepalive(w.Through+1))...))
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[0].Changes, 3)
	require.Equal(t, uint64(0x1bd36a8), got[0].End)

	// Losing the socket after the commit is still a failed read.
	got, err = w.ReadStream(t.Context(), rel, sequence(prefix...))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Empty(t, got)
	for _, bad := range [][]byte{nil, {'w'}, {'k'}, {'?'}, append(keepalive(w.Through)[:17], 2)} {
		got, err = w.ReadStream(t.Context(), rel, sequence(append(prefix, bad)...))
		require.ErrorIs(t, err, ErrProtocol)
		require.Empty(t, got)
	}
}
