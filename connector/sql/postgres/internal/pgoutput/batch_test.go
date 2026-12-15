package pgoutput

import (
	"context"
	"encoding/hex"
	"io"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

// PostgreSQL 18.6, pgoutput v1, items(id int primary key, price int),
// REPLICA IDENTITY FULL. A rollback between the two commits emitted nothing.
func fixture(t *testing.T) (Window, [][]byte) {
	t.Helper()
	var frames [][]byte
	size := 0
	for _, raw := range []string{
		"420000000001bd3678000305aff2f1d9ae000002f6",
		"52000040017075626c6963006974656d73006600020169640000000017ffffffff0170726963650000000017ffffffff",
		"49000040014e000274000000013174000000023130",
		"55000040014f0002740000000131740000000231304e000274000000013174000000023131",
		"44000040014f000274000000013174000000023131",
		"43000000000001bd36780000000001bd36a8000305aff2f1d9ae",
		"420000000001bd37d0000305aff2f1e252000002f8",
		"49000040014e000274000000013274000000023230",
		"43000000000001bd37d00000000001bd3800000305aff2f1e252",
	} {
		frame, err := hex.DecodeString(raw)
		require.NoError(t, err)
		frames = append(frames, frame)
		size += len(frame)
	}
	return Window{After: 0x1bd34f8, Through: 0x1bd3800, Relation: frames[1], Rows: 4, Bytes: size}, frames
}

func sequence(frames ...[]byte) func(context.Context) ([]byte, error) {
	return func(context.Context) ([]byte, error) {
		if len(frames) == 0 {
			return nil, io.EOF
		}
		frame := frames[0]
		frames = frames[1:]
		return frame, nil
	}
}

func TestWholeTransactions(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	want := []Transaction{{End: 0x1bd36a8, Changes: f[2:5]}, {End: w.Through, Changes: f[7:8]}}
	got, err := w.Read(t.Context(), sequence(f...))
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, "D", string(got[0].Changes[2][0]))
	require.Equal(t, byte('1'), got[0].Changes[2][13])
	replay, err := w.Read(t.Context(), sequence(f...))
	require.NoError(t, err)
	require.Equal(t, got, replay)
	w.After = got[0].End
	rest, err := w.Read(t.Context(), sequence(f[6], f[1], f[7], f[8]))
	require.NoError(t, err)
	require.Equal(t, got[1:], rest)
	clear(f[4])
	require.NotZero(t, got[0].Changes[2][0])
}

func TestTransactionBounds(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	for _, tc := range []struct {
		name        string
		rows, bytes int
		through     uint64
		count       int
		err         error
	}{
		{"first too many rows", 2, w.Bytes, w.Through, 0, ErrTooLarge},
		{"first too many bytes", 4, 10, w.Through, 0, ErrTooLarge},
		{"exact rows", 3, w.Bytes, w.Through, 1, nil},
		{"last commit short one byte", 4, w.Bytes - 1, w.Through, 1, nil},
		{"before first end", 4, w.Bytes, 0x1bd36a7, 0, nil},
		{"exact first end", 4, w.Bytes, 0x1bd36a8, 1, nil},
		{"before second commit", 4, w.Bytes, 0x1bd37d0, 1, nil},
		{"invalid range", 4, w.Bytes, w.After - 1, 0, ErrWindow},
		{"unbounded", maxRows + 1, w.Bytes, w.Through, 0, ErrWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			window := w
			window.Rows, window.Bytes, window.Through = tc.rows, tc.bytes, tc.through
			got, err := window.Read(t.Context(), sequence(f...))
			require.ErrorIs(t, err, tc.err)
			require.Len(t, got, tc.count)
			if tc.count == 1 {
				require.Equal(t, uint64(0x1bd36a8), got[0].End)
				require.Equal(t, f[2:5], got[0].Changes)
			}
		})
	}
}

func TestDiscardInvalidOrInterruptedBatch(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	for _, frames := range [][][]byte{
		{nil},
		{f[2]},
		{f[0], f[0]},
		{f[0], f[2]},
		{f[0], f[1], {'T'}},
		{f[0], f[1], f[2], f[8]},
		{f[0], f[1], f[2], f[5][:25]},
		{f[0], f[1][:10]},
		{f[0], f[1], {'D', 0, 0, 0, 1, 'O'}},
	} {
		got, err := w.Read(t.Context(), sequence(frames...))
		require.ErrorIs(t, err, ErrProtocol)
		require.Empty(t, got)
	}
	got, err := w.Read(t.Context(), sequence(f[:8]...))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Empty(t, got)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	next := sequence(f...)
	got, err = w.Read(ctx, func(ctx context.Context) ([]byte, error) {
		msg, err := next(ctx)
		if msg[0] == 'C' {
			cancel()
		}
		return msg, err
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, got)
}

func TestReadRejectsWrappedEOFAfterCommit(t *testing.T) {
	t.Parallel()
	w, f := fixture(t)
	next := sequence(f[:6]...)
	lost := xerror.New(xerror.KindInvalidInput, "TEST_CONNECTION_LOST", "connection lost").With(io.EOF)
	got, err := w.Read(t.Context(), func(ctx context.Context) ([]byte, error) {
		msg, err := next(ctx)
		if err != nil {
			return nil, lost
		}
		return msg, nil
	})
	require.ErrorIs(t, err, lost)
	require.Empty(t, got)
	got, err = w.Read(t.Context(), sequence(f[:6]...))
	require.NoError(t, err)
	require.Len(t, got, 1)
}
