package pgoutput

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func TestResumeLSN(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint64(0x123456780000000a), parseLSN("12345678/A"))
	for _, bad := range []string{"1", "100000000/0", "G/1", "1/G", "1/1/1"} {
		require.Zero(t, parseLSN(bad), bad)
	}
}

func TestInterruptedStreamDiscardsCommittedPrefix(t *testing.T) {
	t.Parallel()
	w, frames := fixture(t)
	rel := Relation{Message: w.Relation, Layout: Layout{TableOID: 16385, Columns: 2, Key: []int{0}}}
	w.Bytes = maxBytes
	for _, cancelRead := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		i := 0
		commits, err := w.ReadStream(ctx, rel, func(context.Context) ([]byte, error) {
			if i > 0 && frames[i-1][0] == 'C' {
				if cancelRead {
					cancel()
					return append([]byte{'k'}, make([]byte, 17)...), nil
				}
				return nil, io.ErrClosedPipe
			}
			frame := make([]byte, 25+len(frames[i]))
			frame[0] = 'w'
			copy(frame[25:], frames[i])
			i++
			return frame, nil
		})
		cancel()
		require.Nil(t, commits)
		if cancelRead {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, io.ErrClosedPipe)
		}
	}
}

func TestFeedbackWriteFailures(t *testing.T) {
	t.Parallel()
	writer, reader := net.Pipe()
	defer func() { _ = reader.Close() }()
	err := flush(t.Context(), writer, func() error { return io.ErrClosedPipe })
	require.ErrorIs(t, err, errPoll)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.NoError(t, writer.Close())
	err = flush(t.Context(), writer, func() error { t.Fatal("write after deadline setup failed"); return nil })
	require.ErrorIs(t, err, errPoll)
}

func TestRelationDriftRejectsCheckpoint(t *testing.T) {
	t.Parallel()
	w, frames := fixture(t)
	r := Relation{
		publicationName: "feed", Publication: Publication{PublicationOID: 3, TableOID: 16385},
		Layout: Layout{TableOID: 16385, Columns: 2, Key: []int{0}}, Message: w.Relation,
	}
	p := Primary{SystemID: "123", Timeline: 1, Database: "sales", DatabaseOID: 2, LoginOID: 4, Slot: "orders"}
	commits, err := w.ReadChanges(t.Context(), r, sequence(frames...))
	require.NoError(t, err)
	require.NotEmpty(t, commits)
	rows := [][][]byte{{[]byte("1"), nil}}
	data, err := r.EncodeSnapshot(p, 0, rows)
	require.ErrorIs(t, err, errSnapshotLimit)
	require.Nil(t, data)

	badDelete := Change{Before: []*string{new("1"), new("bad\x00price")}}
	data, end, err := r.EncodeChanges(p, w.After, []Commit{commits[0], {End: w.Through, Changes: []Change{badDelete}}})
	require.ErrorIs(t, err, errTuple)
	require.Nil(t, data)
	require.Zero(t, end)

	r.Message = []byte{'R', 0, 0, 0, 1, 0}
	got, err := w.ReadChanges(t.Context(), r, sequence(frames...))
	require.ErrorIs(t, err, errRelation)
	require.Nil(t, got)
	data, err = r.EncodeSnapshot(p, w.After, rows)
	require.ErrorIs(t, err, errRelation)
	require.Nil(t, data)
	data, end, err = r.EncodeChanges(p, w.After, commits)
	require.ErrorIs(t, err, errRelation)
	require.Nil(t, data)
	require.Zero(t, end)

	_, err = InspectRelation(t.Context(), nil, "feed", "sales", "orders\x00archive")
	require.ErrorIs(t, err, errRelation)
}

func TestIncompleteImagesDiscardOutput(t *testing.T) {
	t.Parallel()
	r := Relation{columnNames: []string{"id", "price"}, Layout: Layout{Columns: 2, Key: []int{0}}}
	id, bad := "1", "a\x00b"
	valid := Change{After: []*string{&id, nil}}
	ctx := t.Context()
	limits := types.ExecutionLimits{}
	for _, tc := range []struct {
		change Change
		want   error
	}{
		{Change{After: []*string{&id}}, errTuple},
		{Change{Before: []*string{nil, nil}}, errKey},
		{Change{After: []*string{&id, &bad}}, errTuple},
	} {
		out, err := r.ChangeResult(ctx, []Commit{{End: 1, Changes: []Change{valid, tc.change}}}, limits)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, out)
	}
	tx := Commit{End: 1, Changes: []Change{valid}}
	out, err := r.ChangeResult(ctx, []Commit{tx, tx}, limits)
	require.ErrorIs(t, err, ErrWindow)
	require.Zero(t, out)
	rows := [][][]byte{{[]byte(id), nil}}
	for _, tc := range []struct {
		point  uint64
		rows   [][][]byte
		limits types.ExecutionLimits
		want   error
	}{
		{0, rows, limits, errSnapshot},
		{1, append(rows, [][]byte{{1}}), limits, errTuple},
		{1, append(rows, [][]byte{nil, nil}), limits, errKey},
		{1, rows, types.ExecutionLimits{MaxResponseBytes: 1}, xerror.ExecutionResponseSizeExceeded()},
	} {
		out, err := r.SnapshotResult(ctx, tc.point, tc.rows, tc.limits)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, out)
	}
	r.columnNames = r.columnNames[:1]
	out, err = r.SnapshotResult(ctx, 1, rows, limits)
	require.ErrorIs(t, err, errRelation)
	require.Zero(t, out)
}

func TestBootstrapRequiresDedicatedSessions(t *testing.T) {
	t.Parallel()
	setup := Setup{Slot: "orders", Publication: "feed", Schema: "sales", Table: "orders"}
	id, err := setup.Preview(t.Context(), nil)
	require.ErrorIs(t, err, errSnapshot)
	require.Zero(t, id)
	base, err := setup.Create(t.Context(), nil, nil, func(context.Context, SourceIdentity) error {
		t.Fatal("requested approval without inspecting the source")
		return nil
	})
	require.ErrorIs(t, err, errSnapshot)
	require.Zero(t, base)
}
