package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type snapshotTrace struct {
	pages  int
	onPage func()
}

func (*snapshotTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (s *snapshotTrace) TraceQueryEnd(_ context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if strings.HasPrefix(d.CommandTag.String(), "FETCH ") {
		s.pages++
		if s.pages == 1 && s.onPage != nil {
			s.onPage()
		}
	}
}

func TestSnapshotPages(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	cfg := getTestConfig()
	open := func(trace *snapshotTrace) *pgx.Conn {
		config, err := pgx.ParseConfig(fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", cfg.Port, cfg.Database, cfg.User, cfg.Password))
		require.NoError(t, err)
		config.MaxProtocolMessageBodyLen = 8 << 20
		if trace != nil {
			config.Tracer = trace
		}
		c, err := pgx.ConnectConfig(ctx, config)
		require.NoError(t, err)
		deferClose := func() { require.NoError(t, c.Close(context.WithoutCancel(ctx))) }
		t.Cleanup(deferClose)
		return c
	}
	writer := open(nil)
	_, err := writer.Exec(ctx, `CREATE TABLE public."snapshot items" ("item""id" integer PRIMARY KEY, note text)`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := writer.Exec(context.WithoutCancel(ctx), `DROP TABLE public."snapshot items"`)
		require.NoError(t, err)
	})
	table := pgoutput.SnapshotTable{Schema: "public", Table: "snapshot items", Key: []string{`item"id`}}
	seed := func(n, size int) {
		_, err := writer.Exec(ctx, `TRUNCATE public."snapshot items"`)
		require.NoError(t, err)
		_, err = writer.Exec(ctx, `INSERT INTO public."snapshot items" SELECT i, CASE WHEN i=1 THEN NULL ELSE repeat('x',$2) END FROM generate_series($1::int,1,-1) i`, n, size)
		require.NoError(t, err)
	}
	readLimit := func(readCtx context.Context, trace *snapshotTrace, limit int) ([][][]byte, error) {
		conn := open(trace)
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		return table.Copy(readCtx, tx, limit)
	}
	read := func(readCtx context.Context, trace *snapshotTrace) ([][][]byte, error) {
		return readLimit(readCtx, trace, 0)
	}
	trace := &snapshotTrace{}
	missing, err := read(t.Context(), trace)
	require.Error(t, err)
	require.Nil(t, missing)
	require.Zero(t, trace.pages)
	empty, err := read(ctx, nil)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	seed(1100, 0)
	trace = &snapshotTrace{onPage: func() {
		_, err := writer.Exec(ctx, `INSERT INTO public."snapshot items" VALUES (1101,'later')`)
		require.NoError(t, err)
	}}
	rows, err := read(ctx, trace)
	require.NoError(t, err)
	require.Len(t, rows, 1100)
	require.Equal(t, 3, trace.pages)
	require.Nil(t, rows[0][1])
	require.NotNil(t, rows[1][1])
	require.Empty(t, rows[1][1])
	require.Equal(t, "1100", string(rows[1099][0]))
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	trace = &snapshotTrace{onPage: cancel}
	rows, err = read(cancelCtx, trace)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, rows)
	require.Equal(t, 1, trace.pages)
	// Lose permission after the first page, including when that
	// page is the entire snapshot. Neither read can publish rows.
	for _, n := range []int{1100, 10} {
		seed(n, 0)
		revoked := false
		trace = &snapshotTrace{onPage: func() { revoked = true }}
		guarded := providercall.WithCheck(ctx, func(context.Context) error {
			if revoked {
				return context.Canceled
			}
			return nil
		})
		rows, err = read(guarded, trace)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, guarded.Err())
		require.Nil(t, rows)
		require.Equal(t, 1, trace.pages)
	}
	seed(1100, 0)
	for _, limit := range []int{1, 499, 500, 501} {
		trace = &snapshotTrace{}
		rows, err = readLimit(ctx, trace, limit)
		require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
		require.Nil(t, rows)
		require.Equal(t, 1+limit/500, trace.pages)
	}
	rows, err = readLimit(ctx, nil, 1100)
	require.NoError(t, err)
	require.Len(t, rows, 1100)
	seed(10000, 0)
	rows, err = read(ctx, &snapshotTrace{})
	require.NoError(t, err)
	require.Len(t, rows, 10000)
	seed(10001, 0)
	rows, err = readLimit(ctx, &snapshotTrace{}, 20000)
	require.Error(t, err)
	require.Nil(t, rows)
	seed(1000, 9000)
	rows, err = read(ctx, &snapshotTrace{})
	require.Error(t, err)
	require.Nil(t, rows)
}
