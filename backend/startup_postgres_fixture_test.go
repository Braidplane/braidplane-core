package backend

import (
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/postgres"
)

// Run opens its own pool. Answer only bootstrap reads on a single loopback
// connection, rejecting transactions (including background maintenance).
func stubBackendStartupPostgres(t *testing.T, cfg *backendconfig.Config, dirty bool) {
	t.Helper()
	version, err := postgres.LatestEmbeddedMigrationVersion()
	require.NoError(t, err)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	cfg.Database.Host = "127.0.0.1"
	cfg.Database.Port = listener.Addr().(*net.TCPAddr).Port
	cfg.Database.SSLMode = "disable"
	cfg.Database.MinConns = 0
	cfg.Database.MaxConns = 1
	// Fail a second dial immediately instead of leaving it in the accept backlog.
	closeListener := sync.OnceFunc(func() { _ = listener.Close() })
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		closeListener()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		if conn.SetDeadline(time.Now().Add(15*time.Second)) != nil {
			return
		}
		serveBackendStartupQueries(conn, uint64(version), dirty)
	}()
	t.Cleanup(func() {
		closeListener()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("backend did not release its bootstrap connection")
		}
	})
}

type backendBootstrapRows struct {
	params  []uint32
	columns []uint32
	rows    [][][]byte
}

func backendBootstrapQuery(sql string, version uint64, dirty bool) backendBootstrapRows {
	number := func(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
	switch {
	case strings.Contains(sql, "pg_catalog.to_regclass"):
		return backendBootstrapRows{params: []uint32{pgtype.TextOID}, columns: []uint32{pgtype.BoolOID}, rows: [][][]byte{{{1}}}}
	case strings.Contains(sql, "core_schema_migrations"):
		flag := byte(0)
		if dirty {
			flag = 1
		}
		return backendBootstrapRows{columns: []uint32{pgtype.Int8OID, pgtype.BoolOID, pgtype.Int8OID}, rows: [][][]byte{{number(version), {flag}, number(1)}}}
	case strings.Contains(sql, "information_schema.tables"):
		return backendBootstrapRows{columns: []uint32{pgtype.Int8OID}, rows: [][][]byte{{number(1)}}}
	case strings.Contains(sql, "information_schema.columns"):
		return backendBootstrapRows{columns: []uint32{pgtype.TextOID, pgtype.TextOID}, rows: [][][]byte{
			{[]byte("k"), []byte("character varying")}, {[]byte("v"), []byte("bytea")}, {[]byte("e"), []byte("bigint")},
		}}
	default:
		return backendBootstrapRows{}
	}
}

func serveBackendStartupQueries(conn net.Conn, version uint64, dirty bool) {
	server := pgproto3.NewBackend(conn, conn)
	if _, err := server.ReceiveStartupMessage(); err != nil {
		return
	}
	ready := &pgproto3.ReadyForQuery{TxStatus: 'I'}
	rejected := &pgproto3.ErrorResponse{Severity: "ERROR", Code: "0A000", Message: "outside bootstrap fixture"}
	server.Send(&pgproto3.AuthenticationOk{})
	server.Send(ready)
	var result backendBootstrapRows
	for server.Flush() == nil {
		msg, err := server.Receive()
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *pgproto3.Query:
			if m.String == "-- ping" {
				server.Send(&pgproto3.EmptyQueryResponse{})
			} else {
				server.Send(rejected)
			}
			server.Send(ready)
		case *pgproto3.Parse:
			result = backendBootstrapQuery(m.Query, version, dirty)
			if result.columns == nil {
				server.Send(rejected)
				continue
			}
			server.Send(&pgproto3.ParseComplete{})
		case *pgproto3.Describe:
			if result.columns == nil {
				continue
			}
			if m.ObjectType == 'S' {
				server.Send(&pgproto3.ParameterDescription{ParameterOIDs: result.params})
			}
			desc := &pgproto3.RowDescription{}
			for _, oid := range result.columns {
				field := pgproto3.FieldDescription{DataTypeOID: oid}
				if m.ObjectType == 'P' && oid != pgtype.TextOID {
					field.Format = 1
				}
				desc.Fields = append(desc.Fields, field)
			}
			server.Send(desc)
		case *pgproto3.Bind:
			server.Send(&pgproto3.BindComplete{})
		case *pgproto3.Execute:
			for _, row := range result.rows {
				server.Send(&pgproto3.DataRow{Values: row})
			}
			server.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT")})
		case *pgproto3.Sync:
			server.Send(ready)
		default:
			return
		}
	}
}
