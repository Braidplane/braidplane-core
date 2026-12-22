package server

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/reqctx"
)

// The frontend opens its own pool. Accept one connection for pings and
// session reads and require an orderly close before process exit.
func frontendSessionDatabase(t *testing.T, expectSession bool) int {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		_ = listener.Close()
		if err == nil {
			defer func() { _ = conn.Close() }()
			if err = conn.SetDeadline(time.Now().Add(15 * time.Second)); err == nil {
				err = serveSessionSchema(conn, expectSession)
			}
		}
		done <- err
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Error("frontend did not release its session connection")
		}
	})
	return listener.Addr().(*net.TCPAddr).Port
}

func serveSessionSchema(conn net.Conn, expectSession bool) error {
	server := pgproto3.NewBackend(conn, conn)
	if _, err := server.ReceiveStartupMessage(); err != nil {
		return err
	}
	ready := &pgproto3.ReadyForQuery{TxStatus: 'I'}
	server.Send(&pgproto3.AuthenticationOk{})
	server.Send(ready)
	var columns, params []uint32
	var sessionRead, expiryRead bool
	var rows [][][]byte
	for {
		if err := server.Flush(); err != nil {
			return err
		}
		msg, err := server.Receive()
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case *pgproto3.Terminate:
			if expectSession && (!sessionRead || !expiryRead) {
				return fmt.Errorf("session expiry was never checked")
			}
			return nil
		case *pgproto3.Query:
			if m.String != "-- ping" {
				return fmt.Errorf("unexpected query %q", m.String)
			}
			server.Send(&pgproto3.EmptyQueryResponse{})
			server.Send(ready)
		case *pgproto3.Parse:
			params = nil
			switch {
			case strings.Contains(m.Query, "information_schema.tables"):
				columns = []uint32{pgtype.Int8OID}
				rows = [][][]byte{{binary.BigEndian.AppendUint64(nil, 1)}}
			case strings.Contains(m.Query, "information_schema.columns"):
				columns = []uint32{pgtype.TextOID, pgtype.TextOID}
				rows = [][][]byte{{[]byte("k"), []byte("character varying")}, {[]byte("v"), []byte("bytea")}, {[]byte("e"), []byte("bigint")}}
			case m.Query == "SELECT v, e FROM user_sessions WHERE k=$1;":
				var data bytes.Buffer
				if err := gob.NewEncoder(&data).Encode(map[any]any{reqctx.SessionUserKey: "fixture-user"}); err != nil {
					return err
				}
				params = []uint32{pgtype.TextOID}
				columns = []uint32{pgtype.ByteaOID, pgtype.Int8OID}
				rows = [][][]byte{{data.Bytes(), make([]byte, 8)}}
				sessionRead = true
			case m.Query == `SELECT e FROM "user_sessions" WHERE k = $1`:
				// The browser session disappeared between loading it and checking expiry.
				params = []uint32{pgtype.TextOID}
				columns = []uint32{pgtype.Int8OID}
				rows = nil
				expiryRead = true
			default:
				return fmt.Errorf("unexpected session query %q", m.Query)
			}
			server.Send(&pgproto3.ParseComplete{})
		case *pgproto3.Describe:
			if m.ObjectType == 'S' {
				server.Send(&pgproto3.ParameterDescription{ParameterOIDs: params})
			}
			desc := &pgproto3.RowDescription{}
			for _, oid := range columns {
				field := pgproto3.FieldDescription{DataTypeOID: oid}
				if m.ObjectType == 'P' && oid != pgtype.TextOID {
					field.Format = 1
				}
				desc.Fields = append(desc.Fields, field)
			}
			server.Send(desc)
		case *pgproto3.Bind:
			if len(params) > 0 && (len(m.Parameters) != 1 || string(m.Parameters[0]) != "synthetic-session") {
				return fmt.Errorf("unexpected session lookup key")
			}
			server.Send(&pgproto3.BindComplete{})
		case *pgproto3.Execute:
			for _, row := range rows {
				server.Send(&pgproto3.DataRow{Values: row})
			}
			server.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT")})
		case *pgproto3.Sync:
			server.Send(ready)
		default:
			return fmt.Errorf("unexpected session message %T", msg)
		}
	}
}
