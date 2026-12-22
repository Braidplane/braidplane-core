package main

import (
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
)

func isolateOperatorConfig(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	require.NoError(t, os.WriteFile("config.toml", nil, 0o600))
	t.Setenv("CONFIG_PATH", "")
	// The backend accepts environment overrides even for an explicit config file.
	var clearOverrides func(reflect.Type)
	clearOverrides = func(typ reflect.Type) {
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			if key := field.Tag.Get("env"); key != "" {
				t.Setenv(key, "")
			}
			if field.Type.Kind() == reflect.Struct {
				clearOverrides(field.Type)
			}
		}
	}
	clearOverrides(reflect.TypeFor[backendconfig.Config]())
	// pgx also reads connection policy directly from the process environment.
	for _, key := range []string{
		"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGPASSFILE",
		"PGAPPNAME", "PGCONNECT_TIMEOUT", "PGSSLMODE", "PGSSLKEY", "PGSSLCERT",
		"PGSSLSNI", "PGSSLROOTCERT", "PGSSLPASSWORD", "PGSSLNEGOTIATION",
		"PGTARGETSESSIONATTRS", "PGSERVICE", "PGSERVICEFILE", "PGTZ", "PGOPTIONS",
		"PGMINPROTOCOLVERSION", "PGMAXPROTOCOLVERSION", "PGCHANNELBINDING", "PGREQUIREAUTH",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("DB_HOST", "127.0.0.1")
	t.Setenv("DB_PORT", "0")
	t.Setenv("DB_PASSWORD", "synthetic-db-value")
	t.Setenv("DB_MIN_CONNS", "0")
	t.Setenv("DB_MAX_CONNS", "1")
	t.Setenv("DB_SSL_MODE", "disable")
	t.Setenv("ENCRYPTION_KEY_HEX", strings.Repeat("42", 32))
}

type operatorStep struct {
	name   string
	params int
	row    [][]byte
	code   string
	check  func([][]byte)
}

// The CLI constructs its own pool. Accept one loopback connection and require
// the exact SQLC operations and transaction outcome in order.
func expectOperatorSQL(t *testing.T, steps ...operatorStep) {
	t.Helper()
	// pgx requests binary results for typed columns and text for strings.
	types := pgtype.NewMap()
	for _, step := range steps {
		for i, raw := range step.row {
			oid := operatorColumnType(step.name, i)
			if raw == nil || oid == pgtype.TextOID {
				continue
			}
			typ, ok := types.TypeForOID(oid)
			require.True(t, ok)
			value, err := typ.Codec.DecodeValue(types, oid, pgtype.TextFormatCode, raw)
			require.NoError(t, err)
			step.row[i], err = types.Encode(oid, pgtype.BinaryFormatCode, value, nil)
			require.NoError(t, err)
		}
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Setenv("DB_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			t.Error("expected operator database connection")
			return
		}
		defer func() { _ = conn.Close() }()
		_ = listener.Close()
		if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
			t.Error(err)
			return
		}
		server := pgproto3.NewBackend(conn, conn)
		if _, err := server.ReceiveStartupMessage(); err != nil {
			t.Error(err)
			return
		}
		ready := &pgproto3.ReadyForQuery{TxStatus: 'I'}
		server.Send(&pgproto3.AuthenticationOk{})
		server.Send(ready)
		var query string
		prepared := map[string]string{}
		for server.Flush() == nil {
			msg, err := server.Receive()
			if err != nil {
				break
			}
			var step operatorStep
			if len(steps) > 0 {
				step = steps[0]
			}
			switch m := msg.(type) {
			case *pgproto3.Terminate:
				if len(steps) > 0 {
					t.Errorf("missing SQL operation %s", step.name)
				}
				return
			case *pgproto3.Sync:
				server.Send(ready)
			case *pgproto3.Close:
				server.Send(&pgproto3.CloseComplete{})
			case *pgproto3.Parse:
				query = operatorQueryName(m.Query)
				prepared[m.Name] = query
				server.Send(&pgproto3.ParseComplete{})
			case *pgproto3.Describe:
				if m.ObjectType == 'S' {
					server.Send(&pgproto3.ParameterDescription{ParameterOIDs: make([]uint32, step.params)})
				}
				if step.row == nil {
					server.Send(&pgproto3.NoData{})
					continue
				}
				desc := &pgproto3.RowDescription{}
				for i := range step.row {
					desc.Fields = append(desc.Fields, pgproto3.FieldDescription{DataTypeOID: operatorColumnType(step.name, i), Format: types.FormatCodeForOID(operatorColumnType(step.name, i))})
				}
				server.Send(desc)
			case *pgproto3.Bind:
				query = prepared[m.PreparedStatement]
				if step.check != nil {
					step.check(m.Parameters)
				}
				server.Send(&pgproto3.BindComplete{})
			case *pgproto3.Query, *pgproto3.Execute:
				simple, ok := msg.(*pgproto3.Query)
				if ok {
					// pgx checks idle connections between rekey batches.
					if simple.String == "-- ping" {
						server.Send(&pgproto3.EmptyQueryResponse{})
						server.Send(ready)
						continue
					}
					query = operatorQueryName(simple.String)
				}
				if len(steps) == 0 || query != step.name {
					t.Errorf("got SQL %q, want %q", query, step.name)
					return
				}
				steps = steps[1:]
				if step.code != "" {
					server.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: step.code, Message: "synthetic database failure"})
					if ready.TxStatus == 'T' {
						ready.TxStatus = 'E'
					}
				} else {
					tag := "UPDATE 1"
					switch query {
					case "begin":
						ready.TxStatus = 'T'
						tag = "BEGIN"
					case "commit", "rollback":
						ready.TxStatus = 'I'
						tag = strings.ToUpper(query)
					}
					if len(step.row) > 0 {
						server.Send(&pgproto3.DataRow{Values: step.row})
					}
					server.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
				}
				if ok {
					server.Send(ready)
				}
			default:
				t.Errorf("unexpected postgres message %T", msg)
				return
			}
		}
		t.Error("operator database connection ended unexpectedly")
	}()
	t.Cleanup(func() { _ = listener.Close(); <-done })
}

func operatorQueryName(sql string) string {
	if name, ok := strings.CutPrefix(sql, "-- name: "); ok {
		op, _, _ := strings.Cut(name, " ")
		return op
	}
	return sql
}

func operatorRow(values ...string) [][]byte {
	row := make([][]byte, len(values))
	for i, value := range values {
		row[i] = []byte(value)
	}
	return row
}

// Identify the typed columns in the scripted results.
func operatorColumnType(name string, i int) uint32 {
	switch name {
	case "GetArtifactHandoffActivation", "SetArtifactHandoffActivation":
		return pgtype.BoolOID
	case "LockFTPArtifactQualificationBinding":
		if i < 2 {
			return pgtype.Int8OID
		}
		if i == 2 || i == 6 {
			return pgtype.TimestamptzOID
		}
	case "ListCredentialCiphertexts":
		if i < 2 {
			return pgtype.Int8OID
		}
	case "CountSuperAdmins", "ReplaceCredentialCiphertext":
		return pgtype.Int8OID
	case "FindInstanceAdminUserForUpdate":
		if i == 2 {
			return pgtype.TimestampOID
		}
	case "CreateUser":
		switch i {
		case 0, 22:
			return pgtype.Int8OID
		case 13, 23:
			return pgtype.BoolOID
		case 14, 16, 18, 19, 20:
			return pgtype.TimestampOID
		case 21:
			return pgtype.TimestamptzOID
		}
	}
	return pgtype.TextOID
}
