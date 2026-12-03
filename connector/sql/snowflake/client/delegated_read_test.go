package client

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ocsp"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const savedFixtureConfig = `{"account":"synthetic-account","database":"DB","schema":"PUBLIC","warehouse":"WH","role":"READER","connect_timeout":1}`

func TestDelegatedSavedReadRechecksTableAndProviderRequests(t *testing.T) {
	for _, tc := range []struct {
		name, change       string
		refs, reads, polls int32
	}{
		{name: "allowed", refs: 1, reads: 1, polls: 1},
		{name: "new statement rejected", change: "statement"},
		{name: "unqualified table", change: "metadata", refs: 1},
		{name: "reference type rejected", change: "type", refs: 1},
		{name: "revoked after reference", change: "after reference", refs: 1},
		{name: "revoked before poll", change: "before poll", refs: 1, reads: 1},
		{name: "revoked during final reply", change: "final reply", refs: 1, reads: 1, polls: 1},
		{name: "incomplete result", change: "partial", refs: 1, reads: 1, polls: 1},
		{name: "external result chunk rejected", change: "external", refs: 1, reads: 1, polls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var revoked atomic.Bool
			var logins, refs, reads, polls atomic.Int32
			refusal := xerror.Forbidden(xerror.DataSource).Detail("synthetic Snowflake saved grant expired")
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if revoked.Load() {
					return refusal
				}
				return nil
			})
			ctx = WithSavedRead(ctx, SavedRead{
				Account: "synthetic-account", Database: "DB", Schema: "PUBLIC", Table: "ORDERS",
				Original:    "SELECT ID FROM DB.PUBLIC.ORDERS WHERE ID >= ? ORDER BY ID LIMIT 2",
				Referencing: "SELECT ID FROM IDENTIFIER(?) WHERE ID >= ? ORDER BY ID LIMIT 2",
			})
			cert, roots, status := schemaFixtureCertificate(t, ocsp.Good)
			provider := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				assert.Equal(t, schemaFixtureHost+":443", req.Host)
				w.Header().Set("Content-Type", "application/json")
				switch req.URL.Path {
				case "/session/v1/login-request":
					logins.Add(1)
					assert.Equal(t, "READER", req.URL.Query().Get("roleName"))
					_, _ = fmt.Fprint(w, `{"success":true,"data":{"token":"saved-fixture-token","masterToken":"saved-fixture-master","sessionInfo":{"databaseName":"DB","schemaName":"PUBLIC","warehouseName":"WH","roleName":"READER"}}}`)
				case "/queries/v1/query-request":
					assert.Contains(t, req.Header.Get("Authorization"), "saved-fixture-token")
					var body struct {
						SQL      string                            `json:"sqlText"`
						Bindings map[string]struct{ Value string } `json:"bindings"`
					}
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					if body.SQL == savedTableReferenceSQL {
						refs.Add(1)
						assert.Equal(t, `"DB"."PUBLIC"."ORDERS"`, body.Bindings["1"].Value)
						assert.Equal(t, `"DB".INFORMATION_SCHEMA.TABLES`, body.Bindings["2"].Value)
						assert.Equal(t, "DB", body.Bindings["3"].Value)
						assert.Equal(t, "PUBLIC", body.Bindings["4"].Value)
						assert.Equal(t, "ORDERS", body.Bindings["5"].Value)
						switch tc.change {
						case "metadata":
							_, _ = fmt.Fprint(w, `{"success":true,"data":{"rowtype":[{"name":"REFERENCE","type":"text"}],"rowset":[],"total":0}}`)
							return
						case "type":
							_, _ = fmt.Fprint(w, `{"success":false,"code":"505028","message":"synthetic type mismatch"}`)
							return
						case "after reference":
							revoked.Store(true)
						}
						_, _ = fmt.Fprint(w, `{"success":true,"data":{"rowtype":[{"name":"REFERENCE","type":"text"}],"rowset":[["fixture-session-reference"]],"total":1}}`)
						return
					}
					reads.Add(1)
					assert.Equal(t, "SELECT ID FROM IDENTIFIER(?) WHERE ID >= ? ORDER BY ID LIMIT 2", body.SQL)
					assert.Equal(t, "fixture-session-reference", body.Bindings["1"].Value)
					assert.Equal(t, "7", body.Bindings["2"].Value)
					if tc.change == "before poll" {
						revoked.Store(true)
					}
					_, _ = fmt.Fprintf(w, `{"success":true,"code":"333333","data":{"queryId":%q,"getResultUrl":%q}}`, schemaFixtureID, schemaFixturePoll)
				case schemaFixturePoll:
					polls.Add(1)
					if tc.change == "final reply" {
						revoked.Store(true)
					}
					reply := `{"success":true,"data":{"queryId":"` + schemaFixtureID + `","rowtype":[{"name":"ID","type":"text"}],"rowset":[["saved-fixture-row"]],"total":1}}`
					if tc.change == "partial" {
						reply = strings.Replace(reply, `"total":1`, `"total":2`, 1)
					}
					if tc.change == "external" {
						reply = strings.Replace(reply, `"total":1`, `"total":1,"chunks":[{"url":"https://chunk.example.test/part","rowCount":1}]`, 1)
					}
					_, _ = fmt.Fprint(w, reply)
				default:
					_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
				}
			}))
			provider.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
			provider.StartTLS()
			t.Cleanup(provider.Close)
			cache := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				assert.Empty(t, req.Header.Get("Authorization"))
				_, _ = w.Write(status)
			}))
			t.Cleanup(cache.Close)
			var dialer net.Dialer
			dial := func(ctx context.Context, network, address string) (net.Conn, error) {
				switch address {
				case schemaFixtureHost + ":443":
					return dialer.DialContext(ctx, network, provider.Listener.Addr().String())
				case statusCacheHost + ":80":
					return dialer.DialContext(ctx, network, cache.Listener.Addr().String())
				default:
					t.Errorf("unexpected Snowflake dial %q", address)
					return nil, net.ErrClosed
				}
			}
			var config Config
			require.NoError(t, json.Unmarshal([]byte(savedFixtureConfig), &config))
			credentials := Credentials{AuthType: AuthTypePassword, Username: "saved-fixture", Password: "saved-fixture-password"}
			driverConfig, err := newDriverConfig(config, credentials)
			require.NoError(t, err)
			client, err := openClient(ctx, config, credentials, driverConfig, true, dial, roots)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			_, err = client.ListColumns(ctx)
			require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
			statement := "SELECT ID FROM DB.PUBLIC.ORDERS WHERE ID >= ? ORDER BY ID LIMIT 2"
			if tc.change == "statement" {
				statement = "SELECT ID FROM DB.PUBLIC.SUBSTITUTED WHERE ID >= ? ORDER BY ID LIMIT 2"
			}
			readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			got, err := client.Execute(readCtx, statement, []any{int64(7)}, true, func(rows *sql.Rows) (Result, error) {
				var result Result
				for rows.Next() {
					var id string
					if err := rows.Scan(&id); err != nil {
						return Result{}, err
					}
					result.Rows = append(result.Rows, map[string]any{"ID": id})
				}
				return result, rows.Err()
			})
			switch tc.change {
			case "":
				require.NoError(t, err)
				require.Equal(t, []map[string]any{{"ID": "saved-fixture-row"}}, got.Rows)
			case "after reference", "before poll", "final reply":
				require.ErrorIs(t, err, refusal)
				require.Empty(t, got.Rows)
			default:
				require.Error(t, err)
				require.Empty(t, got.Rows)
			}
			require.Equal(t, tc.refs, refs.Load())
			require.Equal(t, tc.reads, reads.Load())
			require.Equal(t, tc.polls, polls.Load())
			if tc.change == "statement" {
				require.Zero(t, logins.Load())
			} else {
				require.EqualValues(t, 1, logins.Load())
			}
			require.NoError(t, client.Close())
		})
	}
}
