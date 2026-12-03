package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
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

const (
	schemaFixtureHost = "synthetic-account.snowflakecomputing.com"
	schemaFixtureID   = "9a966c2e-2cbe-46d8-9d6f-36ce5ec786a5"
	schemaFixturePoll = "/queries/" + schemaFixtureID + "/result"
	schemaFixtureRows = `{"success":true,"data":{"queryId":"` + schemaFixtureID + `","rowtype":[{"name":"TABLE_SCHEMA","type":"text"},{"name":"TABLE_NAME","type":"text"},{"name":"COLUMN_NAME","type":"text"},{"name":"DATA_TYPE","type":"text"},{"name":"IS_NULLABLE","type":"text"}],"rowset":[["PUBLIC","ORDERS","ID","NUMBER","NO"]],"total":1}}`
)

func TestDelegatedSchemaGuardsDriverRequestsAndCertificateStatus(t *testing.T) {
	t.Setenv("SF_DISABLE_OCSP_CHECKS", "true")
	for _, tc := range []struct {
		name         string
		certStatus   int
		denyAtStart  bool
		revokeDuring bool
		poll         bool
		renew        bool
		cancelQuery  bool
		redirect     bool
		workload     bool
		invalid      string
		wantLogins   int32
		wantQueries  int32
		wantPolls    int32
		wantRenewals int32
		wantAborts   int32
	}{
		{name: "allowed", certStatus: ocsp.Good, wantLogins: 1, wantQueries: 1},
		{name: "allowed workload identity", certStatus: ocsp.Good, workload: true, wantLogins: 1, wantQueries: 1},
		{name: "allowed polling", certStatus: ocsp.Good, poll: true, wantLogins: 1, wantQueries: 1, wantPolls: 1},
		{name: "allowed session renewal", certStatus: ocsp.Good, renew: true, wantLogins: 1, wantQueries: 2, wantRenewals: 1},
		{name: "allowed detached abort", certStatus: ocsp.Good, cancelQuery: true, wantLogins: 1, wantQueries: 1, wantAborts: 1},
		{name: "already denied", certStatus: ocsp.Good, denyAtStart: true},
		{name: "revoked during catalog response", certStatus: ocsp.Good, revokeDuring: true, wantLogins: 1, wantQueries: 1},
		{name: "revoked before poll", certStatus: ocsp.Good, poll: true, revokeDuring: true, wantLogins: 1, wantQueries: 1},
		{name: "revoked before session renewal", certStatus: ocsp.Good, renew: true, revokeDuring: true, wantLogins: 1, wantQueries: 1},
		{name: "revoked before detached abort", certStatus: ocsp.Good, cancelQuery: true, revokeDuring: true, wantLogins: 1, wantQueries: 1},
		{name: "reject loopback redirect", certStatus: ocsp.Good, redirect: true, wantLogins: 1, wantQueries: 1},
		{name: "reject switched database", certStatus: ocsp.Good, invalid: "database", wantLogins: 1},
		{name: "reject substituted poll", certStatus: ocsp.Good, invalid: "poll", wantLogins: 1, wantQueries: 1},
		{name: "reject incomplete inline row count", certStatus: ocsp.Good, invalid: "partial", wantLogins: 1, wantQueries: 1},
		{name: "reject result chunks", certStatus: ocsp.Good, invalid: "chunk", wantLogins: 1, wantQueries: 1},
		{name: "revoked certificate", certStatus: ocsp.Revoked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var denied atomic.Bool
			denied.Store(tc.denyAtStart)
			var logins, queries, polls, renewals, aborts, cache, foreignCalls, closeCalls atomic.Int32
			var submittedID atomic.Value
			jwt := "eyJhbGciOiJSUzI1NiJ9." + base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://issuer.test","sub":"spiffe://issuer.test/customer"}`)) + ".eA"
			refusal := xerror.Forbidden(xerror.DataSource).Detail("synthetic grant expired")
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if denied.Load() {
					return refusal
				}
				return nil
			})
			callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			cert, roots, status := schemaFixtureCertificate(t, tc.certStatus)
			foreign := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { foreignCalls.Add(1) }))
			t.Cleanup(foreign.Close)
			provider := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				assert.Equal(t, schemaFixtureHost+":443", req.Host)
				assert.Empty(t, req.Header.Get("Proxy-Authorization"))
				w.Header().Set("Content-Type", "application/json")
				switch req.URL.Path {
				case "/session/v1/login-request":
					logins.Add(1)
					var body struct {
						Data map[string]any `json:"data"`
					}
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					assert.Equal(t, "DB", req.URL.Query().Get("databaseName"))
					assert.Equal(t, "PUBLIC", req.URL.Query().Get("schemaName"))
					assert.Equal(t, "WH", req.URL.Query().Get("warehouse"))
					params, _ := body.Data["SESSION_PARAMETERS"].(map[string]any)
					assert.Equal(t, "JSON", params["GO_QUERY_RESULT_FORMAT"])
					if tc.workload {
						assert.Equal(t, jwt, body.Data["TOKEN"])
						assert.NotContains(t, body.Data, "PASSWORD")
					} else {
						assert.Equal(t, "synthetic-user", body.Data["LOGIN_NAME"])
						assert.Equal(t, "synthetic-password", body.Data["PASSWORD"])
					}
					database := "DB"
					if tc.invalid == "database" {
						database = "SUBSTITUTED"
					}
					_, _ = fmt.Fprintf(w, `{"success":true,"data":{"token":"fixture-session","masterToken":"fixture-master","sessionInfo":{"databaseName":%q,"schemaName":"PUBLIC","warehouseName":"WH"}}}`, database)
				case "/queries/v1/query-request":
					queryNumber := queries.Add(1)
					submittedID.Store(req.URL.Query().Get("requestId"))
					var body struct {
						SQL      string                            `json:"sqlText"`
						Bindings map[string]struct{ Value string } `json:"bindings"`
					}
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					assert.Equal(t, delegatedListColumnsQuery, body.SQL)
					assert.Equal(t, `"DB".INFORMATION_SCHEMA.COLUMNS`, body.Bindings["1"].Value)
					assert.Equal(t, "PUBLIC", body.Bindings["2"].Value)
					if tc.revokeDuring {
						denied.Store(true)
					}
					switch {
					case tc.cancelQuery:
						cancel()
						<-req.Context().Done()
					case tc.renew && queryNumber == 1:
						_, _ = fmt.Fprint(w, `{"success":false,"code":"390112","data":{}}`)
					case tc.poll:
						_, _ = fmt.Fprintf(w, `{"success":true,"code":"333333","data":{"queryId":%q,"getResultUrl":%q}}`, schemaFixtureID, schemaFixturePoll)
					case tc.redirect:
						http.Redirect(w, req, foreign.URL, http.StatusTemporaryRedirect)
					case tc.invalid == "poll":
						_, _ = fmt.Fprintf(w, `{"success":true,"code":"333333","data":{"queryId":%q,"getResultUrl":"/queries/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa/result"}}`, schemaFixtureID)
					case tc.invalid == "partial":
						_, _ = fmt.Fprint(w, strings.Replace(schemaFixtureRows, `"total":1`, `"total":2`, 1))
					case tc.invalid == "chunk":
						_, _ = fmt.Fprint(w, strings.Replace(schemaFixtureRows, `"total":1`, fmt.Sprintf(`"total":1,"chunks":[{"url":%q,"rowCount":1}]`, foreign.URL), 1))
					default:
						_, _ = fmt.Fprint(w, schemaFixtureRows)
					}
				case schemaFixturePoll:
					polls.Add(1)
					_, _ = fmt.Fprint(w, schemaFixtureRows)
				case "/session/token-request":
					renewals.Add(1)
					assert.Contains(t, req.Header.Get("Authorization"), "fixture-master")
					_, _ = fmt.Fprint(w, `{"success":true,"data":{"sessionToken":"fixture-renewed","masterToken":"fixture-new-master"}}`)
				case "/queries/v1/abort-request":
					aborts.Add(1)
					var body struct{ RequestID string }
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					assert.Equal(t, submittedID.Load(), body.RequestID)
					_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
				case "/session":
					closeCalls.Add(1)
					_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
				default:
					_, _ = fmt.Fprint(w, `{"success":true,"data":{}}`)
				}
			}))
			provider.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
			provider.StartTLS()
			t.Cleanup(provider.Close)
			statusServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				cache.Add(1)
				assert.Equal(t, statusCacheHost, req.Host)
				assert.Equal(t, statusCachePath, req.URL.Path)
				assert.Empty(t, req.Header.Get("Proxy-Authorization"))
				assert.Empty(t, req.Header.Get("Authorization"))
				_, _ = w.Write(status)
			}))
			t.Cleanup(statusServer.Close)
			dial := func(ctx context.Context, network, address string) (net.Conn, error) {
				var dialer net.Dialer
				switch address {
				case schemaFixtureHost + ":443":
					return dialer.DialContext(ctx, network, provider.Listener.Addr().String())
				case statusCacheHost + ":80":
					return dialer.DialContext(ctx, network, statusServer.Listener.Addr().String())
				default:
					t.Errorf("unexpected provider dial %q", address)
					return nil, net.ErrClosed
				}
			}
			config := Config{Account: "synthetic-account", Warehouse: "WH", Database: "DB", Schema: "PUBLIC", ConnectTimeout: 1}
			credentials := Credentials{AuthType: AuthTypePassword, Username: "synthetic-user", Password: "synthetic-password"}
			if tc.workload {
				credentials = Credentials{AuthType: AuthTypeWorkloadIdentity}
				config.WIFTokenSource = func(context.Context) (string, error) { return jwt, nil }
			}
			driverConfig, err := newDriverConfig(config, credentials)
			require.NoError(t, err)
			client, err := openClient(ctx, config, credentials, driverConfig, true, dial, roots)
			if tc.denyAtStart {
				require.ErrorIs(t, err, refusal)
			} else {
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, client.Close()) })
				_, err := client.Execute(ctx, "SELECT 1", nil, true, nil)
				require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
				columns, err := client.ListColumns(callCtx)
				switch {
				case tc.revokeDuring && !tc.cancelQuery:
					require.ErrorIs(t, err, refusal)
					require.Nil(t, columns)
				case tc.certStatus == ocsp.Revoked || tc.redirect || tc.invalid != "":
					require.Error(t, err)
					require.Nil(t, columns)
				case tc.cancelQuery:
					require.Error(t, err)
					require.Nil(t, columns)
					if !tc.revokeDuring {
						require.Eventually(t, func() bool { return aborts.Load() == 1 }, time.Second, time.Millisecond)
					}
				default:
					require.NoError(t, err)
					require.Equal(t, []Column{{Schema: "PUBLIC", Table: "ORDERS", Name: "ID", DataType: "NUMBER", IsNullable: "NO"}}, columns)
				}
				require.NoError(t, client.Close())
			}
			require.Equal(t, tc.wantLogins, logins.Load())
			require.Equal(t, tc.wantQueries, queries.Load())
			require.Equal(t, tc.wantPolls, polls.Load())
			require.Equal(t, tc.wantRenewals, renewals.Load())
			require.Equal(t, tc.wantAborts, aborts.Load())
			if tc.denyAtStart || tc.revokeDuring || tc.certStatus != ocsp.Good || tc.redirect || tc.invalid != "" {
				require.Zero(t, closeCalls.Load())
			} else {
				require.EqualValues(t, 1, closeCalls.Load())
			}
			require.Zero(t, foreignCalls.Load())
			if tc.denyAtStart {
				require.Zero(t, cache.Load())
			} else {
				require.Positive(t, cache.Load())
			}
		})
	}
}

func schemaFixtureCertificate(t *testing.T, status int) (tls.Certificate, *x509.CertPool, []byte) {
	t.Helper()
	now := time.Now()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Synthetic Schema Root"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	require.NoError(t, err)
	root, err = x509.ParseCertificate(rootDER)
	require.NoError(t, err)
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: serial, DNSNames: []string{schemaFixtureHost},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, key)
	require.NoError(t, err)
	leaf, err = x509.ParseCertificate(leafDER)
	require.NoError(t, err)
	requestDER, err := ocsp.CreateRequest(leaf, root, nil)
	require.NoError(t, err)
	var request struct {
		TBS struct {
			Requests []struct{ CertID asn1.RawValue }
		}
	}
	_, err = asn1.Unmarshal(requestDER, &request)
	require.NoError(t, err)
	require.Len(t, request.TBS.Requests, 1)
	response, err := ocsp.CreateResponse(root, root, ocsp.Response{
		Status: status, SerialNumber: serial, ThisUpdate: now.Add(-time.Minute), NextUpdate: now.Add(time.Hour), RevokedAt: now.Add(-time.Minute),
	}, key)
	require.NoError(t, err)
	cache, err := json.Marshal(map[string][]any{
		base64.StdEncoding.EncodeToString(request.TBS.Requests[0].CertID.FullBytes): {now.Unix(), base64.StdEncoding.EncodeToString(response)},
	})
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(root)
	return tls.Certificate{Certificate: [][]byte{leafDER, rootDER}, PrivateKey: leafKey}, roots, cache
}
