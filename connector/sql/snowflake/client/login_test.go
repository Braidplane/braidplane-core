package client

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestDriverLoginRejection(t *testing.T) {
	for _, tc := range []struct {
		code string
		want error
	}{
		{"390100", xerror.InvalidCredentials()},
		{"390189", xerror.Unexpected()},
	} {
		t.Run(tc.code, func(t *testing.T) {
			cfg := Config{Account: "test-account", Warehouse: "WH", Database: "DB", Schema: "PUBLIC", ConnectTimeout: 5}
			creds := Credentials{AuthType: AuthTypePassword, Username: "fixture", Password: "synthetic-password"}
			driverConfig, err := newDriverConfig(cfg, creds)
			require.NoError(t, err)
			var attempted bool
			driverConfig.Transporter = snowflakeRoundTripper(func(req *http.Request) (*http.Response, error) {
				response := `{"success":true,"data":{}}`
				if req.URL.Path == "/session/v1/login-request" {
					attempted = true
					var body struct {
						Data map[string]any `json:"data"`
					}
					require.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					require.Equal(t, creds.Username, body.Data["LOGIN_NAME"])
					response = `{"success":false,"code":"` + tc.code + `","message":"provider-secret-canary","data":{}}`
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(response))}, nil
			})
			client, err := openClient(t.Context(), cfg, creds, driverConfig, false, nil, nil)
			require.True(t, attempted)
			require.Nil(t, client)
			require.ErrorIs(t, err, tc.want)
			require.NotContains(t, err.Error(), "provider-secret-canary")
			require.NotContains(t, xerror.PublicDetail(err), "provider-secret-canary")
		})
	}
}
