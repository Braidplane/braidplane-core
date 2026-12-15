package git

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGitLabProjectReport(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
		assert.Equal(t, http.MethodGet, r.Method)
		switch r.URL.Path {
		case "/prefix/api/v4/projects/42/issues":
			_, _ = io.WriteString(w, `[{"project_id":42,"iid":9007199254740993,"confidential":false,"state":"opened","description":"private","updated_at":"2026-01-01T00:00:00.123Z"}]`)
		case "/prefix/api/v4/projects/42/merge_requests":
			_, _ = io.WriteString(w, "[]")
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	repo := ProviderRepository{ID: "42", FullName: "team/sub/repo", WebURL: server.URL + "/prefix/team/sub/repo"}
	c := Connector{config: Config{RepoURL: repo.WebURL + ".git", AllowPrivateHosts: true}, creds: Credentials{AuthType: AuthTypeHTTPS, Username: "oauth2", Token: "synthetic"}}
	plain := transportsecurity.WithPlaintext(t.Context())
	ctx := WithGitLabReport(providercall.WithCheck(plain, func(context.Context) error { return nil }), repo)
	limits := types.ExecutionLimits{ReadOnly: true, MaxResultRows: 2, MaxResponseBytes: 2048}
	const statement = `{"operation":"project_report","type":"git","object_type":"issues","updated_from":"2026-01-01T00:00:00Z","updated_before":"2026-01-01T01:00:00Z"}`
	query := json.RawMessage(statement)
	require.True(t, IsGitLabReport(query))
	out, err := c.Execute(ctx, query, nil, limits)
	require.NoError(t, err)
	rows, ok := out.ObjectRows()
	require.True(t, ok)
	require.Equal(t, []map[string]any{{"project_id": "42", "iid": "9007199254740993", "state": "opened", "updated_at": "2026-01-01T00:00:00.123Z"}}, rows.Rows)
	out, err = c.Execute(ctx, json.RawMessage(strings.Replace(statement, "issues", "merge_requests", 1)), nil, limits)
	require.NoError(t, err)
	rows, ok = out.ObjectRows()
	require.True(t, ok)
	require.NotNil(t, rows.Rows)
	require.Empty(t, rows.Rows)
	_, err = c.Execute(ctx, query, nil, types.ExecutionLimits{ReadOnly: true, MaxResponseBytes: 1})
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.EqualValues(t, 3, calls.Load())
	for _, raw := range []string{
		strings.Replace(statement, `"type":"git"`, `"project_id":"43"`, 1),
		strings.Replace(statement, "issues", "files", 1),
		strings.Replace(statement, "01:00:00", "00:00:00", 1),
		strings.Replace(statement, "01:00:00", "01:00:00.1", 1),
	} {
		require.False(t, IsGitLabReport(json.RawMessage(raw)))
		_, err = c.Execute(ctx, json.RawMessage(raw), nil, limits)
		require.Error(t, err)
	}
	_, err = c.Execute(WithGitLabReport(plain, repo), query, nil, limits)
	require.Error(t, err)
	_, err = c.Execute(sinkbinding.WithSinkExecution(ctx), query, nil, limits)
	require.Error(t, err)
	_, err = c.Execute(ctx, query, nil, types.ExecutionLimits{})
	require.Error(t, err)
	c.config.BasePath = "restricted"
	_, err = c.Execute(ctx, query, nil, limits)
	require.Error(t, err)
	c.config.BasePath = ""
	c.config.RepoURL = server.URL + "/other.git"
	_, err = c.Execute(ctx, query, nil, limits)
	require.Error(t, err)
	require.EqualValues(t, 3, calls.Load())
}
