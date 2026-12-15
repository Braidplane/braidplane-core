package git

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
)

func TestBranchCursor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source, remote := t.TempDir(), t.TempDir()
	initBareRemote(t, remote)
	seedRemoteRepo(t, ctx, source, remote, map[string]string{"orders.csv": "order_id\n1\n", "other.csv": "key\nx\n"})
	c := &Connector{config: Config{RepoURL: remote, DefaultBranch: "main"}, creds: Credentials{AuthType: AuthTypeHTTPS}}
	limits := types.ExecutionLimits{ReadOnly: true, MaxResultRows: 20, MaxResponseBytes: 2048}
	stmt := json.RawMessage(`{"type":"git","operation":"read","path":"orders.csv","format":"csv"}`)
	read := func(previous string, rows int) string {
		out, err := c.Execute(WithBranchCursor(ctx, previous), stmt, nil, limits)
		require.NoError(t, err)
		require.NoError(t, out.Error())
		file, ok := out.Clone().Git()
		require.True(t, ok)
		require.NotEmpty(t, file.BranchCursor)
		require.Len(t, file.Rows, rows)
		require.Equal(t, rows, file.RowCount)
		public, err := json.Marshal(out)
		require.NoError(t, err)
		require.NotContains(t, string(public), file.BranchCursor)
		return file.BranchCursor
	}
	first := read("", 1)
	require.Equal(t, first, read(first, 0))
	require.NoError(t, os.WriteFile(filepath.Join(source, "orders.csv"), []byte("order_id\n1\n2\n"), 0o600))
	runTestGit(t, ctx, source, "commit", "-am", "next")
	runTestGit(t, ctx, source, "push", remote, "HEAD:main")
	next := read(first, 2)
	require.NotEqual(t, first, next)
	require.Equal(t, next, read(first, 2))
	for _, other := range []string{
		`{"operation":"read","path":"other.csv","format":"csv"}`,
		`{"operation":"read","path":"orders.csv","format":"file"}`,
		`{"operation":"read","path":"orders.csv","format":"csv","branch":"other"}`,
		`{"operation":"write","path":"orders.csv","format":"csv"}`,
	} {
		out, err := c.Execute(WithBranchCursor(ctx, next), json.RawMessage(other), nil, limits)
		require.NoError(t, err)
		require.Error(t, out.Error())
	}
	out, err := c.Execute(sinkbinding.WithSinkExecution(WithBranchCursor(ctx, next)), stmt, nil, limits)
	require.NoError(t, err)
	require.Error(t, out.Error())
	require.NoError(t, os.Remove(filepath.Join(source, "orders.csv")))
	runTestGit(t, ctx, source, "commit", "-am", "remove selected file")
	runTestGit(t, ctx, source, "push", remote, "HEAD:main")
	out, err = c.Execute(WithBranchCursor(ctx, next), stmt, nil, limits)
	require.NoError(t, err)
	require.Error(t, out.Error())
}
