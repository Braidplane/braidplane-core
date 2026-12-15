package queriessvc

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestQueuedGitLabReport(t *testing.T) {
	raw := []byte(`{"repository":{"id":"42","full_name":"team/project","web_url":"https://gitlab.example.test/team/project","default_branch":"main"}}`)
	q := json.RawMessage(`{"type":"git","operation":"project_report","object_type":"issues","updated_from":"2026-01-01T00:00:00Z","updated_before":"2026-01-02T00:00:00Z"}`)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	valid := ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeGitlab, QueuedSource: &QueuedConnectorSource{JobID: 42, SavedConfigDigest: jsonPayloadVersion(raw), GitLab: &datasourcessvc.GitLabFileRead{AccountID: "21"}}, Limits: types.ExecutionLimits{ReadOnly: true}, ConfigJSON: raw, StatementJSON: q}
	require.False(t, DirectOperationIsReadOnly(model.DataSourceTypeGit, q))
	require.False(t, DirectOperationIsReadOnly(model.DataSourceTypeGithub, q))
	require.True(t, DirectOperationIsReadOnly(model.DataSourceTypeGitlab, q))
	_, config, err := valid.BindQueuedManagedGit(ctx)
	require.NoError(t, err)
	var got git.Config
	require.NoError(t, json.Unmarshal(config, &got))
	require.Equal(t, "https://gitlab.example.test/team/project.git", got.RepoURL)
	_, _, err = valid.BindQueuedManagedGit(t.Context())
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	for _, modify := range []func(*ConnectorExecutionRequest){
		func(r *ConnectorExecutionRequest) { r.Limits.ReadOnly = false },
		func(r *ConnectorExecutionRequest) { r.QueuedSource = nil },
		func(r *ConnectorExecutionRequest) { r.GitBranchCursor = new(string) },
		func(r *ConnectorExecutionRequest) { r.DelegatedQuery = &DelegatedSavedQuery{} },
		func(r *ConnectorExecutionRequest) { r.SinkExecution = true },
		func(r *ConnectorExecutionRequest) { r.ConfigJSON = append([]byte(" "), raw...) },
		func(r *ConnectorExecutionRequest) {
			r.ConfigJSON = append([]byte(`{"base_path":"team",`), raw[1:]...)
			r.QueuedSource.SavedConfigDigest = jsonPayloadVersion(r.ConfigJSON)
		},
	} {
		req := valid
		pin := *valid.QueuedSource
		req.QueuedSource = &pin
		modify(&req)
		_, _, err = req.BindQueuedManagedGit(ctx)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	}
}
