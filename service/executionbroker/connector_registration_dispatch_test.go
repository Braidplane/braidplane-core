package executionbroker

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestRegisteredSourceOnlyAcceptsDeclaredReadOperations(t *testing.T) {
	id := model.DataSourceType("warehouse/orders")
	registry, err := connector.NewRegistry([]string{id.String(), "postgres"}, nil, connector.Registration{
		ID: id, Name: "Orders",
		Token:      []connector.Field{{Key: "token", Label: "Token", Type: connector.FieldString, Required: true}},
		Operations: []connector.ReadOperation{{Key: "list", Label: "List", Columns: []connector.Field{{Key: "id", Label: "ID", Type: connector.FieldInteger}}}},
		New: func(context.Context, json.RawMessage, json.RawMessage) (connector.ReadAdapter, error) {
			t.Fatal("validation opened the adapter")
			return nil, xerror.Unexpected()
		},
	})
	require.NoError(t, err)
	b := &Broker{registry: registry}
	r := queriessvc.ConnectorExecutionRequest{DataSourceType: id, Limits: types.ExecutionLimits{ReadOnly: true}, StatementJSON: json.RawMessage(`{"type":"registered","operation":"list","fields":{}}`)}
	require.NoError(t, b.checkConnectorExecution(r))
	r.SinkExecution = true
	require.ErrorIs(t, b.checkConnectorExecution(r), xerror.SourceQueryInvalid())
	r.SinkExecution = false
	r.StatementJSON = json.RawMessage(`{"type":"registered","operation":"delete","fields":{}}`)
	require.ErrorIs(t, b.checkConnectorExecution(r), xerror.ValidationFailed())
	r.DataSourceType = model.DataSourceTypePostgres
	r.StatementJSON = json.RawMessage(`{"query":"SELECT 1"}`)
	require.NoError(t, b.checkConnectorExecution(r))
}

func TestQueuedGitAuthSelectsEnabledConnector(t *testing.T) {
	registry, err := connector.NewRegistry([]string{"gitlab"}, nil)
	require.NoError(t, err)
	b := &Broker{registry: registry}
	require.NoError(t, b.checkQueuedGitConnector(kindGitBranchList, []byte(`{"auth":{"data_source_type":"gitlab"}}`)))
	require.ErrorIs(t, b.checkQueuedGitConnector(kindGitBranchList, []byte(`{"auth":{"data_source_type":"github"}}`)), connector.ErrConnectorUnavailable)
	var syntax *json.SyntaxError
	require.ErrorAs(t, b.checkQueuedGitConnector(kindGitBranchList, []byte("{")), &syntax)
}

func TestDisabledArtifactConnectorRefusesSubmissionAndWorkerRead(t *testing.T) {
	registry, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	repo := &fakeRequestRepo{}
	b := &Broker{registry: registry, repo: repo}
	r := pinnedOrdersArtifact(t, ordersCSVRead)
	rows, err := b.ReadFTPArtifact(t.Context(), r)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	require.Nil(t, rows)
	require.Zero(t, repo.created)
	payload, err := json.Marshal(r)
	require.NoError(t, err)
	out, ok := b.processFTPArtifact(t.Context(), requestrepo.Request{OrganizationSlug: "acme", Kind: kindFTPArtifactRead}, payload)
	require.False(t, ok)
	require.Equal(t, connectorUnavailableCode, out.ErrorCode)
	require.Nil(t, out.FTPArtifact)
	require.Zero(t, repo.dispatchCalls)
}
