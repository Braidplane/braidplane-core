package queriessvc

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repoq "github.com/Braidplane/braidplane-core/postgres/queries"
)

func TestQueryOutputBoundaryContractConversion(t *testing.T) {
	t.Parallel()
	broken := json.RawMessage(`{"name":`)
	for name, q := range map[string]*repoq.Query{
		"output schema":    {OutputContract: broken},
		"input reference":  {ExpectedInputContractRef: broken},
		"output reference": {OutputContractRef: broken},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := toQuery(q, []*repoq.QueryParameter{{Name: "region", DataType: "text"}})
			require.Error(t, err)
			require.Nil(t, out)
		})
	}
}

func TestQueryOutputBoundaryAtomicParameterConversion(t *testing.T) {
	t.Parallel()
	first := &QueryParameter{Name: "region", DataType: ParameterDataTypeText, IsRequired: true}
	params := []*QueryParameter{first, {Name: "limit", Slug: "invalid slug", DataType: ParameterDataTypeInteger}}
	create, err := toRepoCreateParams("warehouse", &CreateParams{Parameters: params})
	require.Error(t, err)
	require.Nil(t, create)
	update, err := toRepoUpdateParams(&UpdateParams{Parameters: params})
	require.Error(t, err)
	require.Nil(t, update)
	update, err = toRepoUpdateParams(&UpdateParams{Parameters: params[:1]})
	require.NoError(t, err)
	require.Equal(t, []*repoq.QueryParameterParams{{Name: "region", Slug: "region", DataType: "text", IsRequired: true}}, update.Parameters)
	require.Empty(t, first.Slug)
}

func TestQueryOutputBoundaryTypedFilters(t *testing.T) {
	t.Parallel()
	filters := []string{"count", "active", "day"}
	declared := []*QueryParameter{{Name: "count", DataType: ParameterDataTypeInteger}, {Name: "active", DataType: ParameterDataTypeBoolean}, {Name: "day", DataType: ParameterDataTypeDate}}
	values := map[string]any{"count": int64(10), "active": false, "day": "2024-02-29"}
	params, ok := applicationParams(declared, filters, values)
	require.True(t, ok)
	for _, p := range declared {
		require.Equal(t, p.DataType.String(), params[p.Name].DataType)
		require.Equal(t, values[p.Name], params[p.Name].Value)
	}
	for key, bad := range map[string]any{"count": 10.5, "active": "false", "day": "2025-02-29"} {
		original := values[key]
		values[key] = bad
		params, ok = applicationParams(declared, filters, values)
		require.False(t, ok, key)
		require.Nil(t, params)
		values[key] = original
	}
	for _, p := range []*QueryParameter{nil, {Name: "other", DataType: ParameterDataTypeInteger}, {Name: "count", DataType: ParameterDataTypeUnknown}} {
		declared[0] = p
		params, ok = applicationParams(declared, filters, values)
		require.False(t, ok)
		require.Nil(t, params)
	}
}

func TestQueryOutputBoundaryFailedFileClaim(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	claimed := false
	ctx = WithFileSinkClaim(ctx, model.SinkBackendFTP, func(context.Context) error { claimed = true; return nil })
	cancel()
	require.ErrorIs(t, ClaimFileSink(ctx), context.Canceled)
	require.False(t, claimed)
}

func TestQueryOutputBoundaryWritePreparation(t *testing.T) {
	t.Parallel()
	const write = `{"operation":"write","path":"orders.csv","format":"csv"}`
	for _, tc := range []struct {
		name                      string
		backend                   model.SinkBackend
		source                    model.DataSourceType
		statement, config, detail string
	}{
		{"wrong source", model.SinkBackendFTP, model.DataSourceTypeGit, write, "{}", "compatible data source"},
		{"read operation", model.SinkBackendFTP, model.DataSourceTypeFTP, `{"operation":"read"}`, "{}", "must select a file write"},
		{"broken git config", model.SinkBackendGit, model.DataSourceTypeGit, write, "[", "Git data source configuration is invalid"},
		{"broken ftp config", model.SinkBackendFTP, model.DataSourceTypeFTP, write, "[", "FTP data source configuration is invalid"},
		{"unbound path", model.SinkBackendGit, model.DataSourceTypeGit, `{"operation":"write","path":"{{region}}.csv","format":"csv"}`, "{}", "Check the parameters"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := fileSinkClaim{backend: tc.backend}
			err := claim.validate(sinkbinding.WithSinkExecution(t.Context()), &preparedExecution{statementJSON: json.RawMessage(tc.statement)}, tc.source, []byte(tc.config), nil, nil)
			require.ErrorIs(t, err, writegate.ErrPreparationFailed)
			require.Contains(t, xerror.PublicDetail(err), tc.detail)
		})
	}
}

func TestQueryOutputBoundaryPinnedFTPWriter(t *testing.T) {
	t.Parallel()
	reader := contractplan.OperationContent{Data: json.RawMessage(`{"statement":"{\"operation\":\"read\",\"path\":\"orders.csv\",\"format\":\"csv\"}"}`)}
	_, err := DecodeFTPArtifactOperation(&reader, false)
	require.NoError(t, err)
	raw, err := json.Marshal(reader)
	require.NoError(t, err)
	require.False(t, MatchFTPArtifactCSVDialects(raw, raw))
	for _, pin := range []contractplan.OperationContent{{Parameters: []contractplan.OperationParameter{{Name: "region"}}}, {Data: json.RawMessage(`{}`)}} {
		stmt, err := DecodeFTPArtifactOperation(&pin, true)
		require.ErrorIs(t, err, deploymentplan.ErrInvalid)
		require.Empty(t, stmt)
		req, err := (&service{}).ResolveFTPArtifactWrite(t.Context(), "acme", "exports", pin)
		require.ErrorIs(t, err, deploymentplan.ErrInvalid)
		require.Empty(t, req)
	}
}
