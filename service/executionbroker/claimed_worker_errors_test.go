package executionbroker

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	connectortypes "github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestClaimedTransformPreservesBudgetFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code  string
		limit transformsql.Limits
		want  error
	}{
		{"transform_work", transformsql.Limits{MaxWork: 1}, transformsql.ErrWorkBudgetExceeded},
		{"transform_intermediate_rows", transformsql.Limits{MaxIntermediateRows: 1}, transformsql.ErrIntermediateRowsExceeded},
		{"transform_intermediate_bytes", transformsql.Limits{MaxIntermediateBytes: 1}, transformsql.ErrIntermediateBytesExceeded},
		{"transform_output_rows", transformsql.Limits{MaxOutputRows: 1}, transformsql.ErrOutputRowsExceeded},
		{"transform_output_bytes", transformsql.Limits{MaxOutputBytes: 1}, transformsql.ErrOutputBytesExceeded},
	} {
		t.Run(tc.code, func(t *testing.T) {
			plain, err := json.Marshal(pipelineruntime.TransformExecutionRequest{
				Transform: transformsql.Transform{SQL: "SELECT id FROM a UNION ALL SELECT id FROM b"},
				UpstreamPayloads: map[string]*pipepayload.Payload{
					"a": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"id": 1}}},
					"b": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"id": 2}}},
				}, Limits: tc.limit,
			})
			require.NoError(t, err)
			b, j := newClaimProcessor(t, kindTransform, plain)
			requireClaimRejection(t, b, j, tc.code)
			response, done, err := b.readResponse(t.Context(), j.request.ID, "acme", false)
			require.NoError(t, err)
			require.True(t, done)
			require.Nil(t, response.TransformOutput)
			require.ErrorIs(t, b.responseError(response), tc.want)
		})
	}
}

func TestClaimedTransformPreservesInputExpectationFailure(t *testing.T) {
	t.Parallel()

	plain, err := json.Marshal(pipelineruntime.TransformExecutionRequest{
		Transform: transformsql.Transform{
			SQL:            "SELECT rows.id AS id, lookup.id AS lookup_id FROM rows LEFT JOIN lookup ON rows.id = lookup.id",
			NonEmptyInputs: []string{"lookup"},
		},
		UpstreamPayloads: map[string]*pipepayload.Payload{
			"rows":   {Representation: model.ContractRepresentationRows, ColumnNames: []string{"id"}, Rows: []map[string]any{{"id": int64(1)}}, RowCount: 1},
			"lookup": {Representation: model.ContractRepresentationRows, ColumnNames: []string{"id"}, Rows: []map[string]any{}},
		},
	})
	require.NoError(t, err)
	b, j := newClaimProcessor(t, kindTransform, plain)
	requireClaimRejection(t, b, j, "transform_input_empty")
	response, done, err := b.readResponse(t.Context(), j.request.ID, "acme", false)
	require.NoError(t, err)
	require.True(t, done)
	require.Nil(t, response.TransformOutput)
	cause := b.responseError(response)
	require.ErrorIs(t, cause, transformsql.ErrInputExpectedNonEmpty)
	require.Equal(t, "lookup", xerror.PublicDetail(cause))
}

func TestClaimedRepositoryFailurePreservesPublicCause(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		worker error
		code   string
		caller error
	}{
		{gitprovider.ErrRepositoryCleanupFailed, errorCodeRepositoryCleanup, gitprovider.ErrRepositoryCleanupFailed},
		{xerror.Forbidden(xerror.DataSource), errorCodeRepositoryForbidden, xerror.Forbidden(xerror.DataSource)},
		{xerror.AlreadyExists(xerror.RepoFile), errorCodeRepositoryConflict, repostore.ErrFileExists},
		{xerror.InvalidInput(xerror.RepoFile), errorCodeRepositoryInvalid, xerror.InvalidInput(xerror.RepoFile)},
		{xerror.Wrapf("private provider details"), errorCodeGitFailed, xerror.ExecutionUnavailable()},
	} {
		t.Run(tc.code, func(t *testing.T) {
			code := safeRepositoryErrorCode(tc.worker)
			require.Equal(t, tc.code, code)
			err := responseError(encryptedResponse{ErrorCode: code})
			require.ErrorIs(t, err, tc.caller)
			require.NotContains(t, err.Error(), "private provider details")
		})
	}
}

func TestClaimedQueryRejectsInvalidRuntimeParameters(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		value any
	}{
		{"scalar input", 1}, {"scalar row", []any{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plain, err := json.Marshal(queriessvc.ConnectorExecutionRequest{
				Parameters: map[string]connectortypes.TypedParam{sinkbinding.InternalInputRows: {Value: tc.value}},
				Limits:     connectortypes.ExecutionLimits{MaxResponseBytes: 64},
			})
			require.NoError(t, err)
			b, j := newClaimProcessor(t, kindQuery, plain)
			requireClaimRejection(t, b, j, errorCodeInvalidRequest)
			require.Zero(t, j.dispatchCalls)
		})
	}
}

func TestClaimedQueryChecksPinnedConfigurationBeforeDispatch(t *testing.T) {
	t.Parallel()
	config := json.RawMessage(`{"host":"db.example.org","port":5432,"database":"warehouse"}`)
	digest, err := connector.PublicConfigDigest(model.DataSourceTypePostgres, config)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, pin, credential string
		checks                int
	}{
		{"changed config", "different", "secret/2026-01-01T00:00:00Z", 0},
		{"invalid credential slug", digest, "bad slug/2026-01-01T00:00:00Z", 0},
		{"authority lookup failed", digest, "secret/2026-01-01T00:00:00Z", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plain, err := marshalRequestPlaintext(kindQuery, queriessvc.ConnectorExecutionRequest{
				OrganizationSlug: "acme", DataSourceSlug: "warehouse", DataSourceType: model.DataSourceTypePostgres,
				ConfigJSON: config, PinnedConfigDigest: tc.pin, CredentialReference: tc.credential,
				Limits: connectortypes.ExecutionLimits{MaxResponseBytes: 64, ReadOnly: true},
			})
			require.NoError(t, err)
			b, j := newClaimProcessor(t, kindQuery, plain)
			j.dispatchErr = xerror.Wrapf("lookup failed")
			requireClaimRejection(t, b, j, errorCodeQueryFailed)
			require.Equal(t, tc.checks, j.dispatchCalls)
			if tc.checks > 0 {
				require.Equal(t, j.request.ClaimToken, j.lastDispatch.ClaimToken)
				require.JSONEq(t, string(config), string(j.lastDispatch.Config))
			}
		})
	}
}
