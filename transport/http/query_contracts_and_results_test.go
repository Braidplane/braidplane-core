package http

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestQueryReadsHideCorruptStoredRecords(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc := &fakeQueriesService{}
	s := &server{queriesService: svc}
	bad := &queriessvc.Query{Data: json.RawMessage(`{"statement":"{"}`)}
	svc.ListByDataSourceFn = func(_ context.Context, org, source slug.Slug, _ model.ListRequest, deleted bool) (model.ListResponse[*queriessvc.Query], error) {
		require.Equal(t, slug.Slug("org"), org)
		require.Equal(t, slug.Slug("source"), source)
		require.True(t, deleted)
		return model.ListResponse[*queriessvc.Query]{Items: []*queriessvc.Query{testQuery, bad}}, nil
	}
	svc.FindBySlugFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*queriessvc.Query, error) {
		return &queriessvc.Query{Data: json.RawMessage("{")}, nil
	}
	svc.ListExecutionsFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[*queriessvc.QueryExecution], error) {
		return model.ListResponse[*queriessvc.QueryExecution]{Items: []*queriessvc.QueryExecution{{Result: json.RawMessage("{")}}}, nil
	}
	svc.GetExecutionFn = func(_ context.Context, _, _, query, run slug.Slug) (*queriessvc.QueryExecution, error) {
		require.Equal(t, slug.Slug("query"), query)
		require.Equal(t, slug.Slug("run"), run)
		return &queriessvc.QueryExecution{Result: json.RawMessage(`{"vendor_type":"postgres","result_type":"SQL"}`)}, nil
	}
	list, err := s.listQueries(ctx, "org", "source", api.ListQueriesParams{IncludeDeleted: new(true)})
	require.Equal(t, apierror.InternalServerError(), err)
	require.Empty(t, list.Queries)
	_, err = s.getQuery(ctx, "org", "source", "query")
	require.Equal(t, apierror.InternalServerError(), err)
	_, err = s.listQueryExecutions(ctx, "org", "source", "query", api.ListQueryExecutionsParams{})
	require.Equal(t, apierror.InternalServerError(), err)
	_, err = s.getQueryExecution(ctx, "org", "source", "query", "run")
	require.Equal(t, apierror.InternalServerError(), err)
}

func TestQueryDefinitionMapsInlineContractAndRevisionRef(t *testing.T) {
	t.Parallel()
	req := newCreateQueryReq()
	require.NoError(t, json.Unmarshal([]byte(`{
"expected_input_contract":{"representation":"json","root_shape":"object","fields":[
{"name":"address","description":"Delivery address","type":"string","validations":{"format":"email"}},
{"name":"count","type":"integer","validations":{"max":12}},
{"name":"notes","type":"string","validations":{}}]},
"output_contract_ref":{"contract_slug":"orders","revision_slug":"first","schema_object_id":"items","representation":"json","root_shape":"array"}
}`), &req))
	raw, err := json.Marshal(req)
	require.NoError(t, err)
	svc := &fakeQueriesService{}
	s := &server{queriesService: svc}
	svc.CreateFn = func(_ context.Context, _, _ slug.Slug, _ model.EventActor, p *queriessvc.CreateParams) (*queriessvc.Query, error) {
		require.NotNil(t, p.ExpectedInputContract)
		require.Equal(t, model.ContractRootShapeObject, p.ExpectedInputContract.RootShape)
		require.Len(t, p.ExpectedInputContract.Fields, 3)
		require.Nil(t, p.ExpectedInputContract.Fields[2].Validations)
		require.NotNil(t, p.OutputContractRef)
		require.Equal(t, slug.Slug("orders"), p.OutputContractRef.ContractSlug)
		require.Equal(t, model.ContractRootShapeArray, p.OutputContractRef.RootShape)
		q := *testQuery
		q.ExpectedInputContract = p.ExpectedInputContract
		q.OutputContractRef = p.OutputContractRef
		return &q, nil
	}
	got, err := s.createQueryDefinition(t.Context(), "org", "source", model.EventActor{}, req, raw)
	require.NoError(t, err)
	require.Equal(t, req.OutputContractRef, got.OutputContractRef)
	require.NotNil(t, got.ExpectedInputContract)
	require.Equal(t, req.ExpectedInputContract.RootShape, got.ExpectedInputContract.RootShape)
	require.NotNil(t, got.ExpectedInputContract.Fields)
	fields := *got.ExpectedInputContract.Fields
	require.Len(t, fields, 3)
	require.Equal(t, new("Delivery address"), fields[0].Description)
	require.Equal(t, (*req.ExpectedInputContract.Fields)[0].Validations, fields[0].Validations)
	require.Equal(t, (*req.ExpectedInputContract.Fields)[1].Validations, fields[1].Validations)
}

func TestQueryMutationsRejectInvalidContractsAndStatements(t *testing.T) {
	t.Parallel()
	s := new(server)
	for _, tc := range []struct{ body, field string }{
		{`{"expected_input_contract":{"fields":[{"type":"bad"}]}}`, "expected input contract"},
		{`{"output_contract":{"representation":"bad"}}`, "output contract"},
		{`{"output_contract":{"root_shape":"bad"}}`, "output contract"},
		{`{"expected_input_contract_ref":{"contract_slug":"orders","revision_slug":"bad slug"}}`, "input reference"},
		{`{"output_contract_ref":{"contract_slug":"orders","revision_slug":"first","representation":"bad"}}`, "output reference"},
		{`{"output_contract_ref":{"contract_slug":"orders","revision_slug":"first","root_shape":"bad"}}`, "output reference"},
		{`{"query_statement":{"type":"google_workspace","operation":"invalid"}}`, "query data"},
	} {
		t.Run(tc.body, func(t *testing.T) {
			create, update := newCreateQueryReq(), newUpdateQueryReq()
			raw := []byte(tc.body)
			require.NoError(t, json.Unmarshal(raw, &create))
			require.NoError(t, json.Unmarshal(raw, &update))
			_, err := s.createQueryDefinition(t.Context(), "org", "source", model.EventActor{}, create, raw)
			require.ErrorContains(t, err, "Invalid "+tc.field)
			_, err = s.updateQueryDefinition(t.Context(), "org", "source", "query", model.EventActor{}, update, raw)
			require.ErrorContains(t, err, "Invalid "+tc.field)
		})
	}
	require.NoError(t, validateQueryContractValidationKeys([]byte(`{"output_contract":{"fields":[{"validations":null}]}}`)))
	for _, raw := range []string{`{`, `{"expected_input_contract":[]}`, `{"output_contract":{"fields":[{"validations":[]}]}}`} {
		require.Error(t, validateQueryContractValidationKeys([]byte(raw)))
	}
}

func TestQueryResultsRejectMissingSuccessPayloads(t *testing.T) {
	t.Parallel()
	for kind, vendor := range map[string]string{"SQL": "postgres", "MongoDB": "mongodb", "ObjectRows": "hubspot", "HTTP": "http", "FTP": "ftp", "Git": "git", "WorkspaceFile": "google_workspace", "S3": "s3"} {
		raw := fmt.Sprintf(`{"result_type":%q,"vendor_type":%q}`, kind, vendor)
		_, err := storedExecutionResultToHTTP([]byte(raw))
		require.ErrorContains(t, err, "payload is nil", kind)
	}
	for _, live := range []*result.ExecutionResult{result.NewFTPResult(nil, 1, nil), result.NewGitResult(nil, 1, nil), result.NewS3Result(nil, 1, nil), result.NewObjectRowsResult("hubspot", nil, 1, nil), {}} {
		_, err := executionResultToHTTP(live)
		require.Error(t, err, live.Type())
	}
}

func TestLegacyGitResultsUseFTPEnvelope(t *testing.T) {
	t.Parallel()
	// Older executions recorded Git files under the FTP discriminator.
	for _, key := range []string{"ftp", "git"} {
		raw := fmt.Sprintf(`{"result_type":"FTP","vendor_type":"git",%q:{"format":"csv","is_headless_csv":true,"target_path":"rows.csv"}}`, key)
		mapped, err := storedExecutionResultToHTTP([]byte(raw))
		require.NoError(t, err)
		git, err := mapped.AsGitExecutionResult()
		require.NoError(t, err)
		require.True(t, git.Success)
		require.Equal(t, "git", git.Type)
		require.Equal(t, new(true), git.Payload.IsHeadlessCsv)
		require.Equal(t, new("rows.csv"), git.Payload.TargetPath)
	}
	_, err := storedExecutionResultToHTTP([]byte(`{"result_type":"FTP","vendor_type":"git"}`))
	require.ErrorContains(t, err, "Git result payload is nil")
	mapped, err := storedExecutionResultToHTTP([]byte(`{"result_type":"FTP","vendor_type":"git","error":"read failed"}`))
	require.NoError(t, err)
	git, err := mapped.AsGitExecutionResult()
	require.NoError(t, err)
	require.False(t, git.Success)
	require.Equal(t, new("read failed"), git.Error)
}

func TestQueryFileMetadataSurvivesStorage(t *testing.T) {
	t.Parallel()
	csv := &result.FileResult{Format: "csv", Operation: "write", IsHeadlessCSV: true}
	sheet := &result.FileResult{Format: "xlsx", Operation: "write", IsHeadlessSpreadsheet: true}
	for _, tc := range []struct {
		live *result.ExecutionResult
		flag string
	}{
		{result.NewFTPResult(csv, 2, nil), "is_headless_csv"},
		{result.NewGitResult(sheet, 2, nil), "is_headless_spreadsheet"},
		{result.NewS3Result(csv, 2, nil), "is_headless_csv"},
		{result.NewS3Result(sheet, 2, nil), "is_headless_spreadsheet"},
		{result.NewWorkspaceFileResult(csv, 2, nil), "is_headless_csv"},
	} {
		raw, err := json.Marshal(tc.live)
		require.NoError(t, err)
		stored, err := storedExecutionResultToHTTP(raw)
		require.NoError(t, err)
		live, err := executionResultToHTTP(tc.live)
		require.NoError(t, err)
		for _, mapped := range []api.QueryExecutionResult{stored, live} {
			body, err := json.Marshal(mapped)
			require.NoError(t, err)
			var decoded struct {
				Payload map[string]any `json:"payload"`
			}
			require.NoError(t, json.Unmarshal(body, &decoded))
			require.Equal(t, true, decoded.Payload[tc.flag], string(body))
			require.Equal(t, "write", decoded.Payload["operation"], string(body))
		}
	}
}
