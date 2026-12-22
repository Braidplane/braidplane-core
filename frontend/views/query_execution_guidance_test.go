package views

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestFailedQueryShowsPartialRowsAndDiagnostic(t *testing.T) {
	t.Parallel()
	result := QueryExecutionResultView{Error: "Page <two> failed", Columns: []string{"name", "total"}, Rows: []map[string]string{{"name": "A&B", "internal": "hidden-field"}}}
	var out bytes.Buffer
	require.NoError(t, QueryExecutionFeedbackSlot(&result, "Request interrupted", "Retry later").Render(t.Context(), &out))
	for _, visible := range []string{"Request interrupted", "Retry later", ">failed<", "Page &lt;two&gt; failed", "<td>A&amp;B</td><td></td>"} {
		require.Contains(t, out.String(), visible)
	}
	require.NotContains(t, out.String(), "hidden-field")
	require.NotContains(t, out.String(), "No rows returned")
}

func savedQueryForGuidance(t *testing.T, statement string) api.Query {
	t.Helper()
	var query api.Query
	require.NoError(t, json.Unmarshal([]byte(statement), &query.QueryStatement))
	return query
}

func TestSavedQueryReadAndWriteWarnings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ statement, want string }{
		{`{"type":"google_workspace","operation":"list"}`, "Lists Workspace files"},
		{`{"type":"http","method":"HEAD"}`, "Read request (HEAD)"},
		{`{"type":"mongodb","operation":"count_documents"}`, "Read operation (count_documents)"},
		{`{"type":"mongodb","operation":"insert_one"}`, "May write data (insert_one)"},
		{`{"type":"stripe","object_type":"payouts"}`, "Lists Stripe payouts"},
		{`{"type":"hubspot","object_type":"contacts"}`, "Read operation (search)"},
		{`{"type":"ftp","operation":"read"}`, "Reads files"},
		{`{"type":"ftp","operation":"write"}`, "Writes files; existing content may be replaced"},
		{`{"type":"git","operation":"read"}`, "Reads repository files"},
		{`{"type":"s3","key":"orders.csv"}`, "Reads object storage files"},
		{`{"type":"unknown"}`, "May write data; review the definition before running"},
	} {
		require.Equal(t, tc.want, QueryOperationBehavior(savedQueryForGuidance(t, tc.statement)), tc.statement)
	}
}

func TestQueryEditorPreservesConnectorPayloads(t *testing.T) {
	t.Parallel()
	sheet := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"google_workspace","operation":"update","worksheet_id":0,"has_header":false,"columns":["id","name"],"rows":"{{input}}"}`))
	require.Equal(t, "0", sheet.WorkspaceWorksheetID)
	require.Equal(t, "false", sheet.WorkspaceHasHeader)
	require.JSONEq(t, `["id","name"]`, sheet.WorkspaceColumns)
	require.Equal(t, "{{input}}", sheet.WorkspaceRows)

	find := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"mongodb","operation":"find","sort":{"id":-1},"projection":{"name":1},"limit_value":5}`))
	require.JSONEq(t, `{"id":-1}`, find.MongoSort)
	require.JSONEq(t, `{"name":1}`, find.MongoProjection)
	require.Equal(t, "5", find.MongoLimitValue)
	insert := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"mongodb","operation":"insert_one","document":{"name":"{{name}}"}}`))
	require.JSONEq(t, `{"name":"{{name}}"}`, insert.MongoDocument)

	upsert := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"hubspot","operation":"upsert","id_property":"email","property_mapping":{"address":"email"},"rows":"{{input}}"}`))
	require.Equal(t, "email", upsert.HubSpotIDProperty)
	require.JSONEq(t, `{"address":"email"}`, upsert.HubSpotMapping)
	require.Equal(t, "{{input}}", upsert.HubSpotRows)
	literal := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"hubspot","operation":"upsert","rows":[{"address":"a@example.test"}]}`))
	require.JSONEq(t, `[{"address":"a@example.test"}]`, literal.HubSpotRows)
}

func TestHTTPQueryEditorAvoidsDuplicateParameters(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ statement, path string }{
		{`{"type":"http","path":"","query_params":{"page":2,"active":true}}`, "/?active=true&page=2"},
		{`{"type":"http","path":"/orders?limit=1","query_params":{"limit":1}}`, "/orders?limit=1"},
		{`{"type":"http","path":"/orders","query_params":{" ":"ignored"}}`, "/orders"},
	} {
		form := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, tc.statement))
		require.Equal(t, tc.path, form.HTTPPath)
	}
	empty := QueryEditorFormDataFromQuery(savedQueryForGuidance(t, `{"type":"http","path":"/orders","query_params":{},"headers":{}}`))
	require.Equal(t, []QueryKeyValueFormData{{}}, empty.HTTPQueryParamRows)
	require.Equal(t, []QueryKeyValueFormData{{}}, empty.HTTPHeaderRows)
}

func TestMissingQuerySourceFallsBackToSlug(t *testing.T) {
	t.Parallel()
	require.Equal(t, "No data source", QuerySourceName(nil, " "))
	require.Equal(t, "archive", QuerySourceName(nil, " archive "))
	require.False(t, QuerySourceIsReadOnly(nil, "archive"))
}

func TestQueryExecutionFieldsNormalizeIrregularNames(t *testing.T) {
	t.Parallel()
	require.Equal(t, "exec_param", QueryExecutionFieldName(" "))
	require.Equal(t, "exec_param", QueryExecutionFieldName("---"))
	require.Equal(t, "exec_order_id", QueryExecutionFieldName("order.. id!"))
}
