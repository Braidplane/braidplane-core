package frontend

import (
	"encoding/json"
	"net/url"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueryEditorConnectorFieldDiagnostics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		source     api.DataSourceType
		form, want string
	}{
		{"postgres", "", "Query statement is required."},
		{"ftp", "ftp_path=a&ftp_delimiter=xx", "Delimiter must be a single character."},
		{"ftp", "ftp_path=a&ftp_content={", "Content must be valid JSON."},
		{"git", "git_path=a&git_delimiter=xx", "Delimiter must be a single character."},
		{"git", "git_path=a&git_content={", "Content must be valid JSON."},
		{"s3", "", "Object key is required."},
		{"s3", "s3_key=a&s3_delimiter=xx", "Delimiter must be a single character."},
		{"stripe", "", "Select a Stripe object type."},
		{"stripe", "stripe_object_type=invoices&stripe_created_from=1", "enter both creation bounds"},
		{"stripe", "stripe_object_type=invoices&stripe_max_pages=0", "Page cap must be a positive integer."},
		{"stripe", "stripe_object_type=invoices&stripe_max_pages=1", "clear the start-after cursor"},
		{"google_workspace", "workspace_resource=spreadsheet&workspace_worksheet_id=-1", "Choose a valid worksheet ID."},
		{"google_workspace", "workspace_resource=spreadsheet&workspace_worksheet_id=0&workspace_operation=update&workspace_columns={}", "Columns must be an ordered JSON array."},
		{"google_workspace", "workspace_resource=file&workspace_format=csv&workspace_has_header=maybe", "Choose a CSV header policy."},
		{"http", "http_path=/&http_acknowledgement_enabled=on&http_acknowledgement_status_codes=500", "Acknowledgement: enter"},
		{"http", "", "HTTP path is required."},
		{"http", "http_path=?a=1", "HTTP path is required."},
		{"http", "http_path=/items?x=%25zz", "HTTP path query string must be valid."},
		{"http", "http_path=/items?=1", "HTTP path query params key cannot be empty."},
		{"http", "http_path=/&http_query_param_value=1", "HTTP query params key cannot be empty."},
		{"http", "http_path=/&http_header_key=X&http_header_key=X", "HTTP headers contains duplicate key X."},
		{"http", "http_path=/&http_write_retry={", "HTTP write retry must be valid JSON."},
		{"http", "http_path=/&http_write_retry=null", "HTTP write retry must match"},
		{"http", "http_path=/&http_body={", "HTTP body must be valid JSON."},
		{"mongodb", "", "MongoDB collection is required."},
		{"mongodb", "mongo_collection=a&mongo_filter=[]", "MongoDB filter must be a valid JSON object."},
		{"mongodb", "mongo_collection=a&mongo_sort=[", "Enter a JSON array"},
		{"mongodb", "mongo_collection=a&mongo_sort={", "Enter a single-field JSON object"},
		{"mongodb", "mongo_collection=a&mongo_projection=[]", "MongoDB projection must be a valid JSON object."},
		{"mongodb", "mongo_collection=a&mongo_limit_value=-1", "MongoDB limit value must be a positive integer."},
		{"mongodb", "mongo_collection=a&mongo_document=[]", "MongoDB document must be a valid JSON object."},
		{"hubspot", "hubspot_object_type=unknown", "HubSpot object must be"},
		{"hubspot", "hubspot_object_type=contacts&hubspot_operation=drop", "HubSpot operation must be"},
		{"hubspot", "hubspot_object_type=contacts&row_limit=201", "Row limit must be less than or equal to 200."},
		{"hubspot", "hubspot_object_type=contacts&hubspot_operation=search&hubspot_filter_groups={", "HubSpot filter groups must be valid JSON."},
		{"hubspot", "hubspot_object_type=contacts&hubspot_operation=upsert", "HubSpot upsert ID property is required."},
		{"hubspot", "hubspot_object_type=contacts&hubspot_operation=upsert&hubspot_id_property=email&hubspot_property_mapping={}", "HubSpot upsert property mapping must be a non-empty JSON object."},
		{"registered", "", "Registered operations are unavailable"},
		{"unknown", "", "Unsupported data source type"},
	} {
		t.Run(string(tc.source)+"/"+tc.want, func(t *testing.T) {
			form, err := url.ParseQuery(tc.form)
			require.NoError(t, err)
			withDatasourceFormContext(t, form, func(c fiber.Ctx) {
				_, msg := buildQueryStatementFromRequest(c, tc.source)
				assert.Contains(t, msg, tc.want)
			})
		})
	}
}

func TestQueryEditorRetainsBoundedFormRows(t *testing.T) {
	t.Parallel()
	names := make([]string, 101)
	names[99] = "last"
	withDatasourceFormContext(t, url.Values{"param_name": names, "param_source": {"auto"}, "http_header_key": {"", "X-First", "X-Second"}, "http_header_value": {"", "first"}, "sql_format": {"rows"}}, func(c fiber.Ctx) {
		form := queryEditorFormDataFromRequest(c)
		assert.Equal(t, "rows", form.SQLFormat)
		if assert.Len(t, form.Parameters, 100) {
			assert.Equal(t, "last", form.Parameters[99].Name)
		}
		if assert.Len(t, form.HTTPHeaderRows, 2) {
			assert.Equal(t, "X-Second", form.HTTPHeaderRows[1].Key)
			assert.Empty(t, form.HTTPHeaderRows[1].Value)
		}
	})
}

func TestQueryEditorFailedExecutionMetadata(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kind, payload string
		summary       []string
	}{
		{"ftp", `{"operation":"read","target_path":"a.xlsx","format":"xlsx","sheet":"Q1","range":"A1:B2","row_count":0}`, []string{"Operation: read", "Format: xlsx", "Path: a.xlsx", "Sheet: Q1", "Range: A1:B2", "Row count: 0"}},
		{"git", `{"format":"xlsx","sheet":"Q1","range":"A1:B2","row_count":0}`, []string{"Format: xlsx", "Sheet: Q1", "Range: A1:B2", "Row count: 0"}},
		{"workspace_file", `{"operation":"read","format":"csv","file_id":"f1","name":"orders.csv"}`, []string{"Operation: read", "Format: csv", "File ID: f1", "Name: orders.csv"}},
		{"s3", `{"sheet":"Q1","range":"A1:B2"}`, nil},
		{"http", "{}", nil},
		{"mongodb", "{}", nil},
		{"sql", `{"rows":[{"z":0,"a":null}]}`, nil},
		{"object_rows", `{"rows":[{"z":0,"a":null}]}`, nil},
		{"sql", `{"file":{"filename":"partial.json"}}`, nil},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			var result api.QueryExecutionResult
			require.NoError(t, json.Unmarshal([]byte(`{"result_type":"`+tc.kind+`","success":false,"error":"interrupted","payload":`+tc.payload+`}`), &result))
			view := queryExecutionResultToView("orders", result)
			require.False(t, view.Success)
			require.Equal(t, "interrupted", view.Error)
			require.Equal(t, "orders", view.QuerySlug)
			if tc.summary != nil {
				require.Equal(t, tc.summary, view.Summary)
				require.Contains(t, view.Raw, `"format"`)
			}
			if tc.kind == "s3" {
				require.Contains(t, view.Summary, "Sheet: Q1")
				require.Contains(t, view.Summary, "Range: A1:B2")
			}
			var payload map[string]any
			require.NoError(t, json.Unmarshal([]byte(tc.payload), &payload))
			if payload["file"] != nil {
				require.Contains(t, view.Raw, "partial.json")
			}
			if payload["rows"] != nil {
				require.Equal(t, []string{"a", "z"}, view.Columns)
			}
		})
	}
	view := queryExecutionResultToView("orders", api.QueryExecutionResult{})
	require.False(t, view.Success)
	require.Equal(t, "Unsupported execution result payload.", view.Error)
}

func TestQueryEditorRegisteredOperationSelection(t *testing.T) {
	t.Parallel()
	descriptor := &api.ConnectorDescriptor{Operations: &[]api.ConnectorReadOperation{{Key: "list", Fields: &[]api.ConnectorField{{Key: "limit", Type: "integer", Label: "Limit", Required: true}}}}}
	for _, tc := range []struct{ operation, limit, want string }{
		{"other", "10", "Select a supported read operation."},
		{"list", "NaN", "Enter a whole number for Limit."},
		{"list", "10", ""},
	} {
		var statement api.QueryStatement
		var msg string
		withDatasourceFormContext(t, url.Values{"registered_operation": {tc.operation}, "registered_operation_list_limit": {tc.limit}}, func(c fiber.Ctx) {
			statement, msg = buildQueryStatementFromRequest(c, "registered", descriptor)
		})
		require.Equal(t, tc.want, msg)
		if tc.want == "" {
			op, err := statement.AsRegisteredStatement()
			require.NoError(t, err)
			assert.Equal(t, "list", op.Operation)
			assert.Equal(t, map[string]any{"limit": float64(10)}, op.Fields)
		}
	}
}

func TestQueryEditorLegacyStatementDefaults(t *testing.T) {
	t.Parallel()
	httpStmt, err := parseHTTPStatement("{}")
	require.NoError(t, err)
	require.Equal(t, api.HTTPStatement{Type: "http", Method: "GET", Path: "/"}, httpStmt)
	mongo, err := parseMongoDBStatement("{}")
	require.NoError(t, err)
	require.Equal(t, api.MongoDBStatement{Type: "mongodb", Collection: "collection", Operation: "find"}, mongo)
	_, err = parseHTTPStatement("{")
	require.Error(t, err)
	_, err = parseMongoDBStatement("{")
	require.Error(t, err)
}

func TestQueryEditorParameterDefaultsAndBlankRows(t *testing.T) {
	t.Parallel()
	form := url.Values{"param_name": {"", " city "}, "param_default": {"unused", " Boston "}, "param_description": {"", " Destination "}}
	withDatasourceFormContext(t, form, func(c fiber.Ctx) {
		params, msg := buildQueryParametersFromRequest(c)
		assert.Empty(t, msg)
		if assert.Len(t, params, 1) {
			assert.Equal(t, "city", params[0].Name)
			assert.Equal(t, api.QueryParameterDataTypeText, params[0].DataType)
			assert.Equal(t, new("Boston"), params[0].DefaultValue)
			assert.Equal(t, new("Destination"), params[0].Description)
		}
	})
}
