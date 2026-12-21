package run

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/must"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func TestResolveParams_ResolvesNestedRefs(t *testing.T) {
	t.Parallel()

	completed := map[slug.Slug]*StepResult{
		must.Slug("fetch-users"): newStepResult(result.NewSQLResult(
			"postgres",
			&result.SQLResult{
				Rows:        []map[string]any{{"id": 1}},
				ColumnNames: []string{"id"},
				RowCount:    1,
			},
			5,
			nil,
		)),
	}

	params := map[string]any{
		"payload": map[string]any{
			"rows": "$steps.fetch-users.rows",
			"meta": map[string]any{
				"row_count": "$steps.fetch-users.row_count",
			},
			"collection": []any{
				"literal",
				"$steps.fetch-users.column_names",
			},
		},
	}

	resolved, err := resolveParams(params, completed)
	require.NoError(t, err)

	payload, ok := resolved["payload"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, []map[string]any{{"id": 1}}, payload["rows"])

	meta, ok := payload["meta"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, 1, meta["row_count"])

	collection, ok := payload["collection"].([]any)
	require.True(t, ok)
	require.Equal(t, "literal", collection[0])
	require.Equal(t, []string{"id"}, collection[1])
}

func TestResolveParams_NestedErrorContainsPath(t *testing.T) {
	t.Parallel()

	params := map[string]any{
		"payload": map[string]any{
			"items": []any{"$steps.unknown.rows"},
		},
	}

	_, err := resolveParams(params, map[slug.Slug]*StepResult{})
	require.Error(t, err)
	require.ErrorContains(t, err, "parameter \"payload\".items[0]")
	require.ErrorIs(t, err, ErrRefUnknownStep)
}

func TestResolveParams_PreservesRuntimeVariableLiteralStepLikeStrings(t *testing.T) {
	t.Parallel()

	resolved, err := resolveParams(
		map[string]any{
			"path": pipelineruntime.LiteralString("$steps.archive/path"),
			"embedded_path": pipelineruntime.LiteralString(
				"$steps.archive/orders",
			),
			"nested": map[string]any{
				"path": pipelineruntime.LiteralString("$steps.fetch-users.rows"),
			},
		},
		map[slug.Slug]*StepResult{},
	)
	require.NoError(t, err)
	require.Equal(t, "$steps.archive/path", resolved["path"])
	require.Equal(t, "$steps.archive/orders", resolved["embedded_path"])
	require.Equal(t, "$steps.fetch-users.rows", resolved["nested"].(map[string]any)["path"])
}

func TestResolveRef_ResultFields(t *testing.T) {
	t.Parallel()

	rows := []map[string]any{{"id": 7}}
	columns := []string{"id"}
	count := 1
	cursor := "page-two"
	file := &filepayload.FilePayloadMetadata{Filename: "report.csv"}
	body := json.RawMessage(`{"id":7}`)
	headers := map[string]string{"Content-Type": "application/json"}
	completed := map[slug.Slug]*StepResult{
		must.Slug("sql"): newStepResult(result.NewSQLResult("postgres", &result.SQLResult{
			Rows: rows, ColumnNames: columns, RowCount: count,
		}, 1, nil)),
		must.Slug("mongo"): newStepResult(result.NewMongoDBResult(&result.MongoDBResult{
			Documents: rows, DocumentCount: &count, OperationType: "find", ChangeCursor: "internal",
		}, 1, nil)),
		must.Slug("http"): newStepResult(result.NewHTTPResult(&result.HTTPResult{
			StatusCode: 200, Body: body, Headers: headers,
		}, 1, nil)),
		must.Slug("download"): newStepResult(result.NewHTTPResult(&result.HTTPResult{File: file}, 1, nil)),
		must.Slug("contacts"): newStepResult(result.NewObjectRowsResult("hubspot", &result.ObjectRowsResult{
			ObjectType: "contacts", Operation: "search", NextCursor: &cursor,
			Rows: rows, ColumnNames: columns, RowCount: count, HasMore: true,
		}, 1, nil)),
		must.Slug("git"): newStepResult(result.NewGitResult(&result.FileResult{
			File: file, VersionCursor: "internal",
		}, 1, nil)),
		must.Slug("transform"): newTransformStepResult(&pipepayload.Output{
			Rows: rows, ColumnNames: columns, RowCount: count, Document: body, CSV: "id\n7\n",
		}, 1, nil),
		must.Slug("empty"): nil,
	}

	for suffix, want := range map[string]any{
		"mongo.documents": rows, "mongo.document_count": &count, "mongo.operation_type": "find",
		"http.status_code": 200, "http.body": body, "http.headers": headers, "download.file": file,
		"contacts.rows": rows, "contacts.column_names": columns, "contacts.row_count": count,
		"contacts.object_type": "contacts", "contacts.operation": "search", "contacts.next_cursor": &cursor,
		"git.file":       file,
		"transform.rows": rows, "transform.column_names": columns, "transform.row_count": count,
		"transform.document": body, "transform.csv": "id\n7\n",
	} {
		got, err := resolveRef("$steps."+suffix, completed)
		require.NoError(t, err, suffix)
		require.Equal(t, want, got, suffix)
	}

	for suffix, want := range map[string]error{
		"sql": ErrRefUnknownField, "sql.documents": ErrRefUnknownField,
		"mongo.change_cursor": ErrRefUnknownField, "http.rows": ErrRefUnknownField,
		"contacts.has_more": ErrRefUnknownField, "git.version_cursor": ErrRefUnknownField,
		"transform.file": ErrRefUnknownField, "empty.rows": ErrRefStepNoResult,
		"bad slug.rows": ErrRefUnknownStep, "missing.rows": ErrRefUnknownStep,
	} {
		got, err := resolveRef("$steps."+suffix, completed)
		require.ErrorIs(t, err, want, suffix)
		require.Nil(t, got, suffix)
	}
}
