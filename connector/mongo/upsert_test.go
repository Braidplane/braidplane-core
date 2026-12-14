package mongo

import (
	"strconv"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func TestUpsertManyOperation(t *testing.T) {
	t.Parallel()
	var op Operation
	require.NoError(t, op.UnmarshalText([]byte("upsert_many")))
	require.Equal(t, OperationUpsertMany, op)
	require.Equal(t, "upsert_many", op.String())
}

func TestUpsertManyValidatesEveryDocumentBeforeDispatch(t *testing.T) {
	t.Parallel()
	statement := map[string]any{"collection": "orders", "operation": "upsert_many", "documents": "{{input}}", "key_field": "sku"}
	first := map[string]any{"sku": "a", "active": true}
	q := mongoQueryData{Collection: "orders", Operation: OperationUpsertMany}
	require.False(t, q.isReadOnly())
	_, ok := delegatedMutationFrom([]byte(`{"collection":"orders","operation":"upsert_many","documents":"{{input}}","key_field":"sku"}`))
	require.False(t, ok)
	for _, bad := range []map[string]any{
		nil,
		{"sku": "a", "active": false},
		{"sku": " "},
		{"sku": "b"},
		{"active": true},
		{"sku": 1, "active": true},
		{"sku": "b", "_id": "a"},
		{"sku": "b", "$inc": 1},
		{"sku": "b", "user.name": "changed"},
		{"sku": "b", "data": []any{true}},
		{"sku": "b", "data": map[string]any{"value": 1}},
	} {
		q.Documents = []map[string]any{first, bad}
		models, err := q.upsertModels(statement, 1)
		require.ErrorIs(t, err, xerror.InvalidInput(xerror.Query))
		require.Nil(t, models)
	}
	q.Documents = nil
	for i := range 501 {
		q.Documents = append(q.Documents, map[string]any{"sku": strconv.Itoa(i), "active": true})
		if i == 499 {
			_, err := q.upsertModels(statement, 1)
			require.NoError(t, err)
		}
	}
	_, err := q.upsertModels(statement, 1)
	require.Error(t, err)
	q.Documents = []map[string]any{first}
	_, err = q.upsertModels(statement, 8<<20)
	require.NoError(t, err)
	_, err = q.upsertModels(statement, 8<<20+1)
	require.Error(t, err)
	statement["filter"] = map[string]any{}
	_, err = q.upsertModels(statement, 1)
	require.Error(t, err)
	delete(statement, "filter")
	statement["documents"] = "other"
	_, err = q.upsertModels(statement, 1)
	require.Error(t, err)
}
