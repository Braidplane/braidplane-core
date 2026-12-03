package mongo

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestDelegatedMutationCollection(t *testing.T) {
	for _, tc := range []struct {
		name, statement, collection string
	}{
		{"literal collection", `{"operation":"insert_many","collection":"orders","documents":"{{input}}"}`, "orders"},
		{"dynamic collection", `{"operation":"insert_many","collection":"{{target}}"}`, ""},
		{"system collection", `{"operation":"delete_many","collection":"system.users"}`, ""},
		{"operator update", `{"operation":"update_many","collection":"orders","update":{"$set":{"active":false}}}`, "orders"},
		{"whole update binding", `{"operation":"update_many","collection":"orders","update":"{{input}}"}`, "orders"},
		{"partial update binding", `{"operation":"update_many","collection":"orders","update":"some {{input}}"}`, ""},
		{"empty update", `{"operation":"update_many","collection":"orders","update":{}}`, ""},
		{"replacement update", `{"operation":"update_one","collection":"orders","update":{"active":false}}`, ""},
		{"mixed update", `{"operation":"update_many","collection":"orders","update":{"$set":{"active":false},"active":true}}`, ""},
		{"aggregate write", `{"operation":"aggregate","collection":"orders","pipeline":[{"$out":"other"}]}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := DelegatedMutationCollection([]byte(tc.statement))
			require.Equal(t, tc.collection, got)
			require.Equal(t, tc.collection != "", ok)
		})
	}
}

func TestDelegatedMutationRejectsResolvedReplacementBeforeProviderLookup(t *testing.T) {
	raw := []byte(`{"operation":"update_many","collection":"orders","update":"{{input}}"}`)
	query := mongoQueryData{Operation: OperationUpdateMany, Collection: "orders", Update: map[string]any{"active": false}}
	got, err := (&Connector{}).executeDelegatedMutation(t.Context(), nil, raw, query, nil)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, got)
}

func TestDelegatedMutationReply(t *testing.T) {
	duplicate := bson.E{Key: "writeErrors", Value: bson.A{bson.D{{Key: "code", Value: 11000}}}}
	for _, tc := range []struct {
		name                      string
		reply                     bson.D
		err                       error
		update, priorWrite, multi bool
		want                      error
	}{
		{name: "confirmed", reply: bson.D{{Key: "n", Value: 2}}},
		{name: "confirmed update", reply: bson.D{{Key: "n", Value: 2}, {Key: "nModified", Value: 1}}, update: true},
		{name: "missing modified count", reply: bson.D{{Key: "n", Value: 2}}, update: true, want: writegate.ErrAcknowledgementUncertain},
		{name: "write concern error", reply: bson.D{{Key: "n", Value: 2}, {Key: "writeConcernError", Value: bson.D{}}}, want: writegate.ErrAcknowledgementUncertain},
		{name: "partial insert", reply: bson.D{{Key: "n", Value: 1}, duplicate}, want: writegate.ErrAcknowledgementUncertain},
		{name: "rejected ordered insert", reply: bson.D{{Key: "n", Value: 0}, duplicate}, want: xerror.DestinationConstraintViolation()},
		{name: "later batch rejected", reply: bson.D{{Key: "n", Value: 0}, duplicate}, priorWrite: true, want: writegate.ErrAcknowledgementUncertain},
		{name: "multi update failed", reply: bson.D{{Key: "n", Value: 0}, duplicate}, multi: true, want: writegate.ErrAcknowledgementUncertain},
		{name: "lost acknowledgement", err: io.ErrUnexpectedEOF, want: writegate.ErrAcknowledgementUncertain},
		{name: "wrong UUID", err: mongo.CommandError{Code: 361}, want: xerror.DestinationConstraintViolation()},
		{name: "permission denied", err: mongo.CommandError{Code: 13}, want: xerror.Forbidden(xerror.DataSource)},
		{name: "malformed write error", reply: bson.D{{Key: "n", Value: 0}, {Key: "writeErrors", Value: bson.A{false}}}, want: writegate.ErrAcknowledgementUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw bson.Raw
			if tc.reply != nil {
				encoded, err := bson.Marshal(tc.reply)
				require.NoError(t, err)
				raw = encoded
			}
			_, _, err := delegatedMutationReply(raw, tc.err, tc.update, tc.priorWrite, tc.multi)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestDelegatedInsertBatchesPreserveDocumentsAndIDs(t *testing.T) {
	data := strings.Repeat("x", 8<<20)
	first, second := map[string]any{"body": data}, map[string]any{"_id": "second", "body": data}
	batches, ids, err := prepareDelegatedMongoInserts([]map[string]any{first, second})
	require.NoError(t, err)
	require.Len(t, batches, 2)
	require.Len(t, batches[0], 1)
	require.Len(t, batches[1], 1)
	require.IsType(t, bson.ObjectID{}, ids[0])
	require.Equal(t, "second", ids[1])
	require.NotContains(t, first, "_id")
}
