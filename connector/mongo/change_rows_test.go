package mongo

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestCaptureRows(t *testing.T) {
	t.Parallel()
	encode := func(v any) bson.Raw {
		raw, err := bson.Marshal(v)
		require.NoError(t, err)
		return raw
	}
	id := int64(9007199254740993)
	key := bson.M{"_id": id}
	doc := encode(bson.D{
		{Key: "_id", Value: id},
		{Key: "value", Value: "one"},
	})
	pos := SnapshotPosition{At: bson.Timestamp{T: 10, I: 1}}
	snapshot := CollectionSnapshot{SnapshotPosition: pos, Documents: []bson.Raw{doc}}
	baseline, err := snapshot.Rows(4096)
	require.NoError(t, err)
	require.JSONEq(t, `{"_id":{"$numberLong":"9007199254740993"}}`, baseline.Documents[0]["document_key"].(string))
	require.JSONEq(t, `{"_id":{"$numberLong":"9007199254740993"},"value":"one"}`, baseline.Documents[0]["payload"].(string))
	replay, err := snapshot.Rows(4096)
	require.NoError(t, err)
	require.Equal(t, baseline.Documents, replay.Documents)
	snapshot.At.I++
	fresh, err := snapshot.Rows(4096)
	require.NoError(t, err)
	require.NotEqual(t, baseline.Documents[0]["event_id"], fresh.Documents[0]["event_id"])
	require.Equal(t, baseline.Documents[0]["document_key"], fresh.Documents[0]["document_key"])
	_, err = snapshot.Rows(10)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	changes := CollectionChanges{Next: ChangePosition{SnapshotPosition: pos, Token: encode(bson.M{"_data": "after"})}}
	for _, op := range []string{"insert", "replace", "update", "delete"} {
		event := bson.M{"_id": bson.M{"_data": "private" + op}, "clusterTime": bson.Timestamp{T: 11, I: 1}, "documentKey": key, "operationType": op}
		switch op {
		case "insert", "replace":
			event["fullDocument"] = doc
		case "update":
			event["updateDescription"] = bson.M{"updatedFields": bson.M{"value": "two"}}
		}
		changes.Events = append(changes.Events, encode(event))
	}
	all, err := changes.Rows(4096)
	require.NoError(t, err)
	require.Len(t, all.Documents, 4)
	require.Equal(t, "privatedelete", all.Next.Token.Lookup("_data").StringValue())
	require.Equal(t, baseline.Documents[0]["payload"], all.Documents[0]["payload"])
	require.JSONEq(t, `{"updatedFields":{"value":"two"}}`, all.Documents[2]["payload"].(string))
	require.Nil(t, all.Documents[3]["payload"])
	ids := map[any]bool{baseline.Documents[0]["event_id"]: true}
	for _, row := range all.Documents {
		require.Equal(t, baseline.Documents[0]["document_key"], row["document_key"])
		require.False(t, ids[row["event_id"]])
		ids[row["event_id"]] = true
	}
	body, err := json.Marshal(all)
	require.NoError(t, err)
	require.NotContains(t, string(body), "private")
	require.NotContains(t, string(body), "after")
	prefix, err := json.Marshal(all.Documents[:2])
	require.NoError(t, err)
	limited, err := changes.Rows(int64(len(prefix)))
	require.NoError(t, err)
	require.Equal(t, all.Documents[:2], limited.Documents)
	require.Equal(t, "privatereplace", limited.Next.Token.Lookup("_data").StringValue())
}

func TestCaptureCursorRoundTrip(t *testing.T) {
	t.Parallel()
	position := SnapshotPosition{Database: "sample", ReplicaSet: "rs", Collection: "items", CollectionID: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}, At: bson.Timestamp{T: 10, I: 1}}
	token, err := bson.Marshal(bson.D{
		{Key: "_data", Value: "original"},
		{Key: "_typeBits", Value: bson.Binary{Data: []byte{1, 2}}},
	})
	require.NoError(t, err)
	for _, raw := range []bson.Raw{nil, token} {
		rows := CaptureRows{Documents: []map[string]any{{}}, Next: ChangePosition{SnapshotPosition: position, Token: raw}}
		value, err := rows.Cursor()
		require.NoError(t, err)
		bound, err := json.Marshal(map[string]string{"cursor": value})
		require.NoError(t, err)
		decoded, err := decodeCaptureBound(bound)
		require.NoError(t, err)
		require.Equal(t, rows.Next, decoded.Position)
		require.Equal(t, int64(1), decoded.Count)
	}
	for _, bad := range []string{"", `{}`, `{"cursor":"broken"}`, `{"cursor":"AAAA","other":"1"}`} {
		_, err = decodeCaptureBound(json.RawMessage(bad))
		require.Error(t, err)
	}
}
