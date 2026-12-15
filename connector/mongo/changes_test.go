package mongo

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestChangesCommitOnlyConsumedEvents(t *testing.T) {
	t.Parallel()
	at := bson.Timestamp{T: 10, I: 1}
	after := bson.Timestamp{T: 10, I: 2}
	from := ChangePosition{SnapshotPosition: SnapshotPosition{At: at}}
	event := func(op string, ts bson.Timestamp, id string) bson.Raw {
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: bson.M{"_data": id}},
			{Key: "clusterTime", Value: ts},
			{Key: "operationType", Value: op},
			{Key: "documentKey", Value: bson.M{"_id": int64(9007199254740993)}},
		})
		require.NoError(t, err)
		return raw
	}
	first := event("insert", after, "a")
	second := event("update", after, "b")
	budget := int64(len(first))
	batch := CollectionChanges{Next: from}
	ok, err := batch.accept(event("insert", at, "snapshot"), from, &budget)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, batch.Events)
	require.Nil(t, batch.Next.Token)
	ok, err = batch.accept(first, from, &budget)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, budget)
	ok, err = batch.accept(second, from, &budget)
	require.NoError(t, err)
	require.False(t, ok)
	clear(first)
	require.Len(t, batch.Events, 1)
	require.Equal(t, "a", batch.Next.Token.Lookup("_data").StringValue())
	require.Equal(t, int64(9007199254740993), batch.Events[0].Lookup("documentKey", "_id").Int64())
	retry := CollectionChanges{Next: batch.Next}
	_, err = retry.accept(second, batch.Next, &budget)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	budget = 4096
	for _, op := range []string{"update", "replace", "delete"} {
		ok, err = retry.accept(event(op, after, op), batch.Next, &budget)
		require.NoError(t, err)
		require.True(t, ok)
	}
	require.Len(t, retry.Events, 3)
	for _, raw := range []bson.Raw{event("insert", at, "old"), event("rename", after, "rename"), event("invalidate", after, "invalidate"), event("drop", after, "drop"), {}} {
		_, err = retry.accept(raw, batch.Next, &budget)
		require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	}
	require.Equal(t, "delete", retry.Next.Token.Lookup("_data").StringValue())
}

func TestChangeHistoryLossRequiresReconciliation(t *testing.T) {
	t.Parallel()
	require.False(t, validResumeToken(bson.Raw{1}))
	require.False(t, validResumeToken(make(bson.Raw, 16385)))
	for _, code := range []int32{260, 280, 286} {
		require.Contains(t, xerror.PublicDetail(changeFailure(mongo.CommandError{Code: code})), "Reconcile")
	}
	require.ErrorIs(t, changeFailure(mongo.CommandError{Code: 13}), xerror.ExecutionFailed())
}
