package mongo

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSnapshotRequiresSameCollection(t *testing.T) {
	t.Parallel()
	pos := SnapshotPosition{ReplicaSet: "set", Database: "db", Collection: "items", CollectionID: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}, At: bson.Timestamp{T: 10, I: 1}}
	require.True(t, pos.matches(pos))
	for _, change := range []func(*SnapshotPosition){
		func(p *SnapshotPosition) { p.ReplicaSet = "other" },
		func(p *SnapshotPosition) { p.Database = "other" },
		func(p *SnapshotPosition) { p.Collection = "other" },
		func(p *SnapshotPosition) {
			p.CollectionID = bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("replacement-uuid")}
		},
		func(p *SnapshotPosition) { p.At = bson.Timestamp{} },
	} {
		prior := pos
		change(&prior)
		require.False(t, pos.matches(prior))
	}
}

func TestSnapshotStopsBeforeDispatch(t *testing.T) {
	t.Parallel()
	c := &Connector{}
	limits := types.ExecutionLimits{ReadOnly: true, MaxResultRows: 2, MaxResponseBytes: 2048, ConnectorTimeout: time.Second}
	_, err := c.ReadCollectionSnapshot(t.Context(), "system.users", nil, limits)
	require.Error(t, err)
	_, err = c.ReadCollectionSnapshot(sinkbinding.WithSinkExecution(t.Context()), "items", nil, limits)
	require.Error(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = c.ReadCollectionSnapshot(ctx, "items", nil, limits)
	require.ErrorIs(t, err, context.Canceled)
	limits.MaxResultRows = 0
	_, err = c.ReadCollectionSnapshot(t.Context(), "items", nil, limits)
	require.Error(t, err)
}

func TestSnapshotDiscardsPartialResults(t *testing.T) {
	t.Parallel()
	doc := bson.D{{Key: "_id", Value: int64(9007199254740993)}}
	raw, err := bson.Marshal(doc)
	require.NoError(t, err)
	full := int64(2 * len(raw))
	for _, tc := range []struct {
		name   string
		rows   int
		bytes  int64
		second bson.D
		fail   error
	}{
		{"exact", 2, full, doc, nil},
		{"rows", 1, full, doc, xerror.ExecutionRowLimitExceeded()},
		{"bytes", 2, full - 1, doc, xerror.ExecutionResponseSizeExceeded()},
		{"missing key", 2, full, bson.D{}, xerror.ExecutionFailed()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cursor, err := mongo.NewCursorFromDocuments([]any{doc, tc.second}, nil, nil)
			require.NoError(t, err)
			out, err := collectSnapshot(t.Context(), cursor, SnapshotPosition{At: bson.Timestamp{T: 10}}, types.ExecutionLimits{MaxResultRows: tc.rows, MaxResponseBytes: tc.bytes})
			if tc.fail != nil {
				require.ErrorIs(t, err, tc.fail)
				require.Nil(t, out)
				return
			}
			require.NoError(t, err)
			require.Len(t, out.Documents, 2)
			require.Equal(t, int64(9007199254740993), out.Documents[0].Lookup("_id").Int64())
		})
	}
	require.Contains(t, xerror.PublicDetail(snapshotFailure(mongo.CommandError{Code: 239})), "expired")
}
