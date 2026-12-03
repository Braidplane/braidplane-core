package e2e

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	mongoconnector "github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestDelegatedMutationsUseExistingCollection(t *testing.T) {
	cfg, creds := testMongoConfig(), testMongoCredentials()
	cfg.Database = "core308connectorwrite"
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	owner, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true).
		SetAuth(options.Credential{AuthSource: cfg.AuthDatabase, Username: creds.Username, Password: creds.Password}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Disconnect(context.WithoutCancel(t.Context()))) })
	const collection = "guarded_mutations"
	require.NoError(t, owner.Database(cfg.Database).CreateCollection(t.Context(), collection))
	guard := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
	ctx := sinkbinding.WithSinkExecution(guard)
	conn, err := mongoconnector.New(guard, cfg, creds)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	_, err = conn.Execute(guard, json.RawMessage(`{"operation":"insert_one","collection":"`+collection+`","document":{"_id":"out-of-sink"}}`), nil)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	for _, tc := range []struct {
		operation, fields string
		check             func(*testing.T, *result.MongoDBResult)
	}{
		{"insert_one", `,"document":{"_id":"one","active":true}`, func(t *testing.T, r *result.MongoDBResult) { require.Equal(t, "one", r.InsertedID) }},
		{"insert_many", `,"documents":[{"_id":"two","active":true},{"_id":"three","active":true}]`, func(t *testing.T, r *result.MongoDBResult) {
			require.Equal(t, []any{"two", "three"}, r.InsertedIDs)
		}},
		{"update_one", `,"filter":{"_id":"one"},"update":{"$set":{"active":false}}`, func(t *testing.T, r *result.MongoDBResult) {
			require.EqualValues(t, 1, *r.MatchedCount)
			require.EqualValues(t, 1, *r.ModifiedCount)
		}},
		{"update_many", `,"filter":{"active":true},"update":{"$set":{"active":false}}`, func(t *testing.T, r *result.MongoDBResult) {
			require.EqualValues(t, 2, *r.MatchedCount)
			require.EqualValues(t, 2, *r.ModifiedCount)
		}},
		{"delete_one", `,"filter":{"_id":"one"}`, func(t *testing.T, r *result.MongoDBResult) { require.EqualValues(t, 1, *r.DeletedCount) }},
		{"delete_many", `,"filter":{"active":false}`, func(t *testing.T, r *result.MongoDBResult) { require.EqualValues(t, 2, *r.DeletedCount) }},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			statement := json.RawMessage(`{"operation":"` + tc.operation + `","collection":"` + collection + `"` + tc.fields + `}`)
			got, err := conn.Execute(ctx, statement, nil)
			require.NoError(t, err)
			require.NoError(t, got.Error())
			payload, ok := got.MongoDB()
			require.True(t, ok)
			tc.check(t, payload)
		})
	}
	count, err := owner.Database(cfg.Database).Collection(collection).CountDocuments(t.Context(), bson.D{})
	require.NoError(t, err)
	require.Zero(t, count)
	missing, err := conn.Execute(ctx, json.RawMessage(`{"operation":"insert_one","collection":"guarded_missing","document":{"_id":"unexpected"}}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, missing.Error(), xerror.SourceQueryInvalid())
	names, err := owner.Database(cfg.Database).ListCollectionNames(t.Context(), bson.D{{Key: "name", Value: "guarded_missing"}})
	require.NoError(t, err)
	require.Empty(t, names)
}
