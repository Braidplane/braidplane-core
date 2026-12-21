package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	mongoconnector "github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/as"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func connectorPort() int {
	return depsports.MongoConnectorPort()
}

func testMongoConfig() mongoconnector.Config {
	return mongoconnector.Config{
		Host:              "127.0.0.1",
		Port:              connectorPort(),
		Database:          "braidplane",
		AuthDatabase:      "admin",
		ConnectTimeout:    5,
		AllowPrivateHosts: true,
	}
}

func testMongoCredentials() mongoconnector.Credentials {
	return mongoconnector.Credentials{
		Username: "root",
		Password: "rootpass",
	}
}

func executeMongo(
	ctx context.Context,
	conn *mongoconnector.Connector,
	query map[string]any,
	params map[string]any,
) (any, error) {
	return executeMongoWithLimits(ctx, conn, query, params, types.ExecutionLimits{})
}

func executeMongoWithLimits(
	ctx context.Context,
	conn *mongoconnector.Connector,
	query map[string]any,
	params map[string]any,
	limits types.ExecutionLimits,
) (any, error) {
	queryData, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}

	return executeMongoRawWithLimits(ctx, conn, queryData, params, limits)
}

func executeMongoRaw(
	ctx context.Context,
	conn *mongoconnector.Connector,
	queryData []byte,
	params map[string]any,
) (any, error) {
	return executeMongoRawWithLimits(ctx, conn, queryData, params, types.ExecutionLimits{})
}

func executeMongoRawWithLimits(
	ctx context.Context,
	conn *mongoconnector.Connector,
	queryData []byte,
	params map[string]any,
	limits types.ExecutionLimits,
) (any, error) {
	// These fixture parameters have no saved scalar declaration.
	typedParams := make(map[string]types.TypedParam, len(params))
	for name, value := range params {
		typedParams[name] = types.TypedParam{
			Value: value,
		}
	}

	// Pass the query statement (now polymorphic without envelope) directly to the connector
	execResult, err := conn.Execute(ctx, queryData, typedParams, limits)
	if err != nil {
		return nil, err
	}

	if execResult.Error() != nil {
		return nil, execResult.Error()
	}

	mongoResult, ok := execResult.MongoDB()
	if !ok {
		return nil, fmt.Errorf("expected MongoDB result, got: %s", execResult.Type())
	}

	// Convert MongoDBResult to a map for consistent test assertions
	resultMap := make(map[string]any)
	resultMap["operationType"] = mongoResult.OperationType

	if mongoResult.Documents != nil {
		resultMap["documents"] = mongoResult.Documents
	}
	if mongoResult.DocumentCount != nil {
		resultMap["documentCount"] = float64(
			*mongoResult.DocumentCount,
		) // Convert to float64 for test compatibility
	}
	if mongoResult.InsertedID != nil {
		resultMap["insertedId"] = mongoResult.InsertedID
	}
	if mongoResult.InsertedIDs != nil {
		resultMap["insertedIds"] = mongoResult.InsertedIDs
	}
	if mongoResult.InsertedCount != nil {
		resultMap["insertedCount"] = float64(
			*mongoResult.InsertedCount,
		) // Convert to float64 for test compatibility
	}
	if mongoResult.MatchedCount != nil {
		resultMap["matchedCount"] = float64(
			*mongoResult.MatchedCount,
		) // Convert to float64 for test compatibility
	}
	if mongoResult.ModifiedCount != nil {
		resultMap["modifiedCount"] = float64(
			*mongoResult.ModifiedCount,
		) // Convert to float64 for test compatibility
	}
	if mongoResult.DeletedCount != nil {
		resultMap["deletedCount"] = float64(
			*mongoResult.DeletedCount,
		) // Convert to float64 for test compatibility
	}
	if mongoResult.UpsertedID != nil {
		resultMap["upsertedId"] = mongoResult.UpsertedID
	}
	if mongoResult.UpsertedCount != nil {
		resultMap["upsertedCount"] = float64(
			*mongoResult.UpsertedCount,
		) // Convert to float64 for test compatibility
	}

	return resultMap, nil
}

func TestMongoDBConnector(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	tests := []struct {
		name        string
		config      mongoconnector.Config
		credentials mongoconnector.Credentials
		assertErr   func(t *testing.T, err error)
	}{
		{
			name:        "ValidConfigCreatesConnector",
			config:      testMongoConfig(),
			credentials: testMongoCredentials(),
		},
		{
			name: "MissingHostReturnsError",
			config: mongoconnector.Config{
				Host:         "",
				Port:         connectorPort(),
				Database:     "braidplane",
				AuthDatabase: "admin",
			},
			credentials: testMongoCredentials(),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "host is required")
			},
		},
		{
			name: "MissingPortReturnsError",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              0,
				Database:          "braidplane",
				AuthDatabase:      "admin",
				AllowPrivateHosts: true,
			},
			credentials: testMongoCredentials(),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "port is required")
			},
		},
		{
			name: "MissingDatabaseReturnsError",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              connectorPort(),
				Database:          "",
				AuthDatabase:      "admin",
				AllowPrivateHosts: true,
			},
			credentials: testMongoCredentials(),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "database is required")
			},
		},
		{
			name: "MissingUsernameReturnsError",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              connectorPort(),
				Database:          "braidplane",
				AuthDatabase:      "admin",
				AllowPrivateHosts: true,
			},
			credentials: mongoconnector.Credentials{Username: "", Password: "rootpass"},
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "username is required")
			},
		},
		{
			name: "MissingPasswordReturnsError",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              connectorPort(),
				Database:          "braidplane",
				AuthDatabase:      "admin",
				AllowPrivateHosts: true,
			},
			credentials: mongoconnector.Credentials{Username: "root", Password: ""},
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "password is required")
			},
		},
		{
			name: "InvalidCredentialsReturnsError",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              connectorPort(),
				Database:          "braidplane",
				AuthDatabase:      "admin",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			credentials: mongoconnector.Credentials{Username: "root", Password: "wrongpassword"},
			assertErr: func(t *testing.T, err error) {
				require.ErrorIs(t, err, xerror.InvalidCredentials())
			},
		},
		{
			name: "DefaultAuthDatabaseUsesAdmin",
			config: mongoconnector.Config{
				Host:              "127.0.0.1",
				Port:              connectorPort(),
				Database:          "braidplane",
				AuthDatabase:      "",
				ConnectTimeout:    5,
				AllowPrivateHosts: true,
			},
			credentials: testMongoCredentials(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), tt.config, tt.credentials)

			if tt.assertErr != nil {
				tt.assertErr(t, err)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, conn, "connector should be created")

			err = conn.TestConnection(ctx)
			require.NoError(t, err)

			err = conn.Close()
			require.NoError(t, err)
		})
	}
}

func TestMongoDBFindWithOrderedSortAndKeyset(t *testing.T) {
	if testing.Short() {
		t.Skip("requires an isolated MongoDB provider")
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(transportsecurity.WithPlaintext(t.Context()), 20*time.Second)
	defer cancel()
	config := testMongoConfig()
	// Schema discovery samples every collection in the shared fixture database.
	config.Database += "_ordered_sort"
	conn, err := mongoconnector.New(ctx, config, testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	collection := fmt.Sprintf("ordered_sort_%d", time.Now().UnixNano())

	insert := func(records ...map[string]any) {
		_, err := executeMongo(ctx, conn, map[string]any{"collection": collection, "operation": "insert_many", "documents": records}, nil)
		require.NoError(t, err)
	}
	find := func(filter map[string]any) []map[string]any {
		payload, err := executeMongo(ctx, conn, map[string]any{
			"collection": collection, "operation": "find", "limit_value": 2, "filter": filter,
			"sort_fields": []map[string]any{{"field": "rank", "direction": 1}, {"field": "_id", "direction": -1}},
		}, nil)
		require.NoError(t, err)
		return as.Must[[]map[string]any](t, as.Must[map[string]any](t, payload)["documents"])
	}
	insert(map[string]any{"_id": "a", "rank": 2}, map[string]any{"_id": "b", "rank": 1},
		map[string]any{"_id": "c", "rank": 1}, map[string]any{"_id": "z", "rank": 3})
	defer func() {
		_, err := executeMongo(ctx, conn, map[string]any{
			"collection": collection, "operation": "delete_many", "filter": map[string]any{"rank": map[string]any{"$gte": 1}},
		}, nil)
		assert.NoError(t, err)
	}()
	first := find(map[string]any{})
	require.Len(t, first, 2)
	require.Equal(t, "c", first[0]["_id"])
	require.Equal(t, "b", first[1]["_id"])
	insert(map[string]any{"_id": "d", "rank": 1}, map[string]any{"_id": "aa", "rank": 2})
	second := find(map[string]any{"$or": []map[string]any{
		{"rank": map[string]any{"$gt": first[1]["rank"]}},
		{"rank": first[1]["rank"], "_id": map[string]any{"$lt": first[1]["_id"]}},
	}})
	require.Len(t, second, 2)
	require.Equal(t, "aa", second[0]["_id"])
	require.Equal(t, "a", second[1]["_id"])
}

func TestMongoDBUpdatePreservesInt64Literals(t *testing.T) {
	if testing.Short() {
		t.Skip("requires MongoDB")
	}
	t.Parallel()
	ctx := t.Context()
	cfg, creds := testMongoConfig(), testMongoCredentials()
	cfg.Database += "_integer_literals"
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	owner, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true).
		SetAuth(options.Credential{AuthSource: cfg.AuthDatabase, Username: creds.Username, Password: creds.Password}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Disconnect(context.WithoutCancel(ctx))) })
	docs := owner.Database(cfg.Database).Collection(fmt.Sprintf("orders_%d", time.Now().UnixNano()))
	t.Cleanup(func() { require.NoError(t, docs.Drop(context.WithoutCancel(ctx))) })
	const target = int64(1<<53 + 1)
	_, err = docs.InsertMany(ctx, []bson.M{{"_id": target - 1}, {"_id": target}})
	require.NoError(t, err)
	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), cfg, creds)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	_, err = executeMongo(ctx, conn, map[string]any{
		"collection": docs.Name(),
		"operation":  "update_one",
		"filter":     bson.M{"_id": target},
		"update":     bson.M{"$set": bson.M{"reference": target + 2}},
	}, nil)
	require.NoError(t, err)
	var changed, neighbor bson.M
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": target}).Decode(&changed))
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": target - 1}).Decode(&neighbor))
	require.Equal(t, bson.M{"_id": target, "reference": target + 2}, changed)
	require.Equal(t, bson.M{"_id": target - 1}, neighbor)
}

func TestMongoDBPipelineUpdateWarnsWhenOnlySomeDocumentsChanged(t *testing.T) {
	if testing.Short() {
		t.Skip("requires MongoDB")
	}
	t.Parallel()
	ctx := t.Context()
	cfg, creds := testMongoConfig(), testMongoCredentials()
	// This test creates an index before inserting documents. Keep it out of schema discovery's fixture database.
	cfg.Database += "_partial_update"
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	owner, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true).
		SetAuth(options.Credential{AuthSource: cfg.AuthDatabase, Username: creds.Username, Password: creds.Password}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Disconnect(context.WithoutCancel(ctx))) })
	collection := fmt.Sprintf("e2e_partial_update_%d", time.Now().UnixNano())
	documents := owner.Database(cfg.Database).Collection(collection)
	t.Cleanup(func() { require.NoError(t, documents.Drop(context.WithoutCancel(ctx))) })
	_, err = documents.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "value", Value: 1}}, Options: options.Index().SetUnique(true)})
	require.NoError(t, err)
	_, err = documents.InsertMany(ctx, []bson.M{{"_id": "first", "value": "a"}, {"_id": "second", "value": "b"}})
	require.NoError(t, err)
	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), cfg, creds)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	sink := sinkbinding.WithSinkExecution(ctx)
	operation := map[string]any{
		"collection": collection,
		"operation":  "update_one",
		"filter":     bson.M{"_id": "first"},
		"update":     bson.M{"$set": bson.M{"value": "b"}},
	}
	_, err = executeMongo(sink, conn, operation, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, writegate.ErrAcknowledgementUncertain)

	operation["operation"] = "update_many"
	operation["filter"] = bson.M{"_id": bson.M{"$in": []string{"first", "second"}}}
	operation["update"] = bson.M{"$set": bson.M{"value": "collision"}}
	_, err = executeMongo(sink, conn, operation, nil)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.Contains(t, xerror.PublicDetail(err), "may have changed some documents")
	count, err := documents.CountDocuments(ctx, bson.M{"value": "collision"})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)

	_, err = documents.UpdateOne(ctx, bson.M{"value": "collision"}, bson.M{"$set": bson.M{"value": "reset"}})
	require.NoError(t, err)
	_, err = executeMongo(ctx, conn, operation, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
}

func TestMongoDBConnectorExecuteLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	require.NotNil(t, conn, "connector should be created")
	defer func() { _ = conn.Close() }()

	collection := fmt.Sprintf("e2e_execute_%d", time.Now().UnixNano())

	// Clean up any existing documents in the collection before starting the test
	_, _ = executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_many",
		"filter":     map[string]any{},
	}, nil)

	seedManyResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "insert_many",
		"documents": []map[string]any{
			{"sku": "A-1", "category": "tools", "status": "draft", "qty": 10},
			{"sku": "A-2", "category": "tools", "status": "pending", "qty": 20},
			{"sku": "A-3", "category": "office", "status": "pending", "qty": 30},
		},
	}, nil)
	require.NoError(t, err)
	seedManyMap := as.Must[map[string]any](t, seedManyResult)
	assert.InEpsilon(t, 3.0, seedManyMap["insertedCount"], 0.000001)
	insertedIDs := as.Must[[]any](t, seedManyMap["insertedIds"])
	assert.Len(t, insertedIDs, 3)

	seedOneResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "insert_one",
		"document": map[string]any{
			"sku":      "A-4",
			"category": "tools",
			"status":   "archived",
			"qty":      40,
		},
	}, nil)
	require.NoError(t, err)
	seedOneMap := as.Must[map[string]any](t, seedOneResult)
	_, insertedIDExists := seedOneMap["insertedId"]
	assert.True(t, insertedIDExists)

	updateOneResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "update_one",
		"filter":     map[string]any{"sku": "A-1"},
		"update":     map[string]any{"$set": map[string]any{"qty": 15}},
	}, nil)
	require.NoError(t, err)
	updateOneMap := as.Must[map[string]any](t, updateOneResult)
	assert.InEpsilon(t, 1.0, updateOneMap["matchedCount"], 0.000001)
	assert.InEpsilon(t, 1.0, updateOneMap["modifiedCount"], 0.000001)

	updateManyResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "update_many",
		"filter":     map[string]any{"category": "tools"},
		"update":     map[string]any{"$set": map[string]any{"status": "active"}},
	}, nil)
	require.NoError(t, err)
	updateManyMap := as.Must[map[string]any](t, updateManyResult)
	assert.InEpsilon(t, 3.0, updateManyMap["matchedCount"], 0.000001)
	assert.InEpsilon(t, 3.0, updateManyMap["modifiedCount"], 0.000001)

	findResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "find",
		"filter":     map[string]any{"status": "active"},
		"projection": map[string]any{"_id": 0, "sku": 1, "status": 1, "qty": 1},
		"sort":       map[string]any{"sku": 1},
	}, nil)
	require.NoError(t, err)
	findResultMap := as.Must[map[string]any](t, findResult)
	findDocs := as.Must[[]map[string]any](t, findResultMap["documents"])
	assert.Len(t, findDocs, 3)
	firstFind := as.Must[map[string]any](t, findDocs[0])
	assert.Equal(t, "A-1", firstFind["sku"])
	assert.Equal(t, "active", firstFind["status"])
	assert.InEpsilon(t, float64(15), firstFind["qty"], 0.000001)

	aggregateResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "aggregate",
		"pipeline": []any{
			map[string]any{
				"$group": map[string]any{"_id": "$status", "count": map[string]any{"$sum": 1}},
			},
			map[string]any{"$sort": map[string]any{"_id": 1}},
		},
	}, nil)
	require.NoError(t, err)
	aggResultMap := as.Must[map[string]any](t, aggregateResult)
	aggDocs := as.Must[[]map[string]any](t, aggResultMap["documents"])
	assert.Len(t, aggDocs, 2)
	firstAgg := as.Must[map[string]any](t, aggDocs[0])
	secondAgg := as.Must[map[string]any](t, aggDocs[1])
	assert.Equal(t, "active", firstAgg["_id"])
	assert.InEpsilon(t, float64(3), firstAgg["count"], 0.000001)
	assert.Equal(t, "pending", secondAgg["_id"])
	assert.InEpsilon(t, float64(1), secondAgg["count"], 0.000001)

	countResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "count_documents",
		"filter":     map[string]any{"status": "active"},
	}, nil)
	require.NoError(t, err)
	countMap := as.Must[map[string]any](t, countResult)
	assert.InEpsilon(t, float64(3), countMap["documentCount"], 0.000001)

	deleteOneResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_one",
		"filter":     map[string]any{"sku": "A-2"},
	}, nil)
	require.NoError(t, err)
	deleteOneMap := as.Must[map[string]any](t, deleteOneResult)
	assert.InEpsilon(t, float64(1), deleteOneMap["deletedCount"], 0.000001)

	deleteManyResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_many",
		"filter":     map[string]any{"status": "pending"},
	}, nil)
	require.NoError(t, err)
	deleteManyMap := as.Must[map[string]any](t, deleteManyResult)
	assert.InEpsilon(t, float64(1), deleteManyMap["deletedCount"], 0.000001)

	finalCountResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "count_documents",
		"filter":     map[string]any{},
	}, nil)
	require.NoError(t, err)
	finalCountMap := as.Must[map[string]any](t, finalCountResult)
	assert.InEpsilon(t, float64(2), finalCountMap["documentCount"], 0.000001)
}

func TestMongoDBConnectorExecute_ReturnsRowLimitViolation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	collection := fmt.Sprintf("e2e_row_limit_%d", time.Now().UnixNano())
	_, _ = executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_many",
		"filter":     map[string]any{},
	}, nil)

	_, err = executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "insert_many",
		"documents": []map[string]any{
			{"sku": "RL-1", "status": "active"},
			{"sku": "RL-2", "status": "active"},
		},
	}, nil)
	require.NoError(t, err)

	_, err = executeMongoWithLimits(
		ctx,
		conn,
		map[string]any{
			"collection": collection,
			"operation":  "find",
			"filter":     map[string]any{"status": "active"},
			"projection": map[string]any{"_id": 0, "sku": 1},
			"sort":       map[string]any{"sku": 1},
		},
		nil,
		types.ExecutionLimits{MaxResultRows: 1},
	)
	require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
}

func TestMongoDBConnectorExecute_SupportsExactPlaceholderDocumentsPayload(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	collection := fmt.Sprintf("e2e_execute_placeholder_%d", time.Now().UnixNano())

	_, _ = executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_many",
		"filter":     map[string]any{},
	}, nil)

	insertResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "insert_many",
		"documents":  "{{payload}}",
	}, map[string]any{
		"payload": []map[string]any{
			{"sku": "B-1", "status": "active", "qty": 10},
			{"sku": "B-2", "status": "active", "qty": 20},
		},
	})
	require.NoError(t, err)
	insertMap := as.Must[map[string]any](t, insertResult)
	assert.InEpsilon(t, 2.0, insertMap["insertedCount"], 0.000001)

	findResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "find",
		"filter":     map[string]any{"status": "active"},
		"projection": map[string]any{"_id": 0, "sku": 1, "qty": 1},
		"sort":       map[string]any{"sku": 1},
	}, nil)
	require.NoError(t, err)
	findMap := as.Must[map[string]any](t, findResult)
	findDocs := as.Must[[]map[string]any](t, findMap["documents"])
	assert.Len(t, findDocs, 2)
	assert.Equal(t, "B-1", findDocs[0]["sku"])
	assert.InEpsilon(t, float64(10), findDocs[0]["qty"], 0.000001)
	assert.Equal(t, "B-2", findDocs[1]["sku"])
	assert.InEpsilon(t, float64(20), findDocs[1]["qty"], 0.000001)
}

func TestMongoDBConnectorExecute_SupportsExactPlaceholderFilterUpdateAndPipelinePayloads(
	t *testing.T,
) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	collection := fmt.Sprintf("e2e_execute_placeholder_ops_%d", time.Now().UnixNano())

	_, _ = executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "delete_many",
		"filter":     map[string]any{},
	}, nil)

	seedResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "insert_many",
		"documents": []map[string]any{
			{"sku": "C-1", "category": "tools", "status": "pending", "qty": 10},
			{"sku": "C-2", "category": "tools", "status": "pending", "qty": 20},
			{"sku": "C-3", "category": "office", "status": "pending", "qty": 30},
		},
	}, nil)
	require.NoError(t, err)
	seedMap := as.Must[map[string]any](t, seedResult)
	assert.InEpsilon(t, 3.0, seedMap["insertedCount"], 0.000001)

	findResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "find",
		"filter":     "{{filter}}",
		"projection": map[string]any{"_id": 0, "sku": 1, "category": 1},
		"sort":       map[string]any{"sku": 1},
	}, map[string]any{
		"filter": map[string]any{"category": "tools"},
	})
	require.NoError(t, err)
	findMap := as.Must[map[string]any](t, findResult)
	findDocs := as.Must[[]map[string]any](t, findMap["documents"])
	assert.Len(t, findDocs, 2)
	assert.Equal(t, "C-1", findDocs[0]["sku"])
	assert.Equal(t, "tools", findDocs[0]["category"])
	assert.Equal(t, "C-2", findDocs[1]["sku"])
	assert.Equal(t, "tools", findDocs[1]["category"])

	updateResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "update_many",
		"filter":     "{{filter}}",
		"update":     "{{update}}",
	}, map[string]any{
		"filter": map[string]any{"category": "tools"},
		"update": map[string]any{"$set": map[string]any{"status": "active"}},
	})
	require.NoError(t, err)
	updateMap := as.Must[map[string]any](t, updateResult)
	assert.InEpsilon(t, 2.0, updateMap["matchedCount"], 0.000001)
	assert.InEpsilon(t, 2.0, updateMap["modifiedCount"], 0.000001)

	aggregateResult, err := executeMongo(ctx, conn, map[string]any{
		"collection": collection,
		"operation":  "aggregate",
		"pipeline":   "{{pipeline}}",
	}, map[string]any{
		"pipeline": []any{
			map[string]any{"$match": map[string]any{"status": "active"}},
			map[string]any{
				"$group": map[string]any{"_id": "$status", "count": map[string]any{"$sum": 1}},
			},
		},
	})
	require.NoError(t, err)
	aggregateMap := as.Must[map[string]any](t, aggregateResult)
	aggregateDocs := as.Must[[]map[string]any](t, aggregateMap["documents"])
	assert.Len(t, aggregateDocs, 1)
	assert.Equal(t, "active", aggregateDocs[0]["_id"])
	assert.InEpsilon(t, float64(2), aggregateDocs[0]["count"], 0.000001)
}

// Sequential execution required: shares ctx and conn across subtests
func TestMongoDBConnectorExecuteErrorPaths(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	require.NotNil(t, conn, "connector should be created")
	defer func() { _ = conn.Close() }()

	collection := fmt.Sprintf("e2e_execute_errors_%d", time.Now().UnixNano())

	tests := []struct {
		name      string
		queryData []byte
		assertErr func(t *testing.T, err error)
	}{
		{
			name:      "InvalidJSON",
			queryData: []byte(`{"collection":"x",`),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "invalid MongoDB query data")
			},
		},
		{
			name:      "MissingCollection",
			queryData: []byte(`{"operation":"find"}`),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "must specify a collection")
			},
		},
		{
			name:      "MissingOperation",
			queryData: fmt.Appendf(nil, `{"collection":"%s"}`, collection),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "must specify an operation")
			},
		},
		{
			name:      "UnsupportedNumericOperation",
			queryData: fmt.Appendf(nil, `{"collection":"%s","operation":999}`, collection),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "invalid MongoDB query data")
			},
		},
		{
			name: "FindInvalidFilter",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"find","filter":{"x":{"$bad":1}}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "MongoDB find failed")
			},
		},
		{
			name: "AggregateInvalidStage",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"aggregate","pipeline":[{"$badStage":{}}]}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "MongoDB aggregate failed")
			},
		},
		{
			name: "CountInvalidFilter",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"count_documents","filter":{"x":{"$bad":1}}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "MongoDB countDocuments failed")
			},
		},
		{
			name:      "InsertOneMissingDocument",
			queryData: fmt.Appendf(nil, `{"collection":"%s","operation":"insert_one"}`, collection),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "insertOne operation requires a document field")
			},
		},
		{
			name: "InsertManyMissingDocuments",
			queryData: fmt.Appendf(
				nil,
				`{"collection":"%s","operation":"insert_many"}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "insertMany operation requires a documents field")
			},
		},
		{
			name: "UpdateOneMissingUpdate",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"update_one","filter":{"k":"v"}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "updateOne operation requires an update field")
			},
		},
		{
			name: "UpdateManyMissingUpdate",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"update_many","filter":{"k":"v"}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "updateMany operation requires an update field")
			},
		},
		{
			name: "DeleteOneInvalidFilter",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"delete_one","filter":{"x":{"$bad":1}}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "MongoDB deleteOne failed")
			},
		},
		{
			name: "DeleteManyInvalidFilter",
			queryData: fmt.Appendf(nil,
				`{"collection":"%s","operation":"delete_many","filter":{"x":{"$bad":1}}}`,
				collection,
			),
			assertErr: func(t *testing.T, err error) {
				require.ErrorContains(t, err, "MongoDB deleteMany failed")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, execErr := executeMongoRaw(ctx, conn, tt.queryData, nil)
			tt.assertErr(t, execErr)
		})
	}
}

func TestMongoDBConnectorExecute_ReturnsErrWhenExactPlaceholderResolvesToUnsupportedValue(
	t *testing.T,
) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = executeMongoRaw(
		ctx,
		conn,
		[]byte(`{"collection":"users","operation":"aggregate","pipeline":"{{pipeline}}"}`),
		map[string]any{"pipeline": make(chan int)},
	)
	require.ErrorContains(t, err, "unsupported type: chan int")
}

func TestMongoDBConnectorExecute_ReturnsErrWhenStructuredFieldResolvesToNull(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	_, err = executeMongoRaw(
		ctx,
		conn,
		[]byte(`{"collection":"users","operation":"aggregate","pipeline":"{{pipeline}}"}`),
		map[string]any{"pipeline": nil},
	)
	require.ErrorContains(t, err, `MongoDB field "pipeline" must not resolve to null`)
}

func TestMongoDBConnectorConcurrentOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	require.NotNil(t, conn, "connector should be created")
	defer func() { _ = conn.Close() }()

	done := make(chan error, 10)
	for range 10 {
		go func() {
			testCtx, testCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer testCancel()
			done <- conn.TestConnection(testCtx)
		}()
	}

	for range 10 {
		err := <-done
		require.NoError(t, err)
	}
}

func TestMongoDBConnectorCloseIdempotent(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	require.NotNil(t, conn, "connector should be created")

	err = conn.Close()
	require.NoError(t, err)

	err = conn.Close()
	require.NoError(t, err)
}

func TestMongoDBConnectorIntrospectSchema(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}

	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	require.NotNil(t, conn, "connector should be created")
	defer func() { _ = conn.Close() }()

	schema, err := conn.IntrospectSchema(ctx)
	require.NoError(t, err)
	require.NotNil(t, schema, "schema should be returned")
	assert.GreaterOrEqual(
		t,
		len(schema.Collections),
		4,
		"schema should expose at least seeded collections",
	)

	collectionMap := make(map[string]*mongoconnector.Collection)
	for i := range schema.Collections {
		collectionMap[schema.Collections[i].Name] = &schema.Collections[i]
	}

	expectedCollections := []string{"users", "products", "orders", "analytics"}
	for _, collectionName := range expectedCollections {
		collection, exists := collectionMap[collectionName]
		assert.True(t, exists, "collection %s should exist", collectionName)
		if exists {
			assert.NotEmpty(
				t,
				collection.Fields,
				"collection %s should expose fields",
				collectionName,
			)
		}
	}

	usersCollection, usersExists := collectionMap["users"]
	require.True(t, usersExists, "users collection should exist")
	userFields := make(map[string]mongoconnector.FieldType)
	for _, field := range usersCollection.Fields {
		userFields[field.Name] = field.Type
	}
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["_id"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["email"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["fullName"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["age"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["isActive"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["balance"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["preferences"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, userFields["tags"])

	productsCollection, productsExists := collectionMap["products"]
	require.True(t, productsExists, "products collection should exist")
	productFields := make(map[string]mongoconnector.FieldType)
	for _, field := range productsCollection.Fields {
		productFields[field.Name] = field.Type
	}
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, productFields["_id"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, productFields["sku"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, productFields["name"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, productFields["price"])
	assert.NotEqual(t, mongoconnector.FieldTypeUnknown, productFields["metadata"])

	analyticsCollection, analyticsExists := collectionMap["analytics"]
	require.True(t, analyticsExists, "analytics collection should exist")
	analyticsFields := make(map[string]mongoconnector.FieldType)
	for _, field := range analyticsCollection.Fields {
		analyticsFields[field.Name] = field.Type
	}
	assert.Equal(t, mongoconnector.FieldTypeMixed, analyticsFields["value"])

	for _, collection := range schema.Collections {
		assert.NotEmpty(t, collection.Name, "collection name should not be empty")
		assert.NotEmpty(
			t,
			collection.Fields,
			"collection %s should contain fields",
			collection.Name,
		)
		for _, field := range collection.Fields {
			assert.NotEmpty(t, field.Name, "field name should not be empty")
			assert.NotEqual(t, mongoconnector.FieldTypeUnknown, field.Type)
		}
	}
}

func TestPipelineUpsertManyByStringKey(t *testing.T) {
	if testing.Short() {
		t.Skip("requires MongoDB")
	}
	t.Parallel()
	ctx := t.Context()
	cfg, creds := testMongoConfig(), testMongoCredentials()
	cfg.Database += "_upsert"
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	owner, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true).
		SetAuth(options.Credential{AuthSource: cfg.AuthDatabase, Username: creds.Username, Password: creds.Password}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Disconnect(context.WithoutCancel(ctx))) })
	collection := fmt.Sprintf("orders_%d", time.Now().UnixNano())
	require.NoError(t, owner.Database(cfg.Database).CreateCollection(ctx, collection,
		options.CreateCollection().SetCollation(&options.Collation{Locale: "en", Strength: 2})))
	docs := owner.Database(cfg.Database).Collection(collection)
	t.Cleanup(func() { require.NoError(t, docs.Drop(context.WithoutCancel(ctx))) })
	_, err = docs.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "value", Value: 1}}, Options: options.Index().SetUnique(true)})
	require.NoError(t, err)
	_, err = docs.InsertOne(ctx, bson.M{"_id": "old", "value": "before", "keep": true})
	require.NoError(t, err)
	conn, err := mongoconnector.New(transportsecurity.WithPlaintext(ctx), cfg, creds)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	sink := sinkbinding.WithSinkExecution(ctx)
	op := map[string]any{"collection": collection, "operation": "upsert_many", "key_field": "sku", "documents": "{{input}}"}
	overflow := map[string]any{"input": []map[string]any{
		{"sku": "first", "value": "valid"},
		{"sku": "wide", "value": uint64(1<<64 - 1)},
	}}
	guarded := writegate.WithBeforeWrite(sink, func(context.Context) error {
		t.Fatal("an invalid batch reached the write guard")
		return nil
	})
	_, err = executeMongo(guarded, conn, op, overflow)
	require.ErrorIs(t, err, writegate.ErrPreparationFailed)
	count, err := docs.CountDocuments(ctx, bson.M{})
	require.NoError(t, err)
	require.Equal(t, int64(1), count)

	params := map[string]any{"input": []map[string]any{{"sku": "old", "value": "after"}, {"sku": "new", "value": "added"}}}
	_, err = executeMongo(ctx, conn, op, params)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Query))
	_, err = executeMongoWithLimits(sink, conn, op, params, types.ExecutionLimits{ReadOnly: true})
	require.ErrorIs(t, err, xerror.DataSourceReadOnly())
	blocked := writegate.WithBeforeWrite(sink, func(context.Context) error { return writegate.ErrSkipped })
	_, err = executeMongo(blocked, conn, op, params)
	require.ErrorIs(t, err, writegate.ErrSkipped)
	require.True(t, writegate.IsUndispatched(err))
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "old", "value": "before"}).Err())
	for attempt := 0; attempt < 2; attempt++ {
		v, err := executeMongo(sink, conn, op, params)
		require.NoError(t, err)
		counts := as.Must[map[string]any](t, v)
		require.InDelta(t, float64(1+attempt), counts["matchedCount"], 0)
		require.InDelta(t, float64(1-attempt), counts["modifiedCount"], 0)
		require.InDelta(t, float64(1-attempt), counts["upsertedCount"], 0)
	}
	var existing bson.M
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "old"}).Decode(&existing))
	require.Equal(t, bson.M{"_id": "old", "value": "after", "keep": true}, existing)
	params["input"] = []map[string]any{{"sku": "new", "value": "wrong"}, {"sku": "new", "value": "duplicate"}}
	_, err = executeMongo(sink, conn, op, params)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Query))
	require.ErrorIs(t, err, writegate.ErrPreparationFailed)
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "new", "value": "added"}).Err())
	params["input"] = []map[string]any{{"sku": "third", "value": "committed"}, {"sku": "fourth", "value": "added"}}
	_, err = executeMongo(sink, conn, op, params)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "third", "value": "committed"}).Err())
	require.ErrorIs(t, docs.FindOne(ctx, bson.M{"_id": "fourth"}).Err(), mongo.ErrNoDocuments)
	// Binary matching does not update "old". The case-insensitive unique
	// index then refuses to insert "OLD".
	params["input"] = []any{map[string]any{"sku": "OLD", "value": "uppercase"}}
	_, err = executeMongo(sink, conn, op, params)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	exact := options.FindOne().SetCollation(&options.Collation{Locale: "simple"})
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "old", "value": "after"}, exact).Err())
	require.ErrorIs(t, docs.FindOne(ctx, bson.M{"_id": "OLD"}, exact).Err(), mongo.ErrNoDocuments)
	params["input"] = []any{map[string]any{"sku": "four", "value": "fourth"}, map[string]any{"sku": "five", "value": "fifth"}}
	_, err = executeMongo(sink, conn, op, params)
	require.NoError(t, err)
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "four", "value": "fourth"}, exact).Err())
	require.NoError(t, docs.FindOne(ctx, bson.M{"_id": "five", "value": "fifth"}, exact).Err())
}

func TestCaptureRejectsStandaloneMongoDB(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	conn, err := mongoconnector.New(ctx, testMongoConfig(), testMongoCredentials())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	limits := types.ExecutionLimits{ReadOnly: true, ConnectorTimeout: 5 * time.Second, MaxResultRows: 1, MaxResponseBytes: 4096}
	snapshot, err := conn.ReadCollectionSnapshot(ctx, "items", nil, limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.ErrorContains(t, err, "require a replica set")
	require.Nil(t, snapshot)
	changes, err := conn.ReadCollectionChanges(ctx, "items", mongoconnector.ChangePosition{}, limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.ErrorContains(t, err, "require a replica set")
	require.Nil(t, changes)
}
