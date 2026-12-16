package mongo

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"

	"github.com/Braidplane/braidplane-core/connector/param"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/jsonvalue"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Config holds configuration for MongoDB connections.
type Config struct {
	Host              string `json:"host"                      validate:"required"`
	Port              int    `json:"port"                      validate:"required,min=1,max=65535"`
	Database          string `json:"database"                  validate:"required"`
	AuthDatabase      string `json:"auth_database,omitempty"   validate:"omitempty"`
	ConnectTimeout    int    `json:"connect_timeout,omitempty"`
	AllowPrivateHosts bool   `json:"allow_private_hosts,omitempty"`
}

// Credentials holds MongoDB authentication values.
type Credentials struct {
	Username string `json:"username" validate:"required"`
	Password string `json:"password" validate:"required"`
}

func (c Credentials) scramAuth(database string) options.Credential {
	if database == "" {
		database = "admin"
	}
	return options.Credential{
		AuthMechanism: "SCRAM-SHA-256",
		AuthSource:    database,
		Username:      c.Username,
		Password:      c.Password,
	}
}

// Connector connects to MongoDB databases.
type Connector struct {
	client   *mongo.Client
	database string
	provider *providerAuthority
}

// New creates a new MongoDB connector with the provided configuration and credentials.
func New(ctx context.Context, config Config, creds Credentials) (*Connector, error) {
	if config.Host == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("host is required")
	}
	if config.Port == 0 {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("port is required")
	}
	if config.Database == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("database is required")
	}
	if creds.Username == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("username is required")
	}
	if creds.Password == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("password is required")
	}

	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = 5
	}

	uri := url.URL{
		Scheme: "mongodb",
		Host:   net.JoinHostPort(config.Host, strconv.Itoa(config.Port)),
		Path:   "/",
	}

	connectTimeout := time.Duration(config.ConnectTimeout) * time.Second
	opts := options.Client().
		ApplyURI(uri.String()).
		SetAuth(creds.scramAuth(config.AuthDatabase)).
		SetServerSelectionTimeout(connectTimeout).
		SetConnectTimeout(connectTimeout)
	if !transportsecurity.PlaintextAllowed(ctx) {
		// The driver binds certificate verification to each discovered replica hostname.
		opts.SetTLSConfig(transportsecurity.TLS(""))
	}
	if !config.AllowPrivateHosts {
		opts.SetDialer(hostguard.PublicDialer{})
	}
	var provider *providerAuthority
	if collection, _ := ctx.Value(delegatedCollectionKey{}).(string); collection != "" && !providercall.HasCheck(ctx) {
		return nil, xerror.SourceQueryInvalid().Detail("Delegated MongoDB reads require provider authority")
	}
	if providercall.HasCheck(ctx) {
		if !config.validGuardedTarget() {
			return nil, xerror.InvalidInput(xerror.DataSource).Detail("Invalid MongoDB server or database")
		}
		if err := providercall.CheckDispatch(ctx); err != nil {
			return nil, err
		}
		var stop context.CancelCauseFunc
		ctx, stop = context.WithCancelCause(ctx)
		provider = bindProviderAuthority(ctx, stop, opts, config, uri.Host, connectTimeout)
	}

	client, err := mongo.Connect(opts)
	if err != nil {
		if provider != nil {
			provider.stop(err)
		}
		return nil, mapConnectionError(err)
	}

	// Test the connection by pinging the server
	testCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()

	if err := client.Ping(testCtx, nil); err != nil {
		_ = client.Disconnect(testCtx)
		if provider != nil {
			provider.ocsp.CloseIdleConnections()
			if cause := context.Cause(ctx); cause != nil {
				return nil, xerror.Wrapf("MongoDB connect authority: %w", cause)
			}
			provider.stop(err)
		}
		return nil, mapConnectionError(err)
	}

	return &Connector{
		client:   client,
		database: config.Database,
		provider: provider,
	}, nil
}

// TestConnection verifies that a connection to MongoDB can be established.
func (c *Connector) TestConnection(ctx context.Context) error {
	if err := c.client.Ping(ctx, nil); err != nil {
		return mapConnectionError(err)
	}
	return nil
}

func mapConnectionError(err error) error {
	var commandErr mongo.CommandError
	if xerror.As(err, &commandErr) {
		return mapConnectionErrorCode(err, commandErr.Code)
	}
	var driverErr driver.Error
	if xerror.As(err, &driverErr) {
		return mapConnectionErrorCode(err, driverErr.Code)
	}
	if mongo.IsTimeout(err) {
		return xerror.Timeout(xerror.DataSource).With(err)
	}

	return xerror.ConnectionFailed(xerror.DataSource).With(err)
}

func mapConnectionErrorCode(err error, code int32) error {
	switch code {
	case 18:
		return xerror.InvalidCredentials().With(err)
	case 13:
		return xerror.Forbidden(xerror.DataSource).With(err)
	default:
		return xerror.ConnectionFailed(xerror.DataSource).With(err)
	}
}

// Close disconnects from MongoDB and releases resources.
func (c *Connector) Close() error {
	if c.client == nil {
		return nil
	}

	ctx := context.Background()
	if c.provider != nil {
		ctx = c.provider.ctx
		defer c.provider.stop(context.Canceled)
		defer c.provider.ocsp.CloseIdleConnections()
	}
	err := c.client.Disconnect(ctx)
	c.client = nil // Mark as closed to make Close() idempotent
	if err != nil {
		return xerror.Unexpected().With(err)
	}

	return nil
}

// mongoQueryData is the query definition stored in a query's Data field for MongoDB data sources.
type mongoQueryData struct {
	Collection string           `json:"collection"`
	Operation  Operation        `json:"operation"` // OperationFind, OperationAggregate, OperationCountDocuments, etc.
	Filter     map[string]any   `json:"filter,omitempty"`
	Pipeline   []any            `json:"pipeline,omitempty"`
	Projection map[string]any   `json:"projection,omitempty"`
	Sort       map[string]any   `json:"sort,omitempty"`
	SortFields []mongoSortField `json:"sort_fields,omitempty"`
	Limit      int64            `json:"limit,omitempty"`
	LimitValue *int64           `json:"limit_value,omitempty"`
	Document   map[string]any   `json:"document,omitempty"`  // For insertOne
	Documents  []map[string]any `json:"documents,omitempty"` // For insertMany or upsertMany
	Update     map[string]any   `json:"update,omitempty"`    // For updateOne/updateMany
}

type mongoSortField struct {
	Field     string `json:"field"`
	Direction int    `json:"direction"`
}

// Execute executes a MongoDB operation described by queryData with the provided parameters.
//
// queryData must be a JSON object with at least "collection" and "operation" fields.
// Supported operations:
//   - Read: OperationFind, OperationAggregate, OperationCountDocuments
//   - Write: OperationInsertOne, OperationInsertMany, OperationUpsertMany, OperationUpdateOne, OperationDeleteOne,
//     OperationUpdateMany, OperationDeleteMany
//
// params are merged into the filter for read operations and write operations that use filters.
// Write operations require additional fields (document for insertOne, update for
// updateOne/updateMany).
func (c *Connector) Execute(
	ctx context.Context,
	queryData json.RawMessage,
	params map[string]types.TypedParam,
	limits ...types.ExecutionLimits,
) (*result.ExecutionResult, error) {
	execLimits := types.ResolveExecutionLimits(limits...)
	start := time.Now()

	if window := CaptureWindowFromContext(ctx); window != nil {
		data, err := c.executeCapture(ctx, queryData, *window, execLimits)
		return result.NewMongoDBResult(data, time.Since(start).Milliseconds(), err), nil
	}

	// Normalize typed parameters for MongoDB BSON encoding (e.g., int64 for filter matching)
	normalized, err := normalizeParams(params)
	if err != nil {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Wrapf("parameter normalization failed: %w", err),
		), nil
	}

	var rawStatement map[string]any
	if err := jsonvalue.Unmarshal(queryData, &rawStatement); err != nil {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detailf("invalid MongoDB query data: %w", err),
		), nil
	}
	if rawStatement == nil {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(),
			xerror.InvalidInput(xerror.Query).WithPublicDetail("The MongoDB statement must be an object.")), nil
	}

	// Substitute parameters in the parsed statement so exact placeholders can resolve to native
	// objects and arrays rather than forcing raw JSON string injection.
	if err := validateMongoBindings(rawStatement, params, normalized); err != nil {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(), err), nil
	}
	resolvedStatement, err := param.SubstituteValue(rawStatement, normalized)
	if err != nil {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Wrapf("failed to substitute statement parameters: %w", err),
		), nil
	}
	resolvedStatementJSON, err := json.Marshal(resolvedStatement)
	if err != nil {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().With(err),
		), nil
	}
	// Parse the polymorphic MongoDB query statement after substitution
	qd, err := decodeMongoQueryData(resolvedStatementJSON)
	if err != nil {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detailf("invalid MongoDB query data: %w", err),
		), nil
	}
	if err := validateResolvedStructuredFields(resolvedStatementJSON); err != nil {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(), err), nil
	}
	if qd.hasIntegerOverflow() {
		const detail = "MongoDB integers must fit in a signed 64-bit value. Use a string for a larger identifier."
		err := xerror.InvalidInput(xerror.Query).WithPublicDetail(detail)
		if sinkbinding.IsSinkExecution(ctx) {
			err = writegate.ErrPreparationFailed.With(err).WithPublicDetail(detail)
		}
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(), err), nil
	}
	if qd.Collection == "" {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detail("MongoDB query data must specify a collection"),
		), nil
	}

	if qd.Operation == OperationUnknown {
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detail("MongoDB query data must specify an operation"),
		), nil
	}

	if qd.hasUnsupportedCommandOperator() {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(),
			xerror.InvalidInput(xerror.Query).WithPublicDetail("MongoDB statements cannot use server-side JavaScript or internal operators.")), nil
	}
	if execLimits.ReadOnly && !qd.isReadOnly() {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(),
			xerror.DataSourceReadOnly().WithPublicDetail("This MongoDB data source permits read-only operations.")), nil
	}
	savedCollection, _ := ctx.Value(delegatedCollectionKey{}).(string)
	if c.provider != nil && c.provider.collection != savedCollection {
		return nil, xerror.SourceQueryInvalid().Detail("MongoDB connection is outside the authorized collection binding")
	}
	var savedPipeline mongo.Pipeline
	if savedCollection != "" {
		var ok bool
		savedPipeline, ok = qd.delegatedRead()
		if c.provider == nil || sinkbinding.IsSinkExecution(ctx) || !execLimits.ReadOnly || execLimits.MaxResultRows <= 0 ||
			execLimits.MaxResponseBytes <= 0 || savedCollection != qd.Collection || !ok {
			return nil, xerror.SourceQueryInvalid().Detail("Delegated MongoDB execution requires a bounded read on the saved collection")
		}
	}
	sortDocument, err := qd.findSort()
	if err != nil {
		return result.NewMongoDBResult(nil, time.Since(start).Milliseconds(), err), nil
	}

	db := c.client.Database(c.database)
	coll := db.Collection(qd.Collection)
	guardedSink := c.provider != nil && sinkbinding.IsSinkExecution(ctx)
	if c.provider != nil && !guardedSink && savedCollection == "" {
		return nil, xerror.SourceQueryInvalid().Detail("Delegated MongoDB source reads require a collection binding")
	}

	// Use resolved filter from query data (no implicit runtime merge).
	filter := qd.Filter
	if filter == nil {
		filter = make(map[string]any)
	}

	var resultData *result.MongoDBResult
	var execErr error

	switch {
	case guardedSink:
		resultData, execErr = c.executeDelegatedMutation(ctx, db, queryData, qd, filter)
	case savedCollection != "":
		resultData, execErr = c.executeDelegatedRead(ctx, qd, savedPipeline, execLimits)
	case qd.Operation == OperationFind:
		resultData, execErr = c.executeFind(ctx, coll, filter, sortDocument, qd, execLimits)
	case qd.Operation == OperationAggregate:
		resultData, execErr = c.executeAggregate(ctx, coll, qd.Pipeline, execLimits)
	case qd.Operation == OperationCountDocuments:
		resultData, execErr = c.executeCount(ctx, coll, filter)
	case qd.Operation == OperationInsertOne:
		resultData, execErr = c.executeInsertOne(ctx, coll, qd)
	case qd.Operation == OperationInsertMany:
		resultData, execErr = c.executeInsertMany(ctx, coll, qd)
	case qd.Operation == OperationUpsertMany:
		resultData, execErr = executeUpsertMany(ctx, coll, qd, rawStatement, len(resolvedStatementJSON))
	case qd.Operation == OperationUpdateOne:
		resultData, execErr = c.executeUpdateOne(ctx, coll, filter, qd)
	case qd.Operation == OperationDeleteOne:
		resultData, execErr = c.executeDeleteOne(ctx, coll, filter)
	case qd.Operation == OperationUpdateMany:
		resultData, execErr = c.executeUpdateMany(ctx, coll, filter, qd)
	case qd.Operation == OperationDeleteMany:
		resultData, execErr = c.executeDeleteMany(ctx, coll, filter)
	case qd.Operation == OperationUnknown:
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detail("unknown MongoDB operation"),
		), nil
	default:
		durationMs := time.Since(start).Milliseconds()
		return result.NewMongoDBResult(
			nil,
			durationMs,
			xerror.Unexpected().Detailf("unsupported MongoDB operation: %s", qd.Operation.String()),
		), nil
	}

	if c.provider != nil {
		if err := c.provider.check(); err != nil {
			if guardedSink && (resultData != nil || xerror.Is(execErr, writegate.ErrAcknowledgementUncertain)) {
				return nil, xerror.Join(writegate.ErrAcknowledgementUncertain, err)
			}
			return nil, err
		}
	} else {
		execErr = qd.ordinarySinkError(ctx, execErr)
	}
	if resultData != nil {
		// Add operation type to result
		resultData.OperationType = qd.Operation.String()
	}

	durationMs := time.Since(start).Milliseconds()
	return result.NewMongoDBResult(resultData, durationMs, execErr), nil
}

func (qd mongoQueryData) ordinarySinkError(ctx context.Context, err error) error {
	if !sinkbinding.IsSinkExecution(ctx) || qd.isReadOnly() {
		return err
	}
	var labeled mongo.LabeledError
	if !xerror.As(err, &labeled) || !labeled.HasErrorLabel(driver.NetworkError) || labeled.HasErrorLabel(driver.NoWritesPerformed) {
		return err
	}
	return writegate.ErrAcknowledgementUncertain.WithPublicDetail("MongoDB did not confirm the write. Check the destination before retrying.")
}

func (qd mongoQueryData) hasUnsupportedCommandOperator() bool {
	switch qd.Operation {
	case OperationFind:
		return containsUnsupportedOperator(qd.Filter) || containsUnsupportedOperator(qd.Projection)
	case OperationAggregate:
		return containsUnsupportedOperator(qd.Pipeline)
	case OperationUpdateOne, OperationUpdateMany:
		// Classic update modifiers store values as data. $pull can evaluate a predicate.
		for key := range qd.Update {
			if isUnsupportedOperator(key) {
				return true
			}
		}
		return containsUnsupportedOperator(qd.Filter) || containsUnsupportedOperator(qd.Update["$pull"])
	case OperationCountDocuments, OperationDeleteOne, OperationDeleteMany:
		return containsUnsupportedOperator(qd.Filter)
	default:
		return false
	}
}

func (qd mongoQueryData) isReadOnly() bool {
	switch qd.Operation {
	case OperationFind, OperationCountDocuments:
		return true
	case OperationAggregate:
		for _, stage := range qd.Pipeline {
			document, _ := stage.(map[string]any)
			for key := range document {
				if key == "$out" || key == "$merge" {
					return false
				}
			}
		}
		return true
	default:
		return false
	}
}

func isUnsupportedOperator(key string) bool {
	return key == "$where" || key == "$function" || key == "$accumulator" || strings.HasPrefix(key, "$_")
}

// Inspect command keys while preserving scalar data values.
func containsUnsupportedOperator(value any) bool {
	switch typed := value.(type) {
	case map[string]any:
		if _, literal := typed["$literal"]; literal && len(typed) == 1 {
			return false
		}
		for key, child := range typed {
			if isUnsupportedOperator(key) || containsUnsupportedOperator(child) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if containsUnsupportedOperator(child) {
				return true
			}
		}
	}
	return false
}

func validateResolvedStructuredFields(statement []byte) error {
	var statementMap map[string]json.RawMessage
	if err := json.Unmarshal(statement, &statementMap); err != nil {
		return err
	}
	for field, value := range statementMap {
		if strings.EqualFold(field, "sort_fields") && bytes.Equal(value, []byte("null")) {
			return xerror.InvalidInput(xerror.Query).WithPublicDetail("MongoDB sort_fields must be an array of ordered fields.")
		}
		if isMongoStructuredField(strings.ToLower(field)) && bytes.Equal(value, []byte("null")) {
			return xerror.Unexpected().Detailf(
				"MongoDB field %q must not resolve to null",
				field,
			)
		}
	}

	return nil
}

// IntrospectSchema retrieves the MongoDB schema by sampling documents from each collection.
func (c *Connector) IntrospectSchema(ctx context.Context) (schema *Schema, err error) {
	db := c.client.Database(c.database)
	filter := bson.D{}
	catalogCtx := ctx
	if c.provider != nil {
		if err := c.provider.check(); err != nil {
			return nil, err
		}
		// Sample ordinary collections. Views can run a separate pipeline and system collections are internal.
		filter = bson.D{{Key: "type", Value: "collection"}, {Key: "name", Value: bson.D{
			{Key: "$not", Value: bson.Regex{Pattern: `^system\.`}},
		}}}
		catalogCtx = context.WithValue(ctx, schemaCursorCollectionKey{}, "$cmd.listCollections")
		defer func() {
			if authorityErr := c.provider.check(); authorityErr != nil {
				schema, err = nil, authorityErr
			}
		}()
	}

	// A batch of one bounds prefetched collection metadata so quota is charged
	// before retaining more than the current collection.
	collectionCursor, err := db.ListCollections(catalogCtx, filter, options.ListCollections().SetNameOnly(c.provider == nil).SetBatchSize(1))
	if err != nil {
		return nil, ErrSchemaIntrospection.With(err)
	}
	defer func() { _ = collectionCursor.Close(catalogCtx) }()

	collections := make([]Collection, 0)

	for collectionCursor.Next(catalogCtx) {
		var info struct {
			Name string `bson:"name"`
		}
		if err := collectionCursor.Decode(&info); err != nil {
			return nil, ErrSchemaIntrospection.With(err)
		}
		collName := info.Name
		var id bson.Binary
		if c.provider != nil {
			var ok bool
			id, ok = ordinaryCollectionUUID(collectionCursor.Current, collName)
			if !ok || collName == "" || strings.ContainsRune(collName, 0) || strings.HasPrefix(collName, "system.") {
				return nil, ErrSchemaIntrospection.Detail("MongoDB returned an invalid collection or UUID")
			}
		}
		if err := schemaquota.Charge(ctx, 1, len(collName)); err != nil {
			return nil, err
		}
		count, fields, err := readCollectionSchema(ctx, db, collName, id)
		if err != nil {
			return nil, ErrSchemaIntrospection.With(err)
		}

		collections = append(collections, Collection{
			Name:          collName,
			Fields:        fields,
			DocumentCount: count,
		})
	}
	if err := collectionCursor.Err(); err != nil {
		return nil, ErrSchemaIntrospection.With(err)
	}

	return &Schema{
		Collections: collections,
	}, nil
}

func readCollectionSchema(ctx context.Context, db *mongo.Database, name string, id bson.Binary) (int64, []Field, error) {
	const sampleSize = 100
	pipeline := mongo.Pipeline{{{Key: "$sample", Value: bson.D{{Key: "size", Value: sampleSize}}}}}
	var count int64
	var cursor *mongo.Cursor
	var err error
	if id.Subtype == bson.TypeBinaryUUID {
		ctx = context.WithValue(ctx, schemaCursorCollectionKey{}, name)
		count, err = countCollectionUUID(ctx, db, name, id, bson.D{})
		if err == nil {
			cursor, err = aggregateCollectionUUID(ctx, db, name, id, pipeline, 1)
		}
	} else {
		collection := db.Collection(name)
		count, err = collection.CountDocuments(ctx, bson.D{})
		if err == nil {
			cursor, err = collection.Aggregate(ctx, pipeline, options.Aggregate().SetBatchSize(1))
		}
	}
	if err != nil {
		return 0, nil, ErrSchemaIntrospection.With(err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	fields, err := inferFieldsFromDocuments(ctx, cursor)
	return count, fields, err
}

func (qd mongoQueryData) findSort() (bson.D, error) {
	invalid := func(message string) error {
		return xerror.InvalidInput(xerror.Query).WithPublicDetail(message)
	}
	if qd.SortFields == nil {
		if qd.Operation != OperationFind {
			return nil, nil
		}
		if len(qd.Sort) > 1 {
			return nil, invalid("Use sort_fields to sort by more than one MongoDB field.")
		}
		for key, value := range qd.Sort {
			return bson.D{{Key: key, Value: value}}, nil
		}
		return nil, nil
	}
	if qd.Operation != OperationFind || qd.Sort != nil || len(qd.SortFields) < 1 || len(qd.SortFields) > 32 {
		return nil, invalid("For MongoDB find, use either sort or sort_fields with one to 32 ordered fields.")
	}

	sortDocument := make(bson.D, 0, len(qd.SortFields))
	seen := make(map[string]bool, len(qd.SortFields))
	for _, entry := range qd.SortFields {
		if strings.TrimSpace(entry.Field) == "" || strings.ContainsRune(entry.Field, 0) || seen[entry.Field] ||
			(entry.Direction != 1 && entry.Direction != -1) {
			return nil, invalid("Each MongoDB sort field must be unique and have direction 1 or -1.")
		}
		seen[entry.Field] = true
		sortDocument = append(sortDocument, bson.E{Key: entry.Field, Value: entry.Direction})
	}
	return sortDocument, nil
}

func (c *Connector) executeFind(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
	sortDocument bson.D,
	qd mongoQueryData,
	limits types.ExecutionLimits,
) (*result.MongoDBResult, error) {
	opts := options.Find().SetBatchSize(1)

	if qd.Projection != nil {
		opts.SetProjection(qd.Projection)
	}

	if sortDocument != nil {
		opts.SetSort(sortDocument)
	}

	queryLimit := qd.Limit
	if queryLimit == 0 && qd.LimitValue != nil {
		queryLimit = *qd.LimitValue
		if queryLimit < 1 {
			return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("MongoDB limit_value must be a positive integer.")
		}
	}
	if queryLimit > 0 {
		opts.SetLimit(queryLimit)
	}
	if limits.MaxResultRows > 0 {
		limit := int64(limits.MaxResultRows + 1)
		if queryLimit <= 0 || queryLimit > limit {
			opts.SetLimit(limit)
		}
	}

	cursor, err := coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, xerror.Unexpected().Detailf("MongoDB find failed: %w", err)
	}
	defer func() { _ = cursor.Close(ctx) }()

	resultDocs, err := readDocuments(ctx, cursor, limits)
	if err != nil {
		return nil, err
	}

	count := len(resultDocs)
	return &result.MongoDBResult{
		Documents:     resultDocs,
		DocumentCount: &count,
	}, nil
}

func (c *Connector) executeAggregate(
	ctx context.Context,
	coll *mongo.Collection,
	pipeline []any,
	limits types.ExecutionLimits,
) (*result.MongoDBResult, error) {
	if pipeline == nil {
		pipeline = []any{}
	}
	if limits.MaxResultRows > 0 {
		pipeline = append(pipeline, bson.M{"$limit": limits.MaxResultRows + 1})
	}

	cursor, err := coll.Aggregate(ctx, pipeline, options.Aggregate().SetBatchSize(1))
	if err != nil {
		return nil, xerror.Unexpected().Detailf("MongoDB aggregate failed: %w", err)
	}
	defer func() { _ = cursor.Close(ctx) }()

	resultDocs, err := readDocuments(ctx, cursor, limits)
	if err != nil {
		return nil, err
	}

	count := len(resultDocs)
	return &result.MongoDBResult{
		Documents:     resultDocs,
		DocumentCount: &count,
	}, nil
}

func (c *Connector) executeCount(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
) (*result.MongoDBResult, error) {
	count, err := coll.CountDocuments(ctx, filter)
	if err != nil {
		return nil, xerror.Unexpected().Detailf("MongoDB countDocuments failed: %w", err)
	}

	intCount := int(count)
	return &result.MongoDBResult{
		DocumentCount: &intCount,
	}, nil
}

func (c *Connector) executeInsertOne(
	ctx context.Context,
	coll *mongo.Collection,
	qd mongoQueryData,
) (*result.MongoDBResult, error) {
	if qd.Document == nil {
		return nil, xerror.Unexpected().Detail("insertOne operation requires a document field")
	}

	opResult, err := coll.InsertOne(ctx, qd.Document)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}

	return &result.MongoDBResult{
		InsertedID: opResult.InsertedID,
	}, nil
}

func (c *Connector) executeInsertMany(
	ctx context.Context,
	coll *mongo.Collection,
	qd mongoQueryData,
) (*result.MongoDBResult, error) {
	if len(qd.Documents) == 0 {
		return nil, xerror.Unexpected().Detail("insertMany operation requires a documents field")
	}

	documents := make([]any, 0, len(qd.Documents))
	for _, document := range qd.Documents {
		documents = append(documents, document)
	}

	opResult, err := coll.InsertMany(ctx, documents)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}

	insertedIDs := append([]any{}, opResult.InsertedIDs...)
	count := int64(len(insertedIDs))

	return &result.MongoDBResult{
		InsertedIDs:   insertedIDs,
		InsertedCount: &count,
	}, nil
}

func (c *Connector) executeUpdateOne(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
	qd mongoQueryData,
) (*result.MongoDBResult, error) {
	if qd.Update == nil {
		return nil, xerror.Unexpected().Detail("updateOne operation requires an update field")
	}

	opResult, err := coll.UpdateOne(ctx, filter, qd.Update)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}

	return &result.MongoDBResult{
		MatchedCount:  &opResult.MatchedCount,
		ModifiedCount: &opResult.ModifiedCount,
		UpsertedCount: &opResult.UpsertedCount,
		UpsertedID:    opResult.UpsertedID,
	}, nil
}

func (c *Connector) executeDeleteOne(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
) (*result.MongoDBResult, error) {
	opResult, err := coll.DeleteOne(ctx, filter)
	if err != nil {
		return nil, xerror.Unexpected().Detailf("MongoDB deleteOne failed: %w", err)
	}

	return &result.MongoDBResult{
		DeletedCount: &opResult.DeletedCount,
	}, nil
}

func (c *Connector) executeUpdateMany(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
	qd mongoQueryData,
) (*result.MongoDBResult, error) {
	if qd.Update == nil {
		return nil, xerror.Unexpected().Detail("updateMany operation requires an update field")
	}

	opResult, err := coll.UpdateMany(ctx, filter, qd.Update)
	if err != nil {
		if sinkbinding.IsSinkExecution(ctx) && mongo.IsDuplicateKeyError(err) {
			return nil, writegate.ErrAcknowledgementUncertain.
				WithPublicDetail("MongoDB reported a duplicate key and may have changed some documents. Check the destination before retrying.")
		}
		return nil, xerror.Unexpected().With(err)
	}

	return &result.MongoDBResult{
		MatchedCount:  &opResult.MatchedCount,
		ModifiedCount: &opResult.ModifiedCount,
		UpsertedCount: &opResult.UpsertedCount,
		UpsertedID:    opResult.UpsertedID,
	}, nil
}

func (c *Connector) executeDeleteMany(
	ctx context.Context,
	coll *mongo.Collection,
	filter map[string]any,
) (*result.MongoDBResult, error) {
	opResult, err := coll.DeleteMany(ctx, filter)
	if err != nil {
		return nil, xerror.Unexpected().Detailf("MongoDB deleteMany failed: %w", err)
	}

	return &result.MongoDBResult{
		DeletedCount: &opResult.DeletedCount,
	}, nil
}

// inferFieldsFromDocuments extracts field names and types from sampled documents.
func inferFieldsFromDocuments(
	ctx context.Context,
	cursor *mongo.Cursor,
) ([]Field, error) {
	// Track field metadata across all sampled documents
	fieldInfo := make(map[string]*fieldTracker)
	docCount := 0

	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return nil, xerror.Unexpected().With(err)
		}

		docCount++

		// Extract fields from this document
		for fieldName, fieldValue := range doc {
			tracker, exists := fieldInfo[fieldName]
			if !exists {
				if err := schemaquota.Charge(ctx, 0, len(fieldName)+16); err != nil {
					return nil, err
				}
				tracker = &fieldTracker{
					types: make(map[FieldType]int),
				}
				fieldInfo[fieldName] = tracker
			}

			tracker.count++
			bsonType := inferBSONType(fieldValue)
			tracker.types[bsonType]++
		}
	}

	if err := cursor.Err(); err != nil {
		return nil, xerror.Unexpected().With(err)
	}

	// Convert tracked field info to Field structs
	fields := make([]Field, 0, len(fieldInfo))
	for fieldName, tracker := range fieldInfo {
		field := Field{
			Name:     fieldName,
			Type:     determineFieldType(tracker.types),
			Nullable: tracker.count < docCount, // Field missing in some documents
		}
		fields = append(fields, field)
	}

	return fields, nil
}

// fieldTracker tracks metadata about a field across multiple documents.
type fieldTracker struct {
	count int               // Number of documents containing this field
	types map[FieldType]int // Map of type -> count of documents with that type
}

// determineFieldType selects the final type for a field based on observed types.
// If multiple types are observed, returns FieldTypeMixed.
func determineFieldType(types map[FieldType]int) FieldType {
	if len(types) == 0 {
		return FieldTypeUnknown
	}

	if len(types) == 1 {
		// Only one type observed
		for typeName := range types {
			return typeName
		}
	}

	// Multiple types observed - mark as mixed
	return FieldTypeMixed
}

// inferBSONType determines the FieldType for a BSON value.
func inferBSONType(value any) FieldType {
	if value == nil {
		return FieldTypeNull
	}

	switch value.(type) {
	case string:
		return FieldTypeStr
	case int, int32, int64:
		return FieldTypeInt
	case float32, float64:
		return FieldTypeDouble
	case bool:
		return FieldTypeBoolean
	case bson.ObjectID:
		return FieldTypeObjectID
	case bson.DateTime, time.Time:
		return FieldTypeDate
	case bson.Timestamp:
		return FieldTypeTimestamp
	case bson.D, bson.M, map[string]any:
		return FieldTypeObject
	case bson.A, []any:
		return FieldTypeArray
	case bson.Binary:
		return FieldTypeBinary
	case bson.Decimal128:
		return FieldTypeDecimal
	case bson.Regex:
		return FieldTypeRegex
	default:
		return FieldTypeUnknown
	}
}

func decodeMongoQueryData(raw []byte) (mongoQueryData, error) {
	var statement mongoQueryData
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	err := decoder.Decode(&statement)
	return statement, err
}

func readDocuments(ctx context.Context, cursor *mongo.Cursor, limits types.ExecutionLimits) ([]map[string]any, error) {
	docs := make([]map[string]any, 0)
	budget := result.NewResponseBudget(limits.MaxResponseBytes)
	if err := budget.Charge(2); err != nil {
		return nil, err
	}
	for cursor.Next(ctx) {
		if limits.MaxResultRows > 0 && len(docs) >= limits.MaxResultRows {
			return nil, xerror.ExecutionRowLimitExceeded().Detailf("MongoDB operation returned more than %d documents", limits.MaxResultRows)
		}
		if len(docs) > 0 {
			if err := budget.Charge(1); err != nil {
				return nil, err
			}
		}
		if limits.MaxResponseBytes > 0 {
			if err := chargeBSONDocument(budget, cursor.Current, false, 0); err != nil {
				return nil, err
			}
		}
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return nil, xerror.Unexpected().With(err)
		}
		docs = append(docs, doc)
	}
	if err := cursor.Err(); err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return docs, nil
}
