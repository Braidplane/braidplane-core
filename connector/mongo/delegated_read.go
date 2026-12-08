package mongo

import (
	"context"
	"encoding/json"
	"math"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// DelegatedSavedReadCollection identifies the ordinary collection selected by a qualified saved read.
func DelegatedSavedReadCollection(raw []byte) (string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return "", false
	}
	for key := range fields {
		switch key {
		case "type", "operation", "collection", "filter", "projection", "sort", "limit", "pipeline":
		default:
			return "", false
		}
	}
	var statementType string
	if rawType, ok := fields["type"]; ok && (json.Unmarshal(rawType, &statementType) != nil || statementType != "mongodb") {
		return "", false
	}
	query, err := decodeMongoQueryData(raw)
	if err != nil {
		return "", false
	}
	if _, ok := query.delegatedRead(); !ok {
		return "", false
	}
	return query.Collection, true
}

type delegatedCollectionKey struct{}

// WithDelegatedSavedRead binds the provider cursor to the authorized saved collection.
func WithDelegatedSavedRead(ctx context.Context, collection string) context.Context {
	return context.WithValue(ctx, delegatedCollectionKey{}, collection)
}

func (q mongoQueryData) delegatedRead() (mongo.Pipeline, bool) {
	if !validDelegatedCollection(q.Collection) || q.Limit < 0 || q.LimitValue != nil || q.SortFields != nil {
		return nil, false
	}
	switch q.Operation {
	case OperationFind:
		return nil, q.Pipeline == nil && validReadFilter(q.Filter) && validReadProjection(q.Projection) && validReadSort(q.Sort)
	case OperationCountDocuments:
		return nil, q.Pipeline == nil && q.Limit == 0 && q.Projection == nil && q.Sort == nil && validReadFilter(q.Filter)
	case OperationAggregate:
		if q.Limit != 0 || q.Filter != nil || q.Projection != nil || q.Sort != nil {
			return nil, false
		}
		return delegatedPipeline(q.Pipeline)
	default:
		return nil, false
	}
}

func validDelegatedCollection(name string) bool {
	return name != "" && len(name) <= 255 && strings.TrimSpace(name) == name &&
		!strings.ContainsAny(name, "$\x00{}") && !strings.HasPrefix(name, "system.")
}

func validReadFilter(filter map[string]any) bool {
	for key, value := range filter {
		if !validReadField(key) || !validReadPredicate(value) {
			return false
		}
	}
	return true
}

func validReadProjection(projection map[string]any) bool {
	for key, value := range projection {
		if !validReadField(key) || !validProjectionFlag(value) {
			return false
		}
	}
	return true
}

func validReadSort(sort map[string]any) bool {
	if len(sort) > 1 {
		return false
	}
	for key, value := range sort {
		direction, _ := value.(json.Number)
		if !validReadField(key) || (direction != "1" && direction != "-1") {
			return false
		}
	}
	return true
}

func delegatedPipeline(raw []any) (mongo.Pipeline, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	pipeline := make(mongo.Pipeline, 0, len(raw))
	for _, value := range raw {
		stage, ok := value.(map[string]any)
		if !ok || len(stage) != 1 {
			return nil, false
		}
		for operator, argument := range stage {
			if !validDelegatedStage(operator, argument) {
				return nil, false
			}
			pipeline = append(pipeline, bson.D{{Key: operator, Value: argument}})
		}
	}
	return pipeline, true
}

func validDelegatedStage(operator string, argument any) bool {
	// These stages operate on the selected collection's rows without opening any other resource.
	switch operator {
	case "$match":
		doc, ok := argument.(map[string]any)
		return ok && validReadFilter(doc)
	case "$project":
		doc, ok := argument.(map[string]any)
		return ok && validReadProjection(doc)
	case "$sort":
		doc, ok := argument.(map[string]any)
		return ok && validReadSort(doc)
	case "$group":
		doc, ok := argument.(map[string]any)
		return ok && validDelegatedGroup(doc)
	case "$skip", "$limit":
		number, ok := argument.(json.Number)
		if !ok {
			return false
		}
		value, err := number.Int64()
		return err == nil && (value > 0 || operator == "$skip" && value == 0)
	case "$unwind":
		field, ok := argument.(string)
		return ok && strings.HasPrefix(field, "$") && validReadField(field[1:])
	case "$count":
		field, ok := argument.(string)
		return ok && validReadField(field) && !strings.ContainsRune(field, '.')
	default:
		return false
	}
}

func validDelegatedGroup(group map[string]any) bool {
	key, ok := group["_id"]
	if !ok || !validGroupValue(key) {
		return false
	}
	for name, value := range group {
		if name == "_id" {
			continue
		}
		accumulator, ok := value.(map[string]any)
		if !validReadField(name) || strings.ContainsRune(name, '.') || !ok || len(accumulator) != 1 {
			return false
		}
		for op, operand := range accumulator {
			switch op {
			case "$sum", "$avg", "$min", "$max", "$first", "$last":
				if !validGroupValue(operand) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

func validGroupValue(value any) bool {
	if ref, ok := value.(string); ok {
		if strings.HasPrefix(ref, "$") {
			return validReadField(ref[1:])
		}
		return !strings.ContainsAny(ref, "{}")
	}
	return readScalar(value)
}

func validReadField(key string) bool {
	return key != "" && !strings.ContainsAny(key, "$\x00{}")
}

func validProjectionFlag(value any) bool {
	switch v := value.(type) {
	case bool:
		return true
	case json.Number:
		return v == "1" || v == "0"
	default:
		return false
	}
}

func readScalar(value any) bool {
	switch value.(type) {
	case nil, bool, string, json.Number:
		return true
	default:
		return false
	}
}

func validReadPredicate(value any) bool {
	if readScalar(value) {
		return true
	}
	comparison, ok := value.(map[string]any)
	if !ok || len(comparison) == 0 {
		return false
	}
	for op, operand := range comparison {
		switch op {
		case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte":
			if !readScalar(operand) {
				return false
			}
		case "$in", "$nin":
			items, ok := operand.([]any)
			if !ok {
				return false
			}
			for _, item := range items {
				if !readScalar(item) {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

func delegatedCollectionUUID(ctx context.Context, db *mongo.Database, collection string) (bson.Binary, error) {
	cursor, err := db.ListCollections(ctx, bson.D{{Key: "name", Value: collection}}, options.ListCollections().SetBatchSize(2))
	if err != nil {
		return bson.Binary{}, xerror.Unavailable(xerror.DataSource).With(err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	invalid := xerror.SourceQueryInvalid().Detail("Delegated MongoDB operations require one ordinary collection with a UUID")
	if cursor.ID() != 0 || cursor.RemainingBatchLength() != 1 || !cursor.Next(ctx) {
		return bson.Binary{}, invalid
	}
	id, ok := ordinaryCollectionUUID(cursor.Current, collection)
	if !ok {
		return bson.Binary{}, invalid
	}
	return id, nil
}

func ordinaryCollectionUUID(metadata bson.Raw, collection string) (bson.Binary, bool) {
	name, _ := metadata.Lookup("name").StringValueOK()
	kind, _ := metadata.Lookup("type").StringValueOK()
	subtype, id, ok := metadata.Lookup("info", "uuid").BinaryOK()
	if name != collection || kind != "collection" || !ok || subtype != bson.TypeBinaryUUID || len(id) != 16 {
		return bson.Binary{}, false
	}
	return bson.Binary{Subtype: subtype, Data: id}, true
}

// The server checks the UUID as it resolves the name, including after a replacement or rename.
func aggregateCollectionUUID(ctx context.Context, db *mongo.Database, collection string, id bson.Binary, pipeline mongo.Pipeline, batchSize int32) (*mongo.Cursor, error) {
	cursor, err := db.RunCommandCursor(ctx, bson.D{
		{Key: "aggregate", Value: collection},
		{Key: "collectionUUID", Value: id},
		{Key: "pipeline", Value: pipeline},
		{Key: "cursor", Value: bson.D{{Key: "batchSize", Value: batchSize}}},
	})
	if err != nil {
		return nil, xerror.Unavailable(xerror.DataSource).With(err)
	}
	cursor.SetBatchSize(batchSize)
	return cursor, nil
}

func countCollectionUUID(ctx context.Context, db *mongo.Database, collection string, id bson.Binary, filter any) (int64, error) {
	cursor, err := aggregateCollectionUUID(ctx, db, collection, id, mongo.Pipeline{
		{{Key: "$match", Value: filter}}, {{Key: "$count", Value: "count"}},
	}, 2)
	if err != nil {
		return 0, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	var count int64
	if cursor.Next(ctx) {
		value := cursor.Current.Lookup("count")
		var ok bool
		count, ok = value.Int64OK()
		if small, isInt32 := value.Int32OK(); isInt32 {
			count, ok = int64(small), true
		}
		if !ok || count <= 0 || cursor.Next(ctx) {
			return 0, xerror.Unavailable(xerror.DataSource).Detail("MongoDB returned an invalid count")
		}
	}
	if err := cursor.Err(); err != nil {
		return 0, xerror.Unavailable(xerror.DataSource).With(err)
	}
	return count, nil
}

func (c *Connector) executeDelegatedRead(ctx context.Context, q mongoQueryData, pipeline mongo.Pipeline, limits types.ExecutionLimits) (*result.MongoDBResult, error) {
	db := c.client.Database(c.database)
	id, err := delegatedCollectionUUID(ctx, db, q.Collection)
	if err != nil {
		return nil, err
	}
	if q.Filter == nil {
		q.Filter = map[string]any{}
	}
	if q.Operation == OperationCountDocuments {
		count, err := countCollectionUUID(ctx, db, q.Collection, id, q.Filter)
		if err != nil {
			return nil, err
		}
		if count > math.MaxInt {
			return nil, xerror.Unavailable(xerror.DataSource).Detail("MongoDB returned an invalid count")
		}
		documentCount := int(count)
		return &result.MongoDBResult{DocumentCount: &documentCount}, nil
	}
	if pipeline != nil {
		pipeline = append(pipeline, bson.D{{Key: "$limit", Value: int64(limits.MaxResultRows) + 1}})
		cursor, err := aggregateCollectionUUID(ctx, db, q.Collection, id, pipeline, 1)
		return readDelegatedCursor(ctx, cursor, limits, err)
	}
	limit := int64(limits.MaxResultRows) + 1
	if q.Limit > 0 && q.Limit < limit {
		limit = q.Limit
	}
	command := bson.D{
		{Key: "find", Value: q.Collection},
		{Key: "collectionUUID", Value: id},
		{Key: "filter", Value: q.Filter},
		{Key: "batchSize", Value: 1},
		{Key: "limit", Value: limit},
	}
	if q.Projection != nil {
		command = append(command, bson.E{Key: "projection", Value: q.Projection})
	}
	if q.Sort != nil {
		command = append(command, bson.E{Key: "sort", Value: q.Sort})
	}
	cursor, err := db.RunCommandCursor(ctx, command)
	if err == nil {
		cursor.SetBatchSize(16)
	}
	return readDelegatedCursor(ctx, cursor, limits, err)
}

func readDelegatedCursor(ctx context.Context, cursor *mongo.Cursor, limits types.ExecutionLimits, err error) (*result.MongoDBResult, error) {
	if err != nil {
		return nil, xerror.Unavailable(xerror.DataSource).With(err)
	}
	defer func() { _ = cursor.Close(ctx) }()
	docs, err := readDocuments(ctx, cursor, limits)
	if err != nil {
		return nil, err
	}
	count := len(docs)
	return &result.MongoDBResult{Documents: docs, DocumentCount: &count}, nil
}
