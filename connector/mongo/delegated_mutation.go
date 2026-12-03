package mongo

import (
	"context"
	"encoding/json"
	"maps"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/connector/param"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// DelegatedMutationCollection binds a sink to a literal collection before credentials are released.
func DelegatedMutationCollection(raw []byte) (string, bool) {
	q, ok := delegatedMutationFrom(raw)
	return q.Collection, ok
}

type mongoMutationTarget struct {
	Operation  Operation `json:"operation"`
	Collection string    `json:"collection"`
	Update     any       `json:"update"`
}

func delegatedMutationFrom(raw []byte) (mongoMutationTarget, bool) {
	var q mongoMutationTarget
	if json.Unmarshal(raw, &q) != nil || !validDelegatedCollection(q.Collection) {
		return mongoMutationTarget{}, false
	}
	switch q.Operation {
	case OperationUpdateOne, OperationUpdateMany:
		switch update := q.Update.(type) {
		case map[string]any:
			if delegatedUpdateDocument(update) {
				return q, true
			}
		case string:
			if _, exact := param.ExactParamName(update); exact {
				return q, true
			}
		}
	case OperationInsertOne, OperationInsertMany, OperationDeleteOne, OperationDeleteMany:
		return q, true
	default:
		return mongoMutationTarget{}, false
	}
	return mongoMutationTarget{}, false
}

func delegatedUpdateDocument(update map[string]any) bool {
	if len(update) == 0 {
		return false
	}
	for operator := range update {
		if !strings.HasPrefix(operator, "$") {
			return false
		}
	}
	return true
}

func (c *Connector) executeDelegatedMutation(ctx context.Context, db *mongo.Database, raw []byte, q mongoQueryData, filter map[string]any) (*result.MongoDBResult, error) {
	target, ok := delegatedMutationFrom(raw)
	if !ok || q.Collection != target.Collection || q.Operation != target.Operation ||
		((q.Operation == OperationUpdateOne || q.Operation == OperationUpdateMany) && !delegatedUpdateDocument(q.Update)) {
		return nil, xerror.SourceQueryInvalid().Detail("Delegated MongoDB sinks require a mutation on one saved collection")
	}
	collection := target.Collection
	id, err := delegatedCollectionUUID(ctx, db, collection)
	if err != nil {
		return nil, err
	}
	switch q.Operation {
	case OperationInsertOne:
		if q.Document == nil {
			return nil, xerror.InvalidInput(xerror.Query).Detail("MongoDB insert_one requires a document")
		}
		return c.insertDelegatedDocuments(ctx, db, collection, id, []map[string]any{q.Document}, true)
	case OperationInsertMany:
		return c.insertDelegatedDocuments(ctx, db, collection, id, q.Documents, false)
	case OperationUpdateOne, OperationUpdateMany:
		multi := q.Operation == OperationUpdateMany
		update := bson.D{{Key: "q", Value: filter}, {Key: "u", Value: q.Update}, {Key: "multi", Value: multi}}
		count, modified, err := c.runDelegatedMutation(ctx, db, "update", "updates", collection, id, []bson.D{update}, false, multi)
		if err != nil {
			return nil, err
		}
		if !multi && count > 1 {
			return nil, writegate.ErrAcknowledgementUncertain
		}
		var upserted int64
		return &result.MongoDBResult{MatchedCount: &count, ModifiedCount: &modified, UpsertedCount: &upserted}, nil
	case OperationDeleteOne, OperationDeleteMany:
		multi := q.Operation == OperationDeleteMany
		limit := 1
		if multi {
			limit = 0
		}
		deletion := bson.D{{Key: "q", Value: filter}, {Key: "limit", Value: limit}}
		count, _, err := c.runDelegatedMutation(ctx, db, "delete", "deletes", collection, id, []bson.D{deletion}, false, multi)
		if err != nil {
			return nil, err
		}
		if !multi && count > 1 {
			return nil, writegate.ErrAcknowledgementUncertain
		}
		return &result.MongoDBResult{DeletedCount: &count}, nil
	default:
		return nil, xerror.SourceQueryInvalid().Detail("Unsupported delegated MongoDB mutation")
	}
}

func (c *Connector) insertDelegatedDocuments(ctx context.Context, db *mongo.Database, collection string, id bson.Binary, documents []map[string]any, single bool) (*result.MongoDBResult, error) {
	if len(documents) == 0 {
		return nil, xerror.InvalidInput(xerror.Query).Detail("MongoDB insert requires at least one document")
	}
	batches, ids, err := prepareDelegatedMongoInserts(documents)
	if err != nil {
		return nil, err
	}
	for i, batch := range batches {
		count, _, err := c.runDelegatedMutation(ctx, db, "insert", "documents", collection, id, batch, i != 0, false)
		if err != nil {
			return nil, err
		}
		if count != int64(len(batch)) {
			return nil, writegate.ErrAcknowledgementUncertain
		}
	}
	if single {
		return &result.MongoDBResult{InsertedID: ids[0]}, nil
	}
	count := int64(len(ids))
	return &result.MongoDBResult{InsertedIDs: ids, InsertedCount: &count}, nil
}

// RunCommand places documents in the command body. Bound batches to MongoDB's BSON and write batch limits.
func prepareDelegatedMongoInserts(documents []map[string]any) ([][]bson.Raw, []any, error) {
	const maxBSON = 16 << 20
	const maxDocuments = 100000
	var batches [][]bson.Raw
	var batch []bson.Raw
	var size int
	ids := make([]any, 0, len(documents))
	for _, doc := range documents {
		if doc == nil {
			return nil, nil, xerror.InvalidInput(xerror.Query).Detail("MongoDB insert documents must be objects")
		}
		if _, ok := doc["_id"]; !ok {
			doc = maps.Clone(doc)
			doc["_id"] = bson.NewObjectID()
		}
		encoded, err := bson.Marshal(doc)
		if err != nil {
			return nil, nil, xerror.InvalidInput(xerror.Query).Detail("MongoDB insert document could not be encoded")
		}
		if len(encoded) > maxBSON {
			return nil, nil, xerror.ExecutionRequestSizeExceeded()
		}
		raw := bson.Raw(encoded)
		var id any
		if err := raw.Lookup("_id").Unmarshal(&id); err != nil {
			return nil, nil, xerror.InvalidInput(xerror.Query).Detail("MongoDB insert document identity could not be decoded")
		}
		// Reserve space for BSON array keys and the command envelope. A single maximum-size
		// document fits in MongoDB's internal command overhead allowance.
		if len(batch) > 0 && (size+len(raw)+8 > maxBSON-1024 || len(batch) == maxDocuments) {
			batches = append(batches, batch)
			batch, size = nil, 0
		}
		batch = append(batch, raw)
		size += len(raw) + 8
		ids = append(ids, id)
	}
	return append(batches, batch), ids, nil
}

func (c *Connector) runDelegatedMutation(ctx context.Context, db *mongo.Database, command, field, collection string, id bson.Binary, operations any, priorWrite, multi bool) (int64, int64, error) {
	if err := c.provider.check(); err != nil {
		if priorWrite {
			return 0, 0, xerror.Join(writegate.ErrAcknowledgementUncertain, err)
		}
		return 0, 0, err
	}
	reply, err := db.RunCommand(ctx, bson.D{
		{Key: command, Value: collection},
		{Key: "collectionUUID", Value: id},
		{Key: field, Value: operations},
		{Key: "ordered", Value: true},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}},
	}).Raw()
	return delegatedMutationReply(reply, err, command == "update", priorWrite, multi)
}

func delegatedMutationReply(raw bson.Raw, err error, update, priorWrite, multi bool) (int64, int64, error) {
	const collectionUUIDMismatch = 361
	var commandErr mongo.CommandError
	if !priorWrite && xerror.As(err, &commandErr) {
		switch commandErr.Code {
		case 13:
			return 0, 0, xerror.Forbidden(xerror.DataSource)
		case collectionUUIDMismatch:
			return 0, 0, xerror.DestinationConstraintViolation().WithPublicDetail("The MongoDB collection changed before the write.")
		}
	}
	if raw.Validate() != nil {
		return 0, 0, writegate.ErrAcknowledgementUncertain
	}
	if raw.Lookup("writeConcernError").Type != 0 {
		return 0, 0, writegate.ErrAcknowledgementUncertain
	}
	count, hasCount := mongoWriteCount(raw.Lookup("n"))
	var rejected bool
	if field := raw.Lookup("writeErrors"); field.Type != 0 {
		array, ok := field.ArrayOK()
		if !ok {
			return 0, 0, writegate.ErrAcknowledgementUncertain
		}
		rows, err := array.Values()
		if err != nil {
			return 0, 0, writegate.ErrAcknowledgementUncertain
		}
		for _, row := range rows {
			doc, valid := row.DocumentOK()
			code, ok := mongoWriteCount(doc.Lookup("code"))
			if !valid || !ok || code == 0 {
				return 0, 0, writegate.ErrAcknowledgementUncertain
			}
		}
		rejected = len(rows) > 0
	}
	if err != nil || rejected {
		var server mongo.ServerError
		if !priorWrite && hasCount && count == 0 && xerror.As(err, &server) && server.HasErrorCode(collectionUUIDMismatch) {
			return 0, 0, xerror.DestinationConstraintViolation().WithPublicDetail("The MongoDB collection changed before the write.")
		}
		if !priorWrite && !multi && hasCount && count == 0 && rejected {
			return 0, 0, xerror.DestinationConstraintViolation().WithPublicDetail("MongoDB rejected the write.")
		}
		return 0, 0, writegate.ErrAcknowledgementUncertain
	}
	if !hasCount {
		return 0, 0, writegate.ErrAcknowledgementUncertain
	}
	var modified int64
	if update {
		var ok bool
		modified, ok = mongoWriteCount(raw.Lookup("nModified"))
		if !ok || modified > count || raw.Lookup("upserted").Type != 0 {
			return 0, 0, writegate.ErrAcknowledgementUncertain
		}
	}
	return count, modified, nil
}

func mongoWriteCount(value bson.RawValue) (int64, bool) {
	if count, ok := value.Int32OK(); ok {
		return int64(count), count >= 0
	}
	count, ok := value.Int64OK()
	return count, ok && count >= 0
}
