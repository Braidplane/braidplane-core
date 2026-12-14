package mongo

import (
	"context"
	"encoding/json"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func validUpsertField(name string) bool {
	return name != "" && strings.TrimSpace(name) == name && !strings.ContainsAny(name, ".$\x00{}")
}

// Prepare the entire batch before dispatch. A caller cannot supply a filter,
// an update expression, or a second mapping for the unique destination key.
func (q mongoQueryData) upsertModels(raw map[string]any, size int) ([]mongo.WriteModel, error) {
	invalid := xerror.InvalidInput(xerror.Query)
	key, _ := raw["key_field"].(string)
	if !validUpsertField(key) || raw["documents"] != "{{input}}" || raw["collection"] != q.Collection || !validDelegatedCollection(q.Collection) {
		return nil, invalid.WithPublicDetail("Set a fixed MongoDB collection and key_field and bind documents to {{input}}.")
	}
	for field := range raw {
		switch field {
		case "type", "collection", "operation", "documents", "key_field":
		default:
			return nil, invalid.WithPublicDetail("MongoDB upsert_many accepts only collection, key_field and documents.")
		}
	}
	if len(q.Documents) == 0 || len(q.Documents) > 500 || size > 8<<20 {
		return nil, invalid.WithPublicDetail("Use 1 to 500 documents and at most 8 MiB per MongoDB upsert statement.")
	}
	seen := make(map[string]bool, len(q.Documents))
	models := make([]mongo.WriteModel, 0, len(q.Documents))
	for _, doc := range q.Documents {
		id, _ := doc[key].(string)
		if strings.TrimSpace(id) == "" || seen[id] {
			return nil, invalid.WithPublicDetail("Each MongoDB upsert needs a nonblank string key that appears only once in the batch.")
		}
		seen[id] = true
		fields := bson.M{}
		for name, value := range doc {
			if name == key {
				continue
			}
			if name == "_id" || !validUpsertField(name) {
				return nil, invalid.WithPublicDetail("Map the key once and use ordinary top-level field names for MongoDB upserts.")
			}
			switch value.(type) {
			case nil, string, bool, json.Number:
				fields[name] = value
			default:
				return nil, invalid.WithPublicDetail("MongoDB upserts require flat documents with scalar fields.")
			}
		}
		if len(fields) == 0 {
			return nil, invalid.WithPublicDetail("Supply at least one field to update besides the MongoDB key.")
		}
		models = append(models, mongo.NewUpdateOneModel().SetFilter(bson.M{"_id": id}).
			SetUpdate(bson.M{"$set": fields}).SetCollation(&options.Collation{Locale: "simple"}).SetUpsert(true))
	}
	return models, nil
}

func executeUpsertMany(ctx context.Context, coll *mongo.Collection, q mongoQueryData, raw map[string]any, size int) (*result.MongoDBResult, error) {
	if !sinkbinding.IsSinkExecution(ctx) {
		return nil, xerror.InvalidInput(xerror.Query).WithPublicDetail("Use MongoDB upsert_many in a pipeline sink.")
	}
	models, err := q.upsertModels(raw, size)
	if err != nil {
		return nil, writegate.ErrPreparationFailed.With(err).WithPublicDetail(xerror.PublicDetail(err))
	}
	if err := writegate.BeforeWrite(ctx); err != nil {
		return nil, writegate.MarkUndispatched(err)
	}
	reply, err := coll.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
	// An ordered bulk write can stop after a committed prefix. A lost
	// acknowledgement also leaves the set of applied keys unknown.
	if err != nil || reply == nil || !reply.Acknowledged || reply.MatchedCount+reply.UpsertedCount != int64(len(models)) {
		return nil, writegate.ErrAcknowledgementUncertain.WithPublicDetail("MongoDB did not confirm every upsert. Compare each input key with the destination before retrying.")
	}
	return &result.MongoDBResult{MatchedCount: &reply.MatchedCount, ModifiedCount: &reply.ModifiedCount, UpsertedCount: &reply.UpsertedCount}, nil
}
