package mongo

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ChangePosition starts immediately after a snapshot or resumes a delivered
// batch. Keep the opaque BSON token with the original snapshot identity.
type ChangePosition struct {
	SnapshotPosition
	Token bson.Raw `json:"-" bson:"token,omitempty"`
}

// CollectionChanges carries raw change events, including update descriptions
// and delete keys. Commit Next only after the entire batch has been delivered.
type CollectionChanges struct {
	Events []bson.Raw
	Next   ChangePosition
}

// ReadCollectionChanges polls a single replica-set collection. An empty poll
// can advance the resume token without changing the snapshot timestamp.
func (c *Connector) ReadCollectionChanges(ctx context.Context, collection string, from ChangePosition, limits types.ExecutionLimits) (*CollectionChanges, error) {
	if err := c.validateCapture(ctx, collection, limits); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.ConnectorTimeout)
	defer cancel()
	current, err := c.collectionIdentity(ctx, collection)
	if err != nil {
		return nil, err
	}
	if !current.matches(from.SnapshotPosition) {
		return nil, invalidChangePosition()
	}
	opts := options.ChangeStream().SetBatchSize(1).SetMaxAwaitTime(min(200*time.Millisecond, limits.ConnectorTimeout/2))
	if from.Token == nil {
		opts.SetStartAtOperationTime(&from.At)
	} else {
		if !validResumeToken(from.Token) {
			return nil, invalidChangePosition()
		}
		opts.SetResumeAfter(from.Token)
	}
	stream, err := c.client.Database(c.database).Collection(collection).Watch(ctx, mongo.Pipeline{}, opts)
	if err != nil {
		return nil, changeFailure(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		_ = stream.Close(cleanup)
	}()
	batch, err := collectChanges(ctx, stream, from, limits)
	if err != nil {
		return nil, err
	}
	// Watch resolves a name. Reject a replacement during the poll as well.
	id, err := delegatedCollectionUUID(ctx, c.client.Database(c.database), collection)
	if err != nil {
		return nil, err
	}
	current.CollectionID = id
	if !current.matches(from.SnapshotPosition) {
		return nil, invalidChangePosition()
	}
	return batch, nil
}

func invalidChangePosition() error {
	return xerror.SourceQueryInvalid().WithPublicDetail("MongoDB can no longer resume this collection. Reconcile the destination before starting a new baseline.")
}

func changeFailure(err error) error {
	var server mongo.ServerError
	if xerror.As(err, &server) && (server.HasErrorCode(286) || server.HasErrorCode(260) || server.HasErrorCode(280)) {
		return invalidChangePosition()
	}
	return xerror.ExecutionFailed().With(err)
}

func validResumeToken(token bson.Raw) bool {
	return len(token) <= 16*1024 && token.Validate() == nil && token.Lookup("_data").Type != 0
}

func collectChanges(ctx context.Context, stream *mongo.ChangeStream, from ChangePosition, limits types.ExecutionLimits) (*CollectionChanges, error) {
	out := &CollectionChanges{Next: from}
	remaining := limits.MaxResponseBytes
	for len(out.Events) < limits.MaxResultRows {
		if !stream.TryNext(ctx) {
			if err := stream.Err(); err != nil {
				return nil, changeFailure(err)
			}
			if stream.ID() == 0 {
				return nil, invalidChangePosition()
			}
			if token := stream.ResumeToken(); token != nil {
				if !validResumeToken(token) {
					return nil, invalidChangePosition()
				}
				out.Next.Token = append(bson.Raw(nil), token...)
			}
			break
		}
		accepted, err := out.accept(stream.Current, from, &remaining)
		if err != nil {
			return nil, err
		}
		if !accepted {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, xerror.Wrapf("MongoDB change poll cancelled: %w", err)
	}
	return out, nil
}

// A false result leaves the event for the next poll.
func (out *CollectionChanges) accept(event bson.Raw, from ChangePosition, remaining *int64) (bool, error) {
	ts, i, ok := event.Lookup("clusterTime").TimestampOK()
	if !ok {
		return false, invalidChangePosition()
	}
	when := bson.Timestamp{T: ts, I: i}
	if !when.After(from.At) {
		if from.Token == nil && when == from.At {
			return true, nil
		}
		return false, invalidChangePosition()
	}
	token, ok := event.Lookup("_id").DocumentOK()
	op, _ := event.Lookup("operationType").StringValueOK()
	if !ok || !validResumeToken(token) || event.Lookup("documentKey", "_id").Type == 0 {
		return false, invalidChangePosition()
	}
	switch op {
	case "insert", "replace", "update", "delete":
	default:
		return false, invalidChangePosition()
	}
	if int64(len(event)) > *remaining {
		if len(out.Events) == 0 {
			return false, xerror.ExecutionResponseSizeExceeded()
		}
		return false, nil
	}
	*remaining -= int64(len(event))
	out.Events = append(out.Events, append(bson.Raw(nil), event...))
	out.Next.Token = append(bson.Raw(nil), token...)
	return true, nil
}
