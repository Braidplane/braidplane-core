package mongo

import (
	"bytes"
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// SnapshotPosition identifies a specific collection and snapshot time.
type SnapshotPosition struct {
	ReplicaSet   string
	Database     string
	Collection   string
	At           bson.Timestamp
	CollectionID bson.Binary
}

// CollectionSnapshot holds a complete, bounded baseline before delivery.
// At is the inclusive snapshot boundary, not a committed resume token.
type CollectionSnapshot struct {
	SnapshotPosition
	Documents []bson.Raw
}

// ReadCollectionSnapshot scans an existing ordinary replica-set collection.
// A nil position asks the server for a fresh snapshot. A retry supplies the
// original position and restarts the entire scan. Never mix pages across runs.
func (c *Connector) ReadCollectionSnapshot(ctx context.Context, collection string, prior *SnapshotPosition, limits types.ExecutionLimits) (*CollectionSnapshot, error) {
	if err := c.validateCapture(ctx, collection, limits); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.ConnectorTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, xerror.Wrapf("MongoDB snapshot cancelled: %w", err)
	}
	position, err := c.collectionIdentity(ctx, collection)
	if err != nil {
		return nil, err
	}
	db := c.client.Database(c.database)
	id := position.CollectionID
	var at bson.Timestamp
	if prior != nil {
		if !position.matches(*prior) {
			return nil, xerror.SourceQueryInvalid().WithPublicDetail("The collection or snapshot position changed. Reconcile the destination before starting a new baseline.")
		}
		at = prior.At
	} else {
		// Get the server's read timestamp without consuming a document or holding
		// a cursor. Driver snapshot sessions also add readConcern to killCursors,
		// which MongoDB rejects on an interrupted scan.
		var reply struct {
			Cursor struct {
				At bson.Timestamp `bson:"atClusterTime"`
				ID int64          `bson:"id"`
			} `bson:"cursor"`
		}
		err := db.RunCommand(ctx, bson.D{
			{Key: "find", Value: collection},
			{Key: "collectionUUID", Value: id},
			{Key: "filter", Value: bson.M{"_id": bson.M{"$in": bson.A{}}}},
			{Key: "singleBatch", Value: true},
			{Key: "readConcern", Value: bson.M{"level": "snapshot"}},
		}).Decode(&reply)
		if err != nil {
			return nil, snapshotFailure(err)
		}
		at = reply.Cursor.At
		if at.IsZero() || reply.Cursor.ID != 0 {
			return nil, xerror.ExecutionFailed().Detail("MongoDB did not supply a snapshot time")
		}
	}
	cursor, err := db.RunCommandCursor(ctx, bson.D{
		{Key: "find", Value: collection},
		{Key: "collectionUUID", Value: id},
		{Key: "sort", Value: bson.M{"_id": 1}},
		{Key: "batchSize", Value: 1},
		{Key: "readConcern", Value: bson.M{"level": "snapshot", "atClusterTime": at}},
	})
	if err != nil {
		return nil, snapshotFailure(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		_ = cursor.Close(cleanup)
	}()
	cursor.SetBatchSize(1)
	position.At = at
	return collectSnapshot(ctx, cursor, position, limits)
}

func (p SnapshotPosition) matches(prior SnapshotPosition) bool {
	return !prior.At.IsZero() && p.ReplicaSet == prior.ReplicaSet && p.Database == prior.Database && p.Collection == prior.Collection && p.CollectionID.Subtype == prior.CollectionID.Subtype && bytes.Equal(p.CollectionID.Data, prior.CollectionID.Data)
}

func snapshotFailure(err error) error {
	var server mongo.ServerError
	if xerror.As(err, &server) && server.HasErrorCode(239) {
		return xerror.SourceQueryInvalid().WithPublicDetail("The MongoDB snapshot has expired. Reconcile the destination before starting a new baseline.")
	}
	return xerror.ExecutionFailed().With(err)
}

func collectSnapshot(ctx context.Context, cursor *mongo.Cursor, position SnapshotPosition, limits types.ExecutionLimits) (*CollectionSnapshot, error) {
	snapshot := &CollectionSnapshot{SnapshotPosition: position}
	remaining := limits.MaxResponseBytes
	for cursor.Next(ctx) {
		if len(snapshot.Documents) >= limits.MaxResultRows {
			return nil, xerror.ExecutionRowLimitExceeded()
		}
		if int64(len(cursor.Current)) > remaining {
			return nil, xerror.ExecutionResponseSizeExceeded()
		}
		if cursor.Current.Validate() != nil || cursor.Current.Lookup("_id").Type == 0 {
			return nil, xerror.ExecutionFailed().Detail("Invalid MongoDB snapshot document")
		}
		remaining -= int64(len(cursor.Current))
		snapshot.Documents = append(snapshot.Documents, append(bson.Raw(nil), cursor.Current...))
	}
	if err := cursor.Err(); err != nil {
		return nil, snapshotFailure(err)
	}
	if err := ctx.Err(); err != nil {
		return nil, xerror.Wrapf("MongoDB snapshot cancelled: %w", err)
	}
	return snapshot, nil
}

func (c *Connector) validateCapture(ctx context.Context, collection string, limits types.ExecutionLimits) error {
	if !validDelegatedCollection(collection) || !limits.ReadOnly || limits.ConnectorTimeout <= 0 || limits.MaxResultRows <= 0 || limits.MaxResponseBytes <= 0 || c.provider != nil || providercall.HasCheck(ctx) || writegate.HasGuard(ctx) || sinkbinding.IsSinkExecution(ctx) {
		return xerror.SourceQueryInvalid().Detail("MongoDB capture requires a bounded, read-only collection source without delegation")
	}
	return nil
}

func (c *Connector) collectionIdentity(ctx context.Context, collection string) (SnapshotPosition, error) {
	db := c.client.Database(c.database)
	var hello struct {
		SetName string `bson:"setName"`
	}
	if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return SnapshotPosition{}, snapshotFailure(err)
	}
	if hello.SetName == "" {
		return SnapshotPosition{}, xerror.SourceQueryInvalid().Detail("MongoDB snapshots require a replica set")
	}
	id, err := delegatedCollectionUUID(ctx, db, collection)
	if err != nil {
		return SnapshotPosition{}, err
	}
	return SnapshotPosition{ReplicaSet: hello.SetName, Database: c.database, Collection: collection, CollectionID: id}, nil
}
