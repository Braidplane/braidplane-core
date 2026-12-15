package mongo

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const CollectionChangesOperation = "collection_changes"

// CaptureWindow carries trusted pipeline bounds separately from query parameters.
type CaptureWindow struct {
	Lower string
	Upper string
}

type captureKey struct{}

func WithCaptureWindow(ctx context.Context, w CaptureWindow) context.Context {
	return context.WithValue(ctx, captureKey{}, w)
}

func CaptureWindowFromContext(ctx context.Context) *CaptureWindow {
	w, ok := ctx.Value(captureKey{}).(CaptureWindow)
	if !ok {
		return nil
	}
	return &w
}

func CaptureCollection(statement json.RawMessage) (string, bool) {
	var fields map[string]string
	if json.Unmarshal(statement, &fields) != nil || fields["operation"] != CollectionChangesOperation || !validDelegatedCollection(fields["collection"]) || len(fields) != 2 && (len(fields) != 3 || fields["type"] != "mongodb") {
		return "", false
	}
	return fields["collection"], true
}

func (c *Connector) executeCapture(ctx context.Context, statement json.RawMessage, w CaptureWindow, limits types.ExecutionLimits) (*result.MongoDBResult, error) {
	name, ok := CaptureCollection(statement)
	if _, delegated := ctx.Value(delegatedCollectionKey{}).(string); !ok || delegated {
		return nil, xerror.SourceQueryInvalid().Detail("Use a fixed MongoDB collection without delegation")
	}
	if err := c.validateCapture(ctx, name, limits); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.ConnectorTimeout)
	defer cancel()
	var upper *captureCursor
	if w.Upper != "" {
		expected, err := decodeCaptureBound(json.RawMessage(w.Upper))
		if err != nil {
			return nil, err
		}
		if expected.Count > int64(limits.MaxResultRows) {
			return nil, xerror.ExecutionRowLimitExceeded()
		}
		upper = &expected
	}
	// Leave room for the execution envelope, document count and duration.
	const metadataBytes = 256
	budget := limits.MaxResponseBytes - metadataBytes
	if budget <= 0 {
		return nil, xerror.ExecutionResponseSizeExceeded()
	}
	var rows *CaptureRows
	var err error
	if w.Lower == "" {
		var prior *SnapshotPosition
		if upper != nil {
			if upper.Position.Token != nil {
				return nil, invalidChangePosition()
			}
			prior = &upper.Position.SnapshotPosition
		}
		snapshot, readErr := c.ReadCollectionSnapshot(ctx, name, prior, limits)
		if readErr != nil {
			return nil, readErr
		}
		rows, err = snapshot.Rows(budget)
	} else {
		lower, decodeErr := decodeCaptureBound(json.RawMessage(w.Lower))
		if decodeErr != nil {
			return nil, decodeErr
		}
		rows, err = c.pollCapture(ctx, name, lower.Position, upper, limits, budget)
	}
	if err != nil {
		return nil, err
	}
	cursor, err := rows.Cursor()
	if err != nil {
		return nil, err
	}
	if upper != nil {
		var envelope map[string]string
		if json.Unmarshal([]byte(w.Upper), &envelope) != nil || cursor != envelope["cursor"] {
			return nil, invalidChangePosition()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, xerror.Wrapf("MongoDB collection read cancelled: %w", err)
	}
	count := len(rows.Documents)
	return &result.MongoDBResult{OperationType: CollectionChangesOperation, Documents: rows.Documents, DocumentCount: &count, ChangeCursor: cursor}, nil
}

func (c *Connector) pollCapture(ctx context.Context, name string, from ChangePosition, upper *captureCursor, limits types.ExecutionLimits, budget int64) (*CaptureRows, error) {
	if upper != nil {
		if !from.matches(upper.Position.SnapshotPosition) || from.At != upper.Position.At {
			return nil, invalidChangePosition()
		}
		// A previously recorded empty window already has a trusted upper token.
		// Re-polling it could consume events that belong to the following run.
		if upper.Count == 0 {
			identity, err := c.collectionIdentity(ctx, name)
			if err != nil {
				return nil, err
			}
			if !identity.matches(from.SnapshotPosition) || upper.Position.Token == nil {
				return nil, invalidChangePosition()
			}
			return &CaptureRows{Documents: []map[string]any{}, Next: upper.Position}, nil
		}
		limits.MaxResultRows = int(upper.Count)
	}
	batch, err := c.ReadCollectionChanges(ctx, name, from, limits)
	if err != nil {
		return nil, err
	}
	return batch.Rows(budget)
}
