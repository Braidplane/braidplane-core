package mongo

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// CaptureRows represents a snapshot or a batch of changes. Keep Next apart
// from result rows so a sink never receives the raw resume token.
type CaptureRows struct {
	Documents []map[string]any
	Next      ChangePosition `json:"-"`
}

func (snapshot *CollectionSnapshot) Rows(maxBytes int64) (*CaptureRows, error) {
	return captureRows(snapshot.Documents, ChangePosition{SnapshotPosition: snapshot.SnapshotPosition}, true, maxBytes)
}

func (changes *CollectionChanges) Rows(maxBytes int64) (*CaptureRows, error) {
	return captureRows(changes.Events, changes.Next, false, maxBytes)
}

func captureRows(input []bson.Raw, next ChangePosition, baseline bool, maxBytes int64) (*CaptureRows, error) {
	if maxBytes <= 0 {
		return nil, xerror.ExecutionResponseSizeExceeded()
	}
	budget := result.NewResponseBudget(maxBytes)
	if err := budget.Charge(2); err != nil {
		return nil, err
	}
	out := &CaptureRows{Next: next, Documents: make([]map[string]any, 0, len(input))}
	for index, raw := range input {
		row, err := captureRow(raw, next.SnapshotPosition, baseline)
		if err != nil {
			return nil, err
		}
		if index > 0 {
			err = budget.Charge(1)
		}
		if err == nil {
			err = budget.ChargeJSON(row)
		}
		if err != nil {
			if baseline || index == 0 {
				return nil, err
			}
			break
		}
		out.Documents = append(out.Documents, row)
	}
	// A later poll can produce a different post-batch token. For a nonempty
	// window keep the exact final event token so a retry can reproduce it.
	if !baseline && len(out.Documents) > 0 {
		out.Next.Token = append(bson.Raw(nil), input[len(out.Documents)-1].Lookup("_id").Document()...)
	}
	return out, nil
}

func captureRow(raw bson.Raw, position SnapshotPosition, baseline bool) (map[string]any, error) {
	op := "snapshot"
	key := raw.Lookup("_id")
	payload := raw
	at := position.At
	digest := sha256.New()
	digest.Write(position.CollectionID.Data)
	if baseline {
		digest.Write([]byte("snapshot"))
		digest.Write(binary.BigEndian.AppendUint32(nil, at.T))
		digest.Write(binary.BigEndian.AppendUint32(nil, at.I))
		digest.Write([]byte{byte(key.Type)})
		digest.Write(key.Value)
	} else {
		op, _ = raw.Lookup("operationType").StringValueOK()
		key = raw.Lookup("documentKey", "_id")
		token, ok := raw.Lookup("_id").DocumentOK()
		if !ok || !validResumeToken(token) {
			return nil, invalidChangePosition()
		}
		digest.Write([]byte("event"))
		digest.Write(token)
		t, i, ok := raw.Lookup("clusterTime").TimestampOK()
		if !ok {
			return nil, invalidChangePosition()
		}
		at = bson.Timestamp{T: t, I: i}
		switch op {
		case "insert", "replace":
			payload, _ = raw.Lookup("fullDocument").DocumentOK()
		case "update":
			payload, _ = raw.Lookup("updateDescription").DocumentOK()
		case "delete":
			payload = nil
		default:
			return nil, invalidChangePosition()
		}
	}
	if key.Type == 0 || op != "delete" && payload == nil {
		return nil, invalidChangePosition()
	}
	keyJSON, err := bson.MarshalExtJSON(bson.D{{Key: "_id", Value: key}}, true, false)
	if err != nil {
		return nil, xerror.ExecutionFailed().With(err)
	}
	row := map[string]any{"event_id": hex.EncodeToString(digest.Sum(nil)), "operation": op, "document_key": string(keyJSON), "cluster_seconds": int64(at.T), "cluster_increment": int64(at.I), "payload": nil}
	if payload != nil {
		value, err := bson.MarshalExtJSON(payload, true, false)
		if err != nil {
			return nil, xerror.ExecutionFailed().With(err)
		}
		row["payload"] = string(value)
	}
	return row, nil
}
