package mongo

import (
	"encoding/base64"
	"encoding/json"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const maxCaptureBound = 16 << 10

// captureCursor is internal checkpoint state. The count bounds a retry to
// the same number of events even if the collection has changed again.
type captureCursor struct {
	Version  int32
	Position ChangePosition
	Count    int64
}

func (rows *CaptureRows) Cursor() (string, error) {
	state := captureCursor{Version: 1, Position: rows.Next, Count: int64(len(rows.Documents))}
	if !state.valid() {
		return "", invalidChangePosition()
	}
	raw, err := bson.Marshal(state)
	if err != nil || base64.RawURLEncoding.EncodedLen(len(raw))+len(`{"cursor":""}`) > maxCaptureBound {
		return "", invalidChangePosition()
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeCaptureBound(bound json.RawMessage) (captureCursor, error) {
	var envelope map[string]string
	if len(bound) > maxCaptureBound || json.Unmarshal(bound, &envelope) != nil || len(envelope) != 1 {
		return captureCursor{}, invalidChangePosition()
	}
	encoded := envelope["cursor"]
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	var state captureCursor
	if err != nil || bson.Unmarshal(raw, &state) != nil || !state.valid() {
		return captureCursor{}, invalidChangePosition()
	}
	canonical, err := bson.Marshal(state)
	if err != nil || base64.RawURLEncoding.EncodeToString(canonical) != encoded {
		return captureCursor{}, invalidChangePosition()
	}
	return state, nil
}

func (c captureCursor) valid() bool {
	p := c.Position
	return c.Version == 1 && c.Count >= 0 && c.Count <= 1<<31-1 && p.Database != "" && p.ReplicaSet != "" && validDelegatedCollection(p.Collection) && p.CollectionID.Subtype == bson.TypeBinaryUUID && len(p.CollectionID.Data) == 16 && !p.At.IsZero() && (p.Token == nil || validResumeToken(p.Token))
}
