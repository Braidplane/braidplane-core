package mongo

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/drivertest"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Script server replies while letting the driver construct commands and manage cursors.
type captureFixture struct {
	*Connector
	server   *drivertest.MockDeployment
	commands []bson.Raw
	limits   types.ExecutionLimits
	position SnapshotPosition
}

func newCaptureFixture(t *testing.T) *captureFixture {
	t.Helper()
	f := &captureFixture{
		server:   drivertest.NewMockDeployment(),
		limits:   types.ExecutionLimits{ReadOnly: true, ConnectorTimeout: 5 * time.Second, MaxResultRows: 2, MaxResponseBytes: 4096},
		position: SnapshotPosition{ReplicaSet: "rs", Database: "db", Collection: "items", At: bson.Timestamp{T: 10, I: 1}, CollectionID: bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("original-uuid-01")}},
	}
	opts := options.Client().SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		f.commands = append(f.commands, append(bson.Raw(nil), e.Command...))
	}})
	//nolint:staticcheck // The pinned v2 driver's in-memory MockDeployment requires this test-only hook.
	opts.Deployment = f.server
	client, err := mongo.Connect(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })
	f.Connector = &Connector{client: client, database: "db"}
	return f
}

func captureBatch(docs ...any) bson.D {
	if docs == nil {
		docs = []any{}
	}
	return bson.D{{Key: "ok", Value: 1}, {Key: "cursor", Value: bson.M{"id": int64(0), "ns": "db.items", "firstBatch": docs}}}
}

func collectionReply(id bson.Binary) bson.D {
	return captureBatch(bson.M{"name": "items", "type": "collection", "info": bson.M{"uuid": id}})
}

func (f *captureFixture) identify() {
	f.server.AddResponses(bson.D{{Key: "ok", Value: 1}, {Key: "setName", Value: "rs"}}, collectionReply(f.position.CollectionID))
}

func captureBound(cursor string) string { return `{"cursor":"` + cursor + `"}` }

const captureStatement = `{"operation":"collection_changes","collection":"items"}`

func TestSnapshotCaptureReplay(t *testing.T) {
	t.Parallel()
	f := newCaptureFixture(t)
	ctx := t.Context()
	docs := captureBatch(bson.M{"_id": "a"}, bson.M{"_id": "b"})
	probe := captureBatch()
	probe[1].Value.(bson.M)["atClusterTime"] = f.position.At
	f.identify()
	f.server.AddResponses(probe, docs)
	out, err := f.executeCapture(ctx, json.RawMessage(captureStatement), CaptureWindow{}, f.limits)
	require.NoError(t, err)
	require.Equal(t, 2, *out.DocumentCount)
	require.Equal(t, "snapshot", out.Documents[0]["operation"])
	require.JSONEq(t, `{"_id":"a"}`, out.Documents[0]["payload"].(string))
	require.JSONEq(t, `{"_id":"b"}`, out.Documents[1]["document_key"].(string))
	window := CaptureWindow{Upper: captureBound(out.ChangeCursor)}
	bound, err := decodeCaptureBound(json.RawMessage(window.Upper))
	require.NoError(t, err)
	require.Equal(t, ChangePosition{SnapshotPosition: f.position}, bound.Position)
	require.EqualValues(t, 2, bound.Count)
	f.identify()
	f.server.AddResponses(docs)
	replay, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
	require.NoError(t, err)
	require.Equal(t, out, replay)
	find := f.commands[len(f.commands)-1]
	seconds, increment := find.Lookup("readConcern", "atClusterTime").Timestamp()
	actualTime := bson.Timestamp{T: seconds, I: increment}
	require.Equal(t, f.position.At, actualTime)
	subtype, id := find.Lookup("collectionUUID").Binary()
	actualID := bson.Binary{Subtype: subtype, Data: id}
	require.Equal(t, f.position.CollectionID, actualID)

	f.identify()
	f.server.AddResponses(captureBatch(bson.M{"_id": "a"}))
	partial, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, partial)
}

func captureEvent(key string) bson.M {
	return bson.M{"_id": bson.M{"_data": key}, "clusterTime": bson.Timestamp{T: 11}, "operationType": "delete", "documentKey": bson.M{"_id": key}}
}

func TestChangeCaptureResumeAndReplay(t *testing.T) {
	t.Parallel()
	f := newCaptureFixture(t)
	f.limits.MaxResultRows = 1
	ctx := t.Context()
	initial, err := (&CaptureRows{Next: ChangePosition{SnapshotPosition: f.position}}).Cursor()
	require.NoError(t, err)
	window := CaptureWindow{Lower: captureBound(initial)}
	poll := func(key string) string {
		t.Helper()
		f.identify()
		f.server.AddResponses(captureBatch(captureEvent(key)), collectionReply(f.position.CollectionID))
		out, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
		require.NoError(t, err)
		require.Equal(t, 1, *out.DocumentCount)
		require.Equal(t, "delete", out.Documents[0]["operation"])
		require.Equal(t, `{"_id":"`+key+`"}`, out.Documents[0]["document_key"])
		bound, err := decodeCaptureBound(json.RawMessage(captureBound(out.ChangeCursor)))
		require.NoError(t, err)
		require.Equal(t, f.position, bound.Position.SnapshotPosition)
		require.Equal(t, key, bound.Position.Token.Lookup("_data").StringValue())
		return captureBound(out.ChangeCursor)
	}
	first := poll("a")
	stage := func() bson.Raw {
		return f.commands[len(f.commands)-2].Lookup("pipeline", "0", "$changeStream").Document()
	}
	seconds, increment := stage().Lookup("startAtOperationTime").Timestamp()
	actualTime := bson.Timestamp{T: seconds, I: increment}
	require.Equal(t, f.position.At, actualTime)
	window.Upper = first
	f.limits.MaxResultRows = 2
	require.Equal(t, first, poll("a"))
	window = CaptureWindow{Lower: first}
	f.limits.MaxResultRows = 1
	second := poll("b")
	require.NotEqual(t, first, second)
	require.Equal(t, "a", stage().Lookup("resumeAfter", "_data").StringValue())
}

func TestEmptyChangeWindowDoesNotConsumeLaterEvents(t *testing.T) {
	t.Parallel()
	f := newCaptureFixture(t)
	ctx := t.Context()
	initial, err := (&CaptureRows{Next: ChangePosition{SnapshotPosition: f.position}}).Cursor()
	require.NoError(t, err)
	window := CaptureWindow{Lower: captureBound(initial)}
	f.identify()
	open := captureBatch()
	open[1].Value.(bson.M)["id"] = int64(42)
	open[1].Value.(bson.M)["postBatchResumeToken"] = bson.M{"_data": "idle"}
	killed := bson.D{{Key: "ok", Value: 1}, {Key: "cursorsKilled", Value: bson.A{int64(42)}}}
	f.server.AddResponses(open, collectionReply(f.position.CollectionID), killed)
	out, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
	require.NoError(t, err)
	require.Empty(t, out.Documents)
	window.Upper = captureBound(out.ChangeCursor)
	bound, err := decodeCaptureBound(json.RawMessage(window.Upper))
	require.NoError(t, err)
	require.Zero(t, bound.Count)
	require.Equal(t, "idle", bound.Position.Token.Lookup("_data").StringValue())

	before := len(f.commands)
	f.identify()
	replay, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
	require.NoError(t, err)
	require.Equal(t, out, replay)
	require.Len(t, f.commands[before:], 2)
	require.Equal(t, "listCollections", f.commands[before+1].Index(0).Key())

	f.identify()
	f.server.AddResponses(captureBatch())
	failed, err := f.executeCapture(ctx, json.RawMessage(captureStatement), CaptureWindow{Lower: window.Lower}, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, failed)

	window.Upper = window.Lower // A snapshot without a token cannot close an empty poll.
	f.identify()
	invalid, err := f.executeCapture(ctx, json.RawMessage(captureStatement), window, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, invalid)
}

func TestCaptureRejectsReplacement(t *testing.T) {
	t.Parallel()
	f := newCaptureFixture(t)
	ctx := t.Context()
	prior := f.position
	replacement := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("replacement-uuid")}
	f.position.CollectionID = replacement
	f.identify()
	snapshot, err := f.ReadCollectionSnapshot(ctx, "items", &prior, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, snapshot)
	from := ChangePosition{SnapshotPosition: prior}
	f.identify()
	changes, err := f.ReadCollectionChanges(ctx, "items", from, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, changes)

	// Replacement after Watch resolved the name must discard even a complete batch.
	f.position = prior
	f.identify()
	f.limits.MaxResultRows = 1
	f.server.AddResponses(captureBatch(captureEvent("a")), collectionReply(replacement))
	changes, err = f.ReadCollectionChanges(ctx, "items", from, f.limits)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Nil(t, changes)
}

func TestChangeReadFailureDiscardsPosition(t *testing.T) {
	t.Parallel()
	lost := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: int32(286)}, {Key: "errmsg", Value: "history lost"}}
	for _, tc := range []struct {
		name    string
		token   bson.Raw
		replies []bson.D
	}{
		{"malformed token", bson.Raw{1}, nil},
		{"history lost", nil, []bson.D{lost}},
		{"closed stream after event", nil, []bson.D{captureBatch(captureEvent("a"))}},
		{"invalid second event", nil, []bson.D{captureBatch(captureEvent("a"), bson.M{"_id": bson.M{"_data": "b"}, "clusterTime": bson.Timestamp{T: 12}})}},
		{"collection vanished after poll", nil, []bson.D{captureBatch(captureEvent("a"), captureEvent("b")), captureBatch()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCaptureFixture(t)
			f.identify()
			f.server.AddResponses(tc.replies...)
			batch, err := f.ReadCollectionChanges(t.Context(), "items", ChangePosition{SnapshotPosition: f.position, Token: tc.token}, f.limits)
			require.ErrorIs(t, err, xerror.SourceQueryInvalid())
			require.Nil(t, batch)
		})
	}
}

func TestCaptureWindowValidation(t *testing.T) {
	t.Parallel()
	f := newCaptureFixture(t)
	rows := CaptureRows{Next: ChangePosition{SnapshotPosition: f.position}}
	bound := func() string {
		t.Helper()
		cursor, err := rows.Cursor()
		require.NoError(t, err)
		return captureBound(cursor)
	}
	lower := bound()
	token, err := bson.Marshal(bson.M{"_data": "event"})
	require.NoError(t, err)
	rows.Next.Token = token
	eventBound := bound()
	rows.Next.At.I++
	shifted := bound()
	rows.Documents = make([]map[string]any, 3)
	oversized := bound()
	for _, tc := range []struct {
		name     string
		window   CaptureWindow
		maxBytes int64
		want     error
	}{
		{"no metadata budget", CaptureWindow{}, 256, xerror.ExecutionResponseSizeExceeded()},
		{"too many rows", CaptureWindow{Upper: oversized}, 4096, xerror.ExecutionRowLimitExceeded()},
		{"event as snapshot", CaptureWindow{Upper: eventBound}, 4096, xerror.SourceQueryInvalid()},
		{"different snapshot times", CaptureWindow{Lower: lower, Upper: shifted}, 4096, xerror.SourceQueryInvalid()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := f.limits
			limits.MaxResponseBytes = tc.maxBytes
			out, err := f.executeCapture(t.Context(), json.RawMessage(captureStatement), tc.window, limits)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, out)
			require.Empty(t, f.commands)
		})
	}
}

func TestSnapshotCaptureDiscardsFailedReads(t *testing.T) {
	t.Parallel()
	expired := bson.D{{Key: "ok", Value: 0}, {Key: "code", Value: int32(239)}, {Key: "errmsg", Value: "snapshot expired"}}
	probe := captureBatch()
	probe[1].Value.(bson.M)["atClusterTime"] = bson.Timestamp{T: 10, I: 1}
	for _, tc := range []struct {
		name    string
		replies []bson.D
		want    error
	}{
		{"probe rejected", []bson.D{expired}, xerror.SourceQueryInvalid()},
		{"missing snapshot time", []bson.D{captureBatch()}, xerror.ExecutionFailed()},
		{"expired before scan", []bson.D{probe, expired}, xerror.SourceQueryInvalid()},
		{"row overflow", []bson.D{probe, captureBatch(bson.M{"_id": "a"}, bson.M{"_id": "b"}, bson.M{"_id": "c"})}, xerror.ExecutionRowLimitExceeded()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCaptureFixture(t)
			f.identify()
			f.server.AddResponses(tc.replies...)
			out, err := f.executeCapture(t.Context(), json.RawMessage(captureStatement), CaptureWindow{}, f.limits)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, out)
		})
	}
}
