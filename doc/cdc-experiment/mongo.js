// Loaded by run.py into the admin shell of the disposable replica set.
function equal(expected, actual) {
    if (EJSON.stringify(expected) !== EJSON.stringify(actual)) {
        throw new Error("Expected " + EJSON.stringify(expected) + ", got " + EJSON.stringify(actual));
    }
}
const sample = db.getSiblingDB("sample");
const majority = {w: "majority"};
const show = (label, value) => print(label + " " + EJSON.stringify(value));
const reader = () => new Mongo(
    "mongodb://capture:cdc-reader@127.0.0.1:27017/sample?directConnection=true&authSource=sample"
).getDB("sample");

show("version and replica set", {version: db.version(), set: db.hello().setName});
sample.createCollection("items");
sample.createRole({
    role: "captureOnly",
    privileges: [{resource: {db: "sample", collection: "items"}, actions: ["find", "changeStream"]}],
    roles: []
});
sample.createUser({user: "capture", pwd: "cdc-reader", roles: ["captureOnly"]});

const seed = sample.runCommand({
    insert: "items", documents: [{_id: 0, value: "seed"}], writeConcern: majority
});
const snapshotTime = seed.operationTime;
const capture = reader();
let denied;
try {
    capture.runCommand({delete: "items", deletes: [{q: {_id: 0}, limit: 1}]});
} catch (error) {
    denied = error;
}
equal(13, denied?.code);
show("capture write denied", 13);
sample.items.insertOne({_id: 1, value: "inserted"}, {writeConcern: majority});
const snapshot = capture.runCommand({
    find: "items", sort: {_id: 1}, readConcern: {level: "snapshot", atClusterTime: snapshotTime}
});
equal([{_id: 0, value: "seed"}], snapshot.cursor.firstBatch);
show("snapshot", {atClusterTime: snapshotTime, rows: snapshot.cursor.firstBatch});

function take(stream) {
    for (let attempt = 0; attempt < 10; attempt++) {
        const event = stream.tryNext();
        if (event) return event;
    }
    throw new Error("Timed out waiting for a change event");
}

function trace(label, event) {
    show(label, {
        operation: event.operationType, key: event.documentKey,
        at: event.clusterTime, token: event._id,
        document: event.fullDocument, changes: event.updateDescription
    });
}

const atSnapshot = {startAtOperationTime: snapshotTime, maxAwaitTimeMS: 500};
const first = capture.items.watch([], atSnapshot);
const boundary = take(first);
equal("insert", boundary.operationType);
equal(0, boundary.documentKey._id);
equal(snapshotTime, boundary.clusterTime);
trace("inclusive snapshot boundary", boundary);
const inserted = take(first);
equal("insert", inserted.operationType);
equal(1, inserted.documentKey._id);
trace("first read (unacknowledged)", inserted);
first.close();

sample.items.updateOne({_id: 1}, {$set: {value: "updated"}}, {writeConcern: majority});
sample.items.deleteOne({_id: 1}, {writeConcern: majority});
const replay = reader().items.watch([], atSnapshot);
equal(boundary._id, take(replay)._id);
const repeated = take(replay);
equal(inserted._id, repeated._id);
trace("fresh reader, old checkpoint", repeated);
const updated = take(replay);
const deleted = take(replay);
equal("update", updated.operationType);
equal(1, updated.documentKey._id);
equal("updated", updated.updateDescription.updatedFields.value);
equal("delete", deleted.operationType);
equal(1, deleted.documentKey._id);
trace("fresh reader, old checkpoint", updated);
trace("fresh reader, old checkpoint", deleted);
replay.close();

const resume = {resumeAfter: inserted._id, maxAwaitTimeMS: 500};
const restarted = reader().items.watch([], resume);
const resumedUpdate = take(restarted);
const resumedDelete = take(restarted);
equal(updated._id, resumedUpdate._id);
equal(deleted._id, resumedDelete._id);
trace("fresh reader after acknowledging insert", resumedUpdate);
trace("fresh reader after acknowledging insert", resumedDelete);
restarted.close();

// Take a second snapshot without a writer-supplied timestamp. Interrupt the
// scan after one batch and change documents the reader has not visited yet.
sample.items.insertMany([{_id: 2}, {_id: 3}, {_id: 4}], {writeConcern: majority});
const initial = capture.runCommand({
    find: "items", sort: {_id: 1}, batchSize: 1, readConcern: {level: "snapshot"}
}).cursor;
equal([0], initial.firstBatch.map(row => row._id));
const handoff = initial.atClusterTime;
assert(handoff, "The snapshot must supply its own atClusterTime");
show("reader snapshot", {atClusterTime: handoff, first: initial.firstBatch});
capture.runCommand({killCursors: "items", cursors: [initial.id]});

sample.items.insertOne({_id: 5}, {writeConcern: majority});
sample.items.updateOne({_id: 2}, {$set: {value: "later"}}, {writeConcern: majority});
sample.items.deleteOne({_id: 3}, {writeConcern: majority});

const fresh = reader();
const scan = fresh.runCommand({
    find: "items", sort: {_id: 1}, batchSize: 1,
    readConcern: {level: "snapshot", atClusterTime: handoff}
}).cursor;
const rows = [...scan.firstBatch];
let cursor = scan.id;
for (let page = 0; page < 5 && !cursor.isZero(); page++) {
    const next = fresh.runCommand({getMore: cursor, collection: "items", batchSize: 1}).cursor;
    rows.push(...next.nextBatch);
    cursor = next.id;
}
equal(true, cursor.isZero());
equal([{_id: 0, value: "seed"}, {_id: 2}, {_id: 3}, {_id: 4}], rows);
show("resumed snapshot", rows);

// A snapshot includes all writes through its timestamp, even when several
// events share it. Drain that boundary before accepting later events.
const delta = reader().items.watch([], {startAtOperationTime: handoff, maxAwaitTimeMS: 500});
function afterSnapshot() {
    for (let i = 0; i < 10; i++) {
        const event = take(delta);
        if (event.clusterTime.compare(handoff) > 0) return event;
    }
    throw new Error("Too many events at the snapshot boundary");
}
const change = afterSnapshot();
equal("insert", change.operationType);
equal(5, change.documentKey._id);
const nextUpdate = afterSnapshot();
equal("update", nextUpdate.operationType);
equal("later", nextUpdate.updateDescription.updatedFields.value);
equal(2, nextUpdate.documentKey._id);
delta.close();

const fromUpdate = {resumeAfter: nextUpdate._id, maxAwaitTimeMS: 500};
const continued = reader().items.watch([], fromUpdate);
const removal = take(continued);
equal("delete", removal.operationType);
equal(3, removal.documentKey._id);
trace("reader restart", removal);
continued.close();

// Do not let a replacement collection under the same name join the old stream.
sample.items.drop({writeConcern: majority});
sample.createCollection("items");
sample.items.insertOne({_id: 3, value: "replacement"}, {writeConcern: majority});
const old = reader().items.watch([], {resumeAfter: removal._id, maxAwaitTimeMS: 500});
equal("drop", take(old).operationType);
const invalidation = take(old);
equal("invalidate", invalidation.operationType);
show("collection replacement", invalidation.operationType);
old.close();

// Force the oplog past the saved token using unobserved writes.
const oplog = db.getSiblingDB("local").getCollection("oplog.rs");
const data = "x".repeat(512 * 1024);
let oldest;
for (let i = 0; i < 256; i++) {
    sample.churn.insertOne({data}, {writeConcern: majority});
    if (i % 8 !== 7) continue;
    sleep(250);  // Let the fixture's background oplog truncation run.
    oldest = oplog.find().sort({$natural: 1}).limit(1).next().ts;
    if (oldest.compare(inserted.clusterTime) > 0) break;
}
show("oplog size", db.getReplicationInfo().logSizeMB);
show("oldest oplog entry after churn", oldest);
equal(true, oldest.compare(inserted.clusterTime) > 0);
let failure;
try {
    const expired = reader().items.watch([], resume);
    expired.tryNext();
    expired.close();
} catch (error) {
    failure = error;
}
equal(286, failure?.code);
show("expired resume token", {code: failure.code, message: failure.message});

// Simulate an explicit operator decision to start over after history loss.
// A new snapshot is a replacement baseline, never a continuation of old rows.
const baseline = reader().runCommand({
    find: "items", sort: {_id: 1}, readConcern: {level: "snapshot"}
}).cursor;
equal([{_id: 3, value: "replacement"}], baseline.firstBatch);
equal(true, baseline.id.isZero());
assert(baseline.atClusterTime.compare(handoff) > 0);
show("replacement baseline", baseline.firstBatch);
