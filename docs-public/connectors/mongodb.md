# MongoDB

## Integration status

**Preview. Keyed upserts and [collection changes](#read-changes-from-one-collection) are Beta.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Find, aggregate and count documents, and insert, update or delete documents. Ordinary pipeline sinks can also [upsert by key](#upsert-by-key).
- **Limits.** Watermark queries must apply the filter. Repeating a write requires checking the filter and the effect of the update.
- **Not integrated.** Automatic result paging and whole-document replacement.

[Sort by a stable pair of fields](#sort-by-more-than-one-field) to read one batch at a time.
Each query reads current data. A document can move to another page if its sort key changes.
[Why Core deferred automatic paging](https://github.com/Braidplane/braidplane-core/issues/249#issuecomment-7543289246)

Read documents with find, count, and aggregation operations, or write documents
to a collection. Nested fields remain structured values; inferred schemas are
samples rather than a guarantee that every document has the same shape.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

## Connection settings

| Field | Required | Type | Default | Notes |
|---|:---:|---|---|---|
| `host` | yes | string | — | Hostname or IP of the MongoDB server |
| `port` | yes | integer | 27017 | 1–65535 |
| `database` | yes | string | — | Database name |
| `auth_database` | no | string | `admin` | Authentication database |
| `connect_timeout` | no | integer | 5 | Connection timeout in seconds (1–300) |
| `allow_private_hosts` | no | boolean | `false` | Requires private host access to be enabled for the deployment; hosted/default deployments reject `true` |

## Authentication and permissions

| Field | Required | Notes |
|---|:---:|---|
| `username` | yes | MongoDB user |
| `password` | yes | MongoDB password |

Credentials belong in the connection, never in an operation statement. They are
encrypted at rest and are not returned in API responses. Hosted/default
deployments block loopback and private network endpoints; your laptop’s
`localhost` is not the hosted worker’s network.

Use read-only provider permissions and `read_only: true` for a source. A
destination requires a separate write-capable account scoped to its collection.

## Test and discover

Test the connection and refresh metadata to sample collections and infer BSON
field types. Unreadable collections or documents can be omitted. Mixed field
types and nested documents are preserved; refresh after a schema change.

## Read example

Given a `customers` document with `email: "alex@example.com"` and `name: "Alex"`,
define a text `email` parameter with that address. The result contains the
matching email and name, with `_id` excluded.

```json
{
  "type": "mongodb",
  "collection": "customers",
  "operation": "find",
  "filter": {
    "email": "{{email}}"
  },
  "projection": {
    "_id": 0,
    "email": 1,
    "name": 1
  }
}
```

## Write example

On a writable connection, define text parameters `email` and `name`. Running
this direct operation inserts one document. Repeating an insert can create
duplicates; it is not an upsert.

```json
{
  "type": "mongodb",
  "collection": "customers",
  "operation": "insert_one",
  "document": {
    "email": "{{email}}",
    "name": "{{name}}"
  }
}
```

## Operation reference

| Field | Meaning |
|---|---|
| `type` | `mongodb` |
| `collection` | Target collection |
| `operation` | `find`, `aggregate`, `count_documents`, `insert_one`, `update_one`, `update_many`, `delete_one`, `delete_many`, or `upsert_many` in an ordinary pipeline sink |
| `filter` | Document filter; use a bounded filter for updates/deletes |
| `sort` | A single field mapped to `1` (ascending) or `-1` (descending) |
| `sort_fields` | One to 32 ordered fields for `find`, each with `field` and `direction`. Use this field or `sort`. |
| `limit_value` | Maximum documents to return from `find` |
| `projection` | Field names mapped to inclusion/exclusion flags |
| `document` | Single document for insertion |
| `documents` | For `upsert_many`, set this to `"{{input}}"` to bind the full batch |
| `key_field` | Input field whose string value becomes the destination `_id` |

Parameters use `{{name}}`. Declared scalar parameters bind scalar values. To pass
an object or array, use an undeclared parameter as the entire value of a supported
field such as `filter`, `pipeline`, or `documents`. Set `operation` in the
statement. Use `$literal` for parameter text beginning with `$` in an expression.
See the [API schema](../api/index.md) for aggregation and bulk-write forms.

Use signed 64-bit integers in filters and documents. For a larger identifier,
store and query it as a string, such as `"18446744073709551615"`. Core rejects
an out-of-range integer before sending any writes in the batch. Decimal and
exponent notation use floating point and can lose digits.

Use native MongoDB query and aggregation operators. Core rejects server-side
JavaScript and MongoDB internal operators in query expressions, including
expressions supplied through parameters.

### Sort by more than one field

Use `sort_fields` for a regular `find` query. MongoDB applies the fields in
array order. For paging, end with a unique string or numeric field. This
example uses a unique string `order_key`. Delegated and standing-grant
reads use a single-field `sort`.
[MongoDB sort documentation](https://www.mongodb.com/docs/manual/reference/method/cursor.sort/)

```json
{
  "type": "mongodb",
  "collection": "orders",
  "operation": "find",
  "sort_fields": [{"field": "rank", "direction": 1}, {"field": "order_key", "direction": 1}],
  "limit_value": 100
}
```

For the next page, filter for a higher `rank` or the same `rank` and a higher
`order_key` than the last document. Use immutable, non-null scalar sort fields. Keep each
field's BSON type consistent across documents and keep the order fixed. Each
query reads current data. An insert behind the last pair can be missed. If a
sort value changes, a document can move behind that pair or appear again on a
later page. If you only need a total, use a single aggregation. It can see
changes that earlier pages missed. To match a displayed result, sum the
documents in that complete result.

Keep `limit_value` within the saved query and deployment row limits. Each page
must also fit the response byte limit and finish before the query deadline.
If a page fails or you cancel it, retry from the last successful pair.

## Pipeline behavior

Use `operation_type: mongodb`. Find/aggregate pipeline output is a JSON document
array; row-based consumers normalize it to rows. Count results are metadata.
Sink operations bind the runtime input
through a supported structured field such as `document`. Match a single-document
operation to one object; do not pass a row array to `insert_one`.

An `update_many` can change some documents before MongoDB reports a duplicate
key. If Core warns about a possible partial update, compare the affected
documents with the input before trying the write again. Retained recovery
blocks the repeat write.

### Upsert by key

Use this statement in an ordinary MongoDB pipeline sink when a batch can
contain both new and existing orders. Leave `input` undeclared so Core binds
the rows or JSON array. Direct queries and delegated sinks cannot run this
operation.

```json
{
  "type": "mongodb",
  "collection": "orders",
  "operation": "upsert_many",
  "key_field": "sku",
  "documents": "{{input}}"
}
```

For `{"sku":"A-1","status":"paid"}`, Core looks for the string `_id`
`"A-1"` using binary comparison. It inserts the document if absent or sets
`status` on the existing document. Other fields stay as they were. Core
stores the key as `_id` only. A string and an ObjectId with the same printed
value are different keys. Use a collection that enforces unique `_id` values
across the whole collection. If keys differ only by case, use a collection
with simple collation. A case-insensitive unique index can reject `"a"`
when `"A"` exists. The upsert leaves `"A"` unchanged.

Send 1 to 500 flat documents per batch. The statement after substitution
must fit in 8 MiB of JSON. Give each document a unique, nonblank string key
and at least one other field. Values can be strings, numbers, booleans or
null. Omit a field to keep its old value. Use null to set it to null.
Avoid dots, dollar signs, braces and surrounding spaces in field names.
If the input includes `_id`, select it as the key. Core checks the whole
batch for duplicate keys before it sends any updates.

Set `idempotency_class` to `unsafe` if another run can change the same keys.
Repeating the same batch sets the same values. An older batch can overwrite
a newer edit. MongoDB applies the updates in order and can stop after some
succeed. If a batch fails or the reply is lost, compare every input key
with the destination before starting a new run. Keep competing writes paused
from the start of that check until the new batch finishes.

### Incremental reads

Watermark sources must filter with the previous checkpoint and return the
configured watermark field. Incremental bounds can be referenced inside filters
as `{{runtime.incremental.lower_bound.value}}` and
`{{runtime.incremental.upper_bound.value}}`. Handle the initial empty checkpoint.

### Read changes from one collection

Use `collection_changes` to build an event log for one ordinary collection
on a replica set. This Beta feature is available in source builds that include
the operation. The local fixture used MongoDB 8.2.12.

Configure a read-only source with `find` and `changeStream` on the collection
and `listCollections` on its database. Start the pipeline manually with
your own access. Use an inline query without filters. Saved queries,
delegated runs and runs under a standing grant cannot use this operation.

```yaml
- kind: query
  slug: changed-orders
  query:
    data_source_ref: selected-orders
    operation_type: mongodb
    operation_inline:
      type: mongodb
      operation: collection_changes
      collection: orders
    incremental:
      checkpoint_kind: cursor
      cursor: resume_token
```

Add the destination before running the pipeline. A successful source-only
run can advance the checkpoint. The first run reads the entire collection
at one timestamp. If the collection exceeds the row or byte limit, the
read fails without delivering a partial snapshot.

Core saves the resume token. You can’t supply a starting token or use
cursor bounds for a backfill.

Each later run reads one batch. Run again to drain a backlog. When there
are no changes, Core returns an empty array. Set `empty_input_policy: skip`
on any sink that should leave its destination alone in that case.

If the initial write succeeds but Core cannot save the checkpoint, check
the destination before starting a new run. A new snapshot can assign new
event IDs to unchanged documents because the snapshot time is part of
each ID. Reconcile the baseline by document key or write it to a separate
table before switching over.

Use `event_id` to deduplicate a replay of the same snapshot or change
event. Several events can share a timestamp.
The JSON array preserves their order. Each entry has a `document_key`
containing the original `_id`, plus `cluster_seconds`, `cluster_increment`
and an `operation`. The key and non-null payloads are canonical MongoDB
Extended JSON strings.

| Operation | Payload |
|---|---|
| `snapshot`, `insert`, `replace` | Full document |
| `update` | MongoDB update description, including changed and removed fields |
| `delete` | Null. Use the document key to identify the deleted record. |

Keep enough history for the initial read and the longest expected outage.
If the snapshot expires, the resume token falls out of the oplog or someone
replaces the collection, stop and reconcile the destination. Start a fresh
baseline with a new checkpoint. Check for records that disappeared during
the gap. A new snapshot alone cannot tell you which records were deleted.

## Limitations and troubleshooting

- Find and aggregate return one bounded result.
- Use a selective filter and the deployment's execution limits to bound aggregation reads.
- JSON-native transform execution is not generally available. Validate the
  source representation and downstream row contract before using SQL transforms.
- Empty discovery: check collection permissions and sample contents.
- Authentication failure: verify `auth_database` as well as the data database.
- Write rejection: check access mode, provider permissions, and object/array
  shape. Destructive operations need an explicit filter and writable access.

See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).
