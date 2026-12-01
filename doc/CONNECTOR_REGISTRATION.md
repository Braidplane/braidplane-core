# Register a connector in a Core distribution

A self-hosted distribution can compile a trusted Go adapter and register it
when the backend starts. Core uses the registration to validate source fields,
resolve credentials, build the adapter and describe its operations to clients.

## Implement a read adapter

Use a stable ID such as `example-co/feed`. Both segments start with a
lowercase ASCII letter. They may contain digits and single internal hyphens.
The complete ID can be up to 96 bytes. Keep it stable after sources and
pipelines use it.

Implement `connector.ReadAdapter` with `TestConnection`, `Read` and `Close`.
Return row maps using the names and scalar types declared in the operation's
columns. The registered path supports full reads with static operation fields
and write-only token credentials. Core rejects sink, incremental and
parameterized queries on this path.

Pass public config and secrets as separate field declarations. Each field has
a key, label, type and required flag. The generic setup accepts strings, safe
JSON integers and booleans. Token fields are strings. An operator controls any
provider endpoint used by the adapter. Use the existing connector transport
policy for provider traffic and never interpret tenant fields as network
destinations or transport overrides. Respect the request context and response
limits while reading. Core checks row and byte limits before returning results.

## Add the registration to the distribution

Implement the optional `backend.ConnectorDistribution` interface on the
distribution given to `backend.Run`. You can embed the existing Community
distribution to keep its policies, credential services and routes.

```go
type distribution struct{ backend.Distribution }

func (distribution) ConnectorRegistrations() []connector.Registration {
    return []connector.Registration{{
        ID:   "example-co/feed",
        Name: "Example feed",
        Config: []connector.Field{
            {Key: "dataset", Label: "Dataset", Type: connector.FieldString, Required: true},
        },
        Token: []connector.Field{
            {Key: "token", Label: "Access token", Type: connector.FieldString, Required: true},
        },
        Operations: []connector.ReadOperation{{
            Key: "list_records", Label: "List records",
            Columns: []connector.Field{
                {Key: "id", Label: "ID", Type: connector.FieldInteger},
            },
        }},
        New: newFeedAdapter,
    }}
}
```

The constructor has signature
`func(context.Context, json.RawMessage, json.RawMessage) (connector.ReadAdapter, error)`.
Core supplies the validated public config and the resolved credential in that
order. Read the credential during setup and keep it inside the adapter. It
does not belong in schema, rows, logs or metrics. Core replaces errors from
the adapter with safe messages when it reports connection and read failures.

Build and start every API and worker role from the same distribution.
Enable the connector using the
[installation connector configuration](../CONFIG.md#connector-enablement).
An API process and a worker both check the selected connector before
dispatch. A worker that lacks the registration rejects a queued request.

## Verify the installation

1. Run `braidplane data-source connectors --output json` using an authorized
   organization credential. Find the new ID and its available token method.
2. Open **Data sources**, select **Add Data Source** and choose the connector.
   Enter the public config and token. Test the connection and save the source.
3. Save a query by choosing its read operation and entering the operation
   fields. In a pipeline, set `operation_type: registered` and reference the
   saved query. Bind it to the saved source in the target environment.
4. Run the pipeline. Independently check the expected rows at the destination.

For generic create and draft test requests, select the adapter with
`connector_id`. Put public values under `config.registered_fields` and
write-only values under `credentials.registered_secrets`. Use the same config
envelope on settings updates and the same credential envelope when rotating
the token. Typed source requests continue to use `type`. For a generic
pipeline data source ref, use `connector_id` as its selector.
A query statement uses `type: registered`, an `operation` key, and a `fields`
object. The running backend validates the values against the registration.

Built-in OAuth adapters still use the existing consent and callback lifecycle.
The registration describes method availability. The provider adapter owns
scopes, account binding, callback configuration and any provider-specific
selection screen.
