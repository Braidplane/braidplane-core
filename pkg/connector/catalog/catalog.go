package catalog

import "github.com/Braidplane/braidplane-core/pkg/model"

type SchemaFamily string

type SinkPayloadBinding string

const S3ResourceScopePolicyID = "s3/relative-key/v1"

const (
	SinkPayloadBindingEncoded   SinkPayloadBinding = "encoded"
	SinkPayloadBindingRowObject SinkPayloadBinding = "row_object"
)

type SinkResultKind string

const (
	SinkResultKindHTTP       SinkResultKind = "http"
	SinkResultKindObjectRows SinkResultKind = "object_rows"
)

type SinkResultCapability struct {
	Kind      SinkResultKind
	Operation string
}

// SinkReplayStrategy is the connector-level replay mechanism a sink operation
// may declare. Individual saved operations still select one strategy in the
// pipeline spec; this catalog list prevents UI and documentation from implying
// provider support that the adapter does not have.
//
//go:generate -command enumer go tool -modfile=../../../tools/go.mod enumer
//go:generate enumer -type=SinkReplayStrategy -json -text -linecomment -output=sink_replay_strategy_enumer.go
type SinkReplayStrategy int

const (
	SinkReplayStrategyUnknown              SinkReplayStrategy = iota // unknown
	SinkReplayStrategyNaturallyIdempotent                            // naturally_idempotent
	SinkReplayStrategyIdempotentWithKey                              // idempotent_with_key
	SinkReplayStrategyDeduplicatedByLedger                           // deduplicated_by_ledger
	SinkReplayStrategyUnsafe                                         // unsafe
)

const (
	SchemaFamilyUnknown     SchemaFamily = "unknown"
	SchemaFamilySQL         SchemaFamily = "sql"
	SchemaFamilySpreadsheet SchemaFamily = "spreadsheet"
	SchemaFamilyHTTP        SchemaFamily = "http"
	SchemaFamilyDocument    SchemaFamily = "document"
	SchemaFamilyFile        SchemaFamily = "file"
	SchemaFamilyObjectAPI   SchemaFamily = "object_api"
	SchemaFamilyObjectStore SchemaFamily = "object_store"
)

const (
	OperationTypeSQL             = "sql"
	OperationTypeBigQuery        = "bigquery"
	OperationTypeGoogleWorkspace = "google_workspace"
	OperationTypeHTTP            = "http"
	OperationTypeFTP             = "ftp"
	OperationTypeGit             = "git"
	OperationTypeMongoDB         = "mongodb"
	OperationTypeStripe          = "stripe"
	OperationTypeHubSpot         = "hubspot"
	OperationTypeS3              = "s3"
	OperationTypeSnowflake       = "snowflake"
	OperationTypeRegistered      = "registered"
)

// ProofMetadataCapability declares fresh selected-resource support separately
// from pipeline execution and cached schema assistance.
type ProofMetadataCapability struct {
	SourceClaimSuffix string
	SinkClaimSuffix   string
	Operations        []string
	UnsupportedReason string
}

type Descriptor struct {
	Capabilities                     model.ConnectorCapabilityDetails
	publicMaturity                   model.ConnectorMaturity
	ProofMetadata                    ProofMetadataCapability
	Type                             model.DataSourceType
	SchemaFamily                     SchemaFamily
	QueryOperationType               string
	SinkBackend                      model.SinkBackend
	SupportsPipelineSource           bool
	SupportsPipelineSink             bool
	SupportedSinkReplayStrategies    []SinkReplayStrategy
	SinkPayloadBinding               SinkPayloadBinding
	SinkResult                       SinkResultCapability
	IncrementalSourceCheckpointKinds []model.IncrementalCheckpointKind
	ForcedReadOnly                   bool
}

// ResourceScopeCapability advertises confinement separately from ordinary
// execution. An unsupported mapping must never be treated as a fixed target.
type ResourceScopeCapability struct {
	PolicyID          string
	Representations   []model.ContractRepresentation
	FixedFields       []string
	DynamicSelectors  []string
	ExecutionValues   []string
	UnsupportedReason string
}

func (d Descriptor) ResourceScopeCapability() ResourceScopeCapability {
	if d.Type != model.DataSourceTypeS3 {
		return ResourceScopeCapability{UnsupportedReason: "connector has no validated resource scope policy"}
	}
	return ResourceScopeCapability{
		PolicyID:         S3ResourceScopePolicyID,
		Representations:  []model.ContractRepresentation{model.ContractRepresentationRows},
		FixedFields:      []string{"endpoint", "region", "bucket", "prefix", "force_path_style", "operation", "format", "delimiter", "has_header", "overwrite"},
		DynamicSelectors: []string{"key"},
		ExecutionValues:  []string{"content", "content_type", "metadata"},
	}
}

var descriptors = []Descriptor{
	{
		Type: model.DataSourceTypeGoogleWorkspace,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations:  []string{"spreadsheet.read", "file.list", "file.read", "document.read", "document.export", "presentation.read", "presentation.export"},
			WriteOperations: []string{"spreadsheet.update", "file.create", "file.update", "document.create", "document.update", "presentation.create", "presentation.update"},
			LoadModes:       []string{"range_update", "file_create", "file_update", "blank_document_create", "text_replace"},
			SourcePayloads:  []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Exact Sheets rectangle; ordered columns and matching rows. Native text replacement serializes structured input."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "Drive JSON file create/update or native text content; no arbitrary document conversion."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "Drive CSV file create/update or native text content."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Drive file create/update only; native text replacement rejects binary input."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"page_token"}, Scope: "Drive file listing/discovery only", Limitation: "One bounded page per list operation; schema inventory contains at most 100 files. The file_version cursor skips unchanged row reads for one selected file. No row-level change feed.", Throttling: "Writes have one provider attempt; quota/transport failures after dispatch can be ambiguous."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"oauth2_selected_files"}, Renewal: "Managed backend OAuth refresh; Google Testing-mode grants expire after seven days.", Recovery: "Explicit reconnect/consent and Picker authorization for existing files; folder consent excludes existing children."},
			Limitations:    []string{"No append/resize, template copying, layout edits or sharing administration. Native creates/text replacements require unsafe replay; inspect remote state before repeating."},
		},
		publicMaturity: model.ConnectorMaturity{
			Level:         model.ConnectorMaturityPreview,
			Qualification: "Historical selected-file OAuth acceptance covers Sheets and Drive reads and writes plus bounded Docs and Slides operations. Current tagged qualification is unverified.",
		},
		ProofMetadata:                    ProofMetadataCapability{Operations: []string{"google_workspace.worksheet_metadata", "google_workspace.file_metadata"}, SourceClaimSuffix: "/source/selected_resource", SinkClaimSuffix: "/destination/selected_resource"},
		SchemaFamily:                     SchemaFamilyFile,
		QueryOperationType:               OperationTypeGoogleWorkspace,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{model.IncrementalCheckpointKindCursor},
		SinkBackend:                      model.SinkBackendHTTP,
		SupportsPipelineSource:           true,
		SupportsPipelineSink:             true,
		SupportedSinkReplayStrategies:    []SinkReplayStrategy{SinkReplayStrategyNaturallyIdempotent, SinkReplayStrategyUnsafe},
		SinkPayloadBinding:               SinkPayloadBindingEncoded,
		SinkResult:                       SinkResultCapability{Kind: SinkResultKindObjectRows, Operation: "update"},
	},
	{
		Type: model.DataSourceTypePostgres,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"authored_sql"}, WriteOperations: []string{"authored_sql"}, LoadModes: []string{"authored_sql"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Authored SQL must reference the input relation or bindings."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Object/array becomes input rows; scalars use explicit input binding."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Header-based rows; values are strings. Malformed CSV uses explicit input binding."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Explicit input binding only; no automatic binary/table load."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "One bounded query result; watermark filtering is authored SQL, not page traversal or CDC.", Throttling: "Execution deadline/concurrency limits; no automatic SQL retry."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"password"}, Renewal: "Static encrypted credentials; no automatic credential renewal.", Recovery: "Customer rotates credentials/grants and retests. Hosted private access requires an operator-pinned endpoint."},
			Limitations:    []string{"Insert/update/upsert semantics come from authored SQL and database permissions; no generic load-mode helper. Deletes, schema changes and late updates require an explicit workflow."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:          ProofMetadataCapability{Operations: []string{"postgres.table_metadata"}, SourceClaimSuffix: "/source/selected_resource", SinkClaimSuffix: "/destination/selected_resource"},
		SchemaFamily:           SchemaFamilySQL,
		QueryOperationType:     OperationTypeSQL,
		SinkBackend:            model.SinkBackendDB,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeMySQL,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"authored_sql"}, WriteOperations: []string{"authored_sql"}, LoadModes: []string{"authored_sql"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Authored SQL must reference the input relation or bindings."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Object/array becomes input rows; scalars use explicit input binding."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Header-based rows; values are strings. Malformed CSV uses explicit input binding."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Explicit input binding only; no automatic binary/table load."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "One bounded query result; watermark filtering is authored SQL, not page traversal or CDC.", Throttling: "Execution deadline/concurrency limits; no automatic SQL retry."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"password"}, Renewal: "Static encrypted credentials; no automatic credential renewal.", Recovery: "Customer rotates credentials/grants and retests; OAuth/OIDC and RDS IAM are unavailable."},
			Limitations:    []string{"Insert/update/upsert semantics come from authored SQL and database permissions; no generic load-mode helper. Deletes, schema changes and late updates require an explicit workflow."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:          ProofMetadataCapability{Operations: []string{"mysql.table_metadata"}, SourceClaimSuffix: "/source/selected_resource", SinkClaimSuffix: "/destination/selected_resource"},
		SchemaFamily:           SchemaFamilySQL,
		QueryOperationType:     OperationTypeSQL,
		SinkBackend:            model.SinkBackendDB,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeBigQuery,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"query"}, WriteOperations: []string{"insert_rows"}, LoadModes: []string{"append"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Append through insert_rows; target table must exist."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Only objects/arrays that normalize to rows."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Only CSV that normalizes to header-based rows."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"page_token"}, Scope: "internal query-result traversal", Limitation: "Bounded by shared result limits; no public continuation/resumable result contract.", Throttling: "Provider requests and job polling are bounded by the execution deadline; no unlimited retry."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"oauth2", "service_account"}, Renewal: "Managed OAuth refresh or service-account access-token exchange; Testing-mode OAuth grants expire after seven days.", Recovery: "Reconnect expired/revoked OAuth grants; customer rotates service-account credentials and repairs IAM/billing."},
			Limitations:    []string{"No merge/upsert, bulk load, DDL helper or WIF. Watermarks require an authored predicate; no CDC."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:          ProofMetadataCapability{Operations: []string{"bigquery.table_metadata"}, SinkClaimSuffix: "/destination/append_capability"},
		SchemaFamily:           SchemaFamilySQL,
		QueryOperationType:     OperationTypeBigQuery,
		SinkBackend:            model.SinkBackendDB,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyIdempotentWithKey,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		SinkPayloadBinding: SinkPayloadBindingRowObject,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeSnowflake,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"authored_sql"}, WriteOperations: []string{"INSERT", "MERGE"}, LoadModes: []string{"append", "merge"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "INSERT from input or an ALL BY NAME merge on a unique text key with complete text rows."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Objects/arrays normalized into the SQL input relation."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Header-based rows normalized into the SQL input relation."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "No public pagination or resumable partial results; bounded SQL result only.", Throttling: "Execution deadline/concurrency limits; investigate uncertain writes before replay."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"password", "workload_identity"}, Renewal: "Customer WIF tokens renew for each physical session, including sessions opened during long operations; passwords are static.", Recovery: "WIF needs saved-connection binding, operator identity infrastructure and customer-admin grants. Repair/reverify the binding; no password fallback or unsaved-draft WIF test."},
			Limitations:    []string{"No COPY INTO, staged load, general merge clauses, DDL helper, OAuth or key-pair JWT. Watermarks require authored SQL; no CDC."},
		},
		publicMaturity: model.ConnectorMaturity{
			Level:         model.ConnectorMaturityPreview,
			Qualification: "Historical workload identity acceptance covers source and sink use, credential renewal and revocation. Current tagged qualification for workload identity and password is unverified.",
		},
		ProofMetadata:          ProofMetadataCapability{UnsupportedReason: "SDK session, OCSP and telemetry traffic and warehouse-backed metadata queries lack an admitted bounded no-cost observation."},
		SchemaFamily:           SchemaFamilySQL,
		QueryOperationType:     OperationTypeSnowflake,
		SinkBackend:            model.SinkBackendDB,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeHTTP,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"request"}, WriteOperations: []string{"request"}, LoadModes: []string{"provider_defined_request"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationJSON, model.ContractRepresentationCSV, model.ContractRepresentationFile, model.ContractRepresentationMultipartForm},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Explicit body input binding; provider defines request semantics."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeNative, Limitation: "Explicit body input binding."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw body with the matching content type."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes with the matching content type."},
				{Representation: model.ContractRepresentationMultipartForm, Mode: model.ConnectorPayloadModeNative, Limitation: "Generated multipart boundary; URL-encoded forms accept scalar fields only."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"cursor", "page_number", "next_link"}, Scope: "GET traversal and read-only POST searches", Limitation: "POST search pagination is Beta. Use a fixed path and one top-level JSON cursor field. No POST search retries or redirects. GET next links use JSON, not Link headers. No short-page termination or async polling.", Throttling: "Bounded Retry-After/read retries; write retries require explicit idempotency evidence and configured policy."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"none", "secret_headers", "api_key", "bearer", "basic", "oauth2_authorization_code", "oauth2_client_credentials"}, Renewal: "Supported OAuth grants refresh/exchange tokens; unattended authorization-code use requires a refresh token. Static secrets have no automatic renewal.", Recovery: "Customer owns provider app, endpoints/scopes and static rotation; reconnect revoked grants. Credentialed redirects stay on the same origin."},
			Limitations:    []string{"Method/read-only policy still applies. Customer defines API version, object mappings, append/upsert/delete semantics and recovery; generic HTTP is not a maintained native provider integration."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:          ProofMetadataCapability{UnsupportedReason: "Generic requests and whole OpenAPI documents do not establish selected-resource metadata semantics."},
		SchemaFamily:           SchemaFamilyHTTP,
		QueryOperationType:     OperationTypeHTTP,
		SinkBackend:            model.SinkBackendHTTP,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyIdempotentWithKey,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindCursor,
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeMongoDB,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"find", "aggregate", "count_documents", "collection_changes"}, WriteOperations: []string{"insert_one", "update_one", "update_many", "delete_one", "delete_many", "upsert_many"}, LoadModes: []string{"insert", "update", "delete", "upsert"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationJSON},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Explicit document/filter/update binding; match the operation's object/array shape."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Explicit structured binding; match the operation's object/array shape."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Contextual input is a string; no implicit CSV-to-document load."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeBindingFallback, Limitation: "Contextual input binding only; no native binary/document load."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "Driver batches are internal. Use collection_changes for a snapshot and change events from one replica-set collection.", Throttling: "Execution deadline/row/byte limits; driver batching does not guarantee resumability."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"password"}, Renewal: "Static encrypted database credentials; no automatic credential renewal.", Recovery: "Customer rotates credentials and repairs database roles; retest access."},
			Limitations:    []string{"Find/aggregate pipeline output is a JSON document array; count/write results are metadata. Keyed upserts are Beta. Ordinary pipeline sinks can upsert up to 500 flat documents by string _id. No replacement or delegated upsert. Watermark filters are authored. Collection changes are Beta. Updates carry a change description and deletes carry the key."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview, Qualification: "Keyed upserts are Beta. After a partial write or lost reply, pause competing writes while you check each key and until any fresh batch finishes. A fresh batch can overwrite later edits."},
		ProofMetadata:          ProofMetadataCapability{Operations: []string{"mongodb.collection_metadata"}, SourceClaimSuffix: "/source/selected_resource", SinkClaimSuffix: "/destination/selected_resource"},
		SchemaFamily:           SchemaFamilyDocument,
		QueryOperationType:     OperationTypeMongoDB,
		SinkBackend:            model.SinkBackendMongo,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark, model.IncrementalCheckpointKindCursor,
		},
	},
	{
		Type: model.DataSourceTypeStripe,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"list", "invoice_changes"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"starting_after"}, Scope: "one list page or a bounded invoice creation or event window", Limitation: "Each read returns one page by default. Set max_pages and both creation bounds to finish a fixed invoice window in one read.", Throttling: "A rate-limited read fails without an automatic retry. Retry the same read after backing off."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"oauth2", "restricted_api_key"}, Renewal: "The credential service refreshes the OAuth grant. Restricted keys require manual rotation.", Recovery: "Reconnect the Stripe account or replace its restricted key, then retest in the same mode."},
			Limitations:    []string{"Read customers, subscriptions, invoices and PaymentIntents. Invoice creation watermarks require an explicit bounded backfill. In a time_series, use after_run_slug to continue after a successful run or recovery. Inline invoice_changes needs Events and Invoices read access. It returns current rows and confirmed draft deletions within 30 days. Use a seeded event_created watermark with whole-second overlap to resume. Older event gaps require reconciliation."},
		},
		publicMaturity: model.ConnectorMaturity{
			Level:         model.ConnectorMaturityPreview,
			Qualification: "Invoice sync to PostgreSQL passed with a synthetic restricted key. Stripe account access with restricted keys or OAuth remains unverified.",
			ProviderModes: []string{"test", "live"},
			SourceWorkflows: []model.ConnectorSourceWorkflow{{
				Name:       "Stripe invoice sync to PostgreSQL",
				Level:      model.ConnectorMaturityPreview,
				ObjectType: "invoices",
				Limitation: "Creation windows miss changes to older invoices. Reconcile event windows by ID and handle deleted rows separately.",
			}},
		},
		ProofMetadata:          ProofMetadataCapability{UnsupportedReason: "The schema describes the fixed revenue row projection."},
		SchemaFamily:           SchemaFamilyObjectAPI,
		QueryOperationType:     OperationTypeStripe,
		SupportsPipelineSource: true,
		ForcedReadOnly:         true,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeHubSpot,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"list", "search", "list_archived", "company_changes"}, WriteOperations: []string{"upsert", "associate_contact_company", "archive_company"}, LoadModes: []string{"keyed_upsert", "associate", "archive"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeNative, Limitation: "Keyed upserts require idempotent_with_key. Inline company actions require one row and unsafe replay."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Only objects/arrays that normalize to mapped rows."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeRowNormalized, Limitation: "Only CSV that normalizes to mapped rows."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"cursor"}, Scope: "list, list_archived and search after cursor. Inline company_changes reads all pages in [modified_from, modified_before), up to 100 pages and 10,000 active companies.", Limitation: "Only inline company_changes supports a modification watermark. Overlap can catch late indexing within the lookback. No CDC or archived rows in search.", Throttling: "Bounded read retries and keyed-upsert retry policy; long retry windows fail within the deadline."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"oauth2", "private_app_token"}, Renewal: "Managed OAuth refresh; static private-app tokens require customer rotation. Refresh does not add scopes.", Recovery: "Reconnect/reinstall revoked grants or request new scopes explicitly; no fallback from failed OAuth to a static token."},
			Limitations:    []string{"API 2026-03; contacts, companies, deals and discovered custom objects only. Custom objects need account entitlement/scopes. No generic create/delete sink."},
		},
		publicMaturity:         model.ConnectorMaturity{Level: model.ConnectorMaturityPreview, Qualification: "Company links, archives and archive reads are Beta. Archive scans show current records, not deletion history. Check the contact’s companies or the recycle bin before starting a new run after an uncertain reply."},
		ProofMetadata:          ProofMetadataCapability{Operations: []string{"hubspot.contact_metadata"}, SourceClaimSuffix: "/source/live_identity"},
		SchemaFamily:           SchemaFamilyObjectAPI,
		QueryOperationType:     OperationTypeHubSpot,
		SinkBackend:            model.SinkBackendHTTP,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyIdempotentWithKey, SinkReplayStrategyUnsafe,
		},
		SinkPayloadBinding: SinkPayloadBindingRowObject,
		SinkResult: SinkResultCapability{
			Kind:      SinkResultKindObjectRows,
			Operation: "upsert",
		},
		ForcedReadOnly: false,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{
			model.IncrementalCheckpointKindCursor, model.IncrementalCheckpointKindWatermark,
		},
	},
	{
		Type: model.DataSourceTypeFTP,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"read"}, WriteOperations: []string{"write"}, LoadModes: []string{"file_write"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV/JSON/XLSX output; explicit worksheet/range for XLSX."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "JSON or row-compatible spreadsheet input."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV output only; no implicit JSON/XLSX conversion."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes require format:file."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "Full-file reads only; no incremental checkpoint.", Throttling: "Execution byte/time limits; investigate ambiguous writes before replay."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"password"}, Renewal: "Static FTP credentials; no automatic renewal.", Recovery: "Customer rotates credentials and verifies file state after ambiguous writes."},
			Limitations:    []string{"Uses explicit FTPS. Plaintext FTP requires an explicit local development policy. Implicit FTPS and SFTP are unavailable.", "XLSX writes create workbook output without formula evaluation or preservation of existing workbook artifacts."},
		},
		publicMaturity: model.ConnectorMaturity{
			Level:         model.ConnectorMaturityPreview,
			Qualification: "Password recovery and file transfers passed on a local explicit FTPS server. External servers remain unverified.",
		},
		ProofMetadata:          ProofMetadataCapability{UnsupportedReason: "Current introspection lists and samples files; no admitted selected-file metadata operation exists."},
		SchemaFamily:           SchemaFamilyFile,
		QueryOperationType:     OperationTypeFTP,
		SinkBackend:            model.SinkBackendFTP,
		SupportsPipelineSource: true,
		SupportsPipelineSink:   true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
	},
	{
		Type: model.DataSourceTypeGit,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"read"}, WriteOperations: []string{"write"}, LoadModes: []string{"commit_file"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV/JSON/XLSX file content."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "JSON or row-compatible spreadsheet input."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV output only; no implicit JSON/XLSX conversion."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes require format:file."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "The Beta branch_tip cursor skips one CSV or JSON read when the saved branch is unchanged. No file history or issue extraction.", Throttling: "Clone/file/byte/time bounds; no provider API pagination or universal retry guarantee."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"https", "ssh"}, Renewal: "Manual HTTPS/SSH credentials; customer owns rotation and SSH host trust.", Recovery: "Replace expired credentials or repair repository/branch permissions; HTTPS redirects are rejected."},
			Limitations:    []string{"Writes create repository commits/pushes, not provider objects. XLSX is file-backed with no formula evaluation or existing-workbook preservation."},
		},
		publicMaturity:                   model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:                    ProofMetadataCapability{UnsupportedReason: "Repository clone/list/sample operations have no bounded selected-resource metadata observation."},
		SchemaFamily:                     SchemaFamilyFile,
		QueryOperationType:               OperationTypeGit,
		SinkBackend:                      model.SinkBackendGit,
		SupportsPipelineSource:           true,
		SupportsPipelineSink:             true,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{model.IncrementalCheckpointKindCursor},
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
	},
	{
		Type: model.DataSourceTypeGithub,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"read"}, WriteOperations: []string{"write"}, LoadModes: []string{"commit_file"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV/JSON/XLSX file content."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "JSON or row-compatible spreadsheet input."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV output only; no implicit JSON/XLSX conversion."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes require format:file."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{}, Scope: "unsupported", Limitation: "The Beta branch_tip cursor skips unchanged branch reads for one CSV or JSON file. No issue or PR extraction.", Throttling: "Clone/file/byte/time bounds; installation/token acquisition is not data pagination."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"github_app"}, Renewal: "Organization GitHub App installation tokens are resolved through the managed connection.", Recovery: "Repair installation/repository access; manual HTTPS/SSH credentials belong to Generic Git."},
			Limitations:    []string{"Write access depends on installation permissions and branch rules. File-backed XLSX has no formula evaluation or existing-workbook preservation."},
		},
		publicMaturity:                   model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:                    ProofMetadataCapability{UnsupportedReason: "Repository clone/list/sample operations have no bounded selected-resource metadata observation."},
		SchemaFamily:                     SchemaFamilyFile,
		QueryOperationType:               OperationTypeGit,
		SinkBackend:                      model.SinkBackendGit,
		SupportsPipelineSource:           true,
		SupportsPipelineSink:             true,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{model.IncrementalCheckpointKindCursor},
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
	},
	{
		Type: model.DataSourceTypeGitlab,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"read", "project_report"}, WriteOperations: []string{"write"}, LoadModes: []string{"commit_file"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV/JSON/XLSX file content."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "JSON or row-compatible spreadsheet input."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV output only; no implicit JSON/XLSX conversion."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes require format:file."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"page_number"}, Scope: "internal GitLab project reports", Limitation: "The Beta branch_tip cursor skips unchanged CSV or JSON files. Beta project reports require a standing grant or delegated pipeline run and a read-only OAuth source without a base path. Offset pages can shift during edits. No report checkpoints.", Throttling: "Up to 10 pages and 1,000 rows. Retry the full report after a rate limit."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"oauth2"}, Renewal: "Organization GitLab OAuth grant uses the managed credential lifecycle.", Recovery: "Reconnect revoked/expired grants and recheck project access. Manual project tokens/SSH belong to Generic Git."},
			Limitations:    []string{"Write access depends on grant permissions and branch rules. File-backed XLSX has no formula evaluation or existing-workbook preservation."},
		},
		publicMaturity:                   model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:                    ProofMetadataCapability{UnsupportedReason: "Repository clone/list/sample operations have no bounded selected-resource metadata observation."},
		SchemaFamily:                     SchemaFamilyFile,
		QueryOperationType:               OperationTypeGit,
		SinkBackend:                      model.SinkBackendGit,
		SupportsPipelineSource:           true,
		SupportsPipelineSink:             true,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{model.IncrementalCheckpointKindCursor},
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
	},
	{
		Type: model.DataSourceTypeS3,
		Capabilities: model.ConnectorCapabilityDetails{
			ReadOperations: []string{"read", "version_changes"}, WriteOperations: []string{"write"}, LoadModes: []string{"object_put"},
			SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows, model.ContractRepresentationFile},
			SinkPayloads: []model.ConnectorSinkPayloadSupport{
				{Representation: model.ContractRepresentationRows, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV/JSON/XLSX object content."},
				{Representation: model.ContractRepresentationJSON, Mode: model.ConnectorPayloadModeSerialized, Limitation: "JSON or row-compatible spreadsheet input."},
				{Representation: model.ContractRepresentationCSV, Mode: model.ConnectorPayloadModeSerialized, Limitation: "CSV output only; no implicit JSON/XLSX conversion."},
				{Representation: model.ContractRepresentationFile, Mode: model.ConnectorPayloadModeNative, Limitation: "Raw bytes require format:file."},
			},
			Pagination:     model.ConnectorPaginationSupport{Methods: []string{"continuation_token"}, Scope: "introspection listings and version_changes inventory", Limitation: "Use a versions cursor with inline version_changes for one versioned prefix. Ordinary reads fetch a single object in full.", Throttling: "Provider/client retry policy remains within runtime byte/time limits; verify uncertain puts before replay."},
			Authentication: model.ConnectorAuthenticationSupport{Modes: []string{"access_key", "access_key_session_token"}, Renewal: "Static access key with optional session token; no automatic AssumeRole, STS/OIDC or default credential chain.", Recovery: "Customer rotates keys/session credentials, repairs bucket policy and verifies object state before replay."},
			Limitations:    []string{"Buffered create-if-absent requires AWS S3 conditional PutObject on a general-purpose bucket. Custom endpoints support buffered overwrite only; no record merge or multipart-form input. XLSX has no formula evaluation or existing-workbook preservation. No CDC."},
		},
		publicMaturity:                   model.ConnectorMaturity{Level: model.ConnectorMaturityPreview},
		ProofMetadata:                    ProofMetadataCapability{Operations: []string{"s3.object_metadata"}, SourceClaimSuffix: "/source/selected_resource", SinkClaimSuffix: "/destination/selected_resource"},
		SchemaFamily:                     SchemaFamilyObjectStore,
		QueryOperationType:               OperationTypeS3,
		IncrementalSourceCheckpointKinds: []model.IncrementalCheckpointKind{model.IncrementalCheckpointKindCursor},
		SinkBackend:                      model.SinkBackendS3,
		SupportsPipelineSource:           true,
		SupportsPipelineSink:             true,
		SupportedSinkReplayStrategies: []SinkReplayStrategy{
			SinkReplayStrategyNaturallyIdempotent,
			SinkReplayStrategyDeduplicatedByLedger,
			SinkReplayStrategyUnsafe,
		},
	},
}

func AllDescriptors() []Descriptor {
	return append([]Descriptor(nil), descriptors...)
}

func DescriptorFor(dsType model.DataSourceType) (Descriptor, bool) {
	for _, descriptor := range descriptors {
		if descriptor.Type == dsType {
			return descriptor, true
		}
	}

	return Descriptor{}, false
}

// SupportsSinkReplayStrategy reports whether a sink connector permits the
// declared replay mechanism. Unknown and source-only connectors are rejected
// so callers cannot dispatch a side effect with an unverified contract.
func SupportsSinkReplayStrategy(dsType model.DataSourceType, strategy SinkReplayStrategy) bool {
	descriptor, found := DescriptorFor(dsType)
	if !found || !descriptor.SupportsPipelineSink {
		return false
	}

	for _, supported := range descriptor.SupportedSinkReplayStrategies {
		if supported == strategy {
			return true
		}
	}

	return false
}

func IsSupportedQueryOperationType(operationType string) bool {
	if operationType == OperationTypeRegistered {
		return true
	}
	for _, descriptor := range descriptors {
		if descriptor.QueryOperationType == operationType {
			return true
		}
	}

	return false
}

func SinkBackendForOperationType(operationType string) (model.SinkBackend, bool) {
	for _, descriptor := range descriptors {
		if descriptor.QueryOperationType == operationType &&
			descriptor.SupportsPipelineSink &&
			descriptor.SinkBackend != model.SinkBackendUnknown {
			return descriptor.SinkBackend, true
		}
	}

	return model.SinkBackendUnknown, false
}

// SinkPayloadBindingForOperationType returns the public input shape expected by
// a sink connector. Connectors default to the encoded binding unless their
// catalog descriptor explicitly declares row-object input.
func SinkPayloadBindingForOperationType(operationType string) SinkPayloadBinding {
	for _, descriptor := range descriptors {
		if descriptor.QueryOperationType == operationType &&
			descriptor.SinkPayloadBinding != "" {
			return descriptor.SinkPayloadBinding
		}
	}

	return SinkPayloadBindingEncoded
}

// SinkResultForOperationType returns the result contract expected after sink
// dispatch. HTTP is the default for connectors without an explicit result shape.
func SinkResultForOperationType(operationType string) SinkResultCapability {
	for _, descriptor := range descriptors {
		if descriptor.QueryOperationType == operationType && descriptor.SinkResult.Kind != "" {
			return descriptor.SinkResult
		}
	}

	return SinkResultCapability{Kind: SinkResultKindHTTP}
}

func SupportsIncrementalSourceCheckpointKind(
	operationType string,
	kind model.IncrementalCheckpointKind,
) bool {
	for _, descriptor := range descriptors {
		if descriptor.QueryOperationType != operationType || !descriptor.SupportsPipelineSource {
			continue
		}
		for _, supportedKind := range descriptor.IncrementalSourceCheckpointKinds {
			if supportedKind == kind {
				return true
			}
		}
	}

	return false
}
