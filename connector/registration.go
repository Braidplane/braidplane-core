package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const maxRegisteredPayloadBytes = 32 * 1024

var (
	ErrConnectorUnavailable = xerror.New(xerror.KindInvalidInput, "CONNECTOR_UNAVAILABLE", "connector is unavailable")
	errRegisteredDelegation = xerror.ExecutionUnavailable().Detail("registered connectors require native execution authority")
	errRegisteredConnection = xerror.ValidationFailed().WithPublicDetail("The connector could not open or test the connection. Check its configuration and credentials.")
	errRegisteredRead       = xerror.Unexpected().WithPublicDetail("The connector could not complete the read.")
	registeredFieldKey      = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
)

type FieldType string

const (
	FieldString  FieldType = "string"
	FieldInteger FieldType = "integer"
	FieldBoolean FieldType = "boolean"
)

// Field describes a scalar value in the generic setup or operation editor.
type Field struct {
	Key      string    `json:"key"`
	Label    string    `json:"label"`
	Type     FieldType `json:"type"`
	Required bool      `json:"required"`
}

// ReadOperation describes one stateless, full read returning rows.
type ReadOperation struct {
	Key     string  `json:"key"`
	Label   string  `json:"label"`
	Fields  []Field `json:"fields"`
	Columns []Field `json:"columns"`
}

// ReadAdapter is the contract for a trusted, compiled read-only adapter.
type ReadAdapter interface {
	TestConnection(context.Context) error
	Read(context.Context, string, json.RawMessage, types.ExecutionLimits) ([]map[string]any, error)
	Close() error
}

// Registration describes one connector supplied by a distribution. New receives
// validated public fields and a separate resolved, tenant-scoped credential.
type Registration struct {
	ID         model.DataSourceType
	Name       string
	Config     []Field
	Token      []Field
	Operations []ReadOperation
	New        func(context.Context, json.RawMessage, json.RawMessage) (ReadAdapter, error)
}

type AvailabilityCode string

const (
	Available        AvailabilityCode = "available"
	OperatorDisabled AvailabilityCode = "operator_disabled"
	MissingSetup     AvailabilityCode = "missing_operator_setup"
	Unsupported      AvailabilityCode = "unsupported"
)

const (
	MethodCredentials = "credentials"
	MethodToken       = "token"
	MethodOAuth       = "oauth"
)

type Availability struct {
	Code   AvailabilityCode `json:"code"`
	Reason string           `json:"reason,omitempty"`
	Action string           `json:"action,omitempty"`
}

type ConnectionMethod struct {
	ID           string       `json:"id"`
	Name         string       `json:"name"`
	Availability Availability `json:"availability"`
	Secrets      []Field      `json:"secrets,omitempty"`
}

type Descriptor struct {
	ID           model.DataSourceType `json:"id"`
	Name         string               `json:"name"`
	Availability Availability         `json:"availability"`
	Methods      []ConnectionMethod   `json:"methods"`
	Config       []Field              `json:"config,omitempty"`
	Operations   []ReadOperation      `json:"operations,omitempty"`
	Capability   catalog.Descriptor   `json:"-"`
}

// Registry holds the immutable connector configuration for one backend process.
type Registry struct {
	descriptors   map[model.DataSourceType]Descriptor
	registrations map[model.DataSourceType]Registration
}

var defaultEnabledConnectors = []model.DataSourceType{
	model.DataSourceTypePostgres, model.DataSourceTypeMySQL, model.DataSourceTypeBigQuery,
	model.DataSourceTypeHTTP, model.DataSourceTypeMongoDB, model.DataSourceTypeHubSpot,
	model.DataSourceTypeFTP, model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab,
	model.DataSourceTypeS3, model.DataSourceTypeSnowflake, model.DataSourceTypeGoogleWorkspace, model.DataSourceTypeStripe,
}

// NewRegistry defaults to the bundled connectors when enabled is nil. An
// explicit list replaces that default, including when it is empty.
func NewRegistry(enabled []string, methods map[model.DataSourceType][]ConnectionMethod, registrations ...Registration) (*Registry, error) {
	registry := &Registry{
		descriptors:   make(map[model.DataSourceType]Descriptor),
		registrations: make(map[model.DataSourceType]Registration, len(registrations)),
	}
	selected := make(map[model.DataSourceType]bool, len(enabled))
	for _, capability := range catalog.AllDescriptors() {
		id := capability.Type
		choices := slices.Clone(methods[id])
		if definition, ok := connectorDefinitionFor(id); ok && len(definition.methods) > 0 {
			for i := range choices {
				for _, declared := range definition.methods {
					if choices[i].ID == declared.ID {
						choices[i].Name = declared.Name
						choices[i].Secrets = slices.Clone(declared.Secrets)
					}
				}
			}
		}
		if len(choices) == 0 {
			choices = []ConnectionMethod{{ID: MethodCredentials, Name: "Use my credentials", Availability: Availability{Code: Available}}}
		}
		capability.Capabilities = capability.Capabilities.Clone()
		registry.descriptors[id] = Descriptor{ID: id, Name: id.String(), Methods: choices, Capability: capability}
		selected[id] = enabled == nil && slices.Contains(defaultEnabledConnectors, id)
	}
	for _, registration := range registrations {
		if _, exists := registry.descriptors[registration.ID]; exists {
			return nil, xerror.Wrapf("duplicate connector ID %q", registration.ID)
		}
		if err := registration.validate(); err != nil {
			return nil, err
		}
		registration.Config = slices.Clone(registration.Config)
		registration.Token = slices.Clone(registration.Token)
		registration.Operations = cloneReadOperations(registration.Operations)
		registry.registrations[registration.ID] = registration
		registry.descriptors[registration.ID] = registration.descriptor()
	}
	for _, id := range enabled {
		kind := model.DataSourceType(id)
		if _, exists := registry.descriptors[kind]; !exists {
			return nil, xerror.Wrapf("unknown enabled connector %q", id)
		}
		if selected[kind] {
			return nil, xerror.Wrapf("duplicate enabled connector %q", id)
		}
		selected[kind] = true
	}
	for id, descriptor := range registry.descriptors {
		descriptor.Availability = availabilityFor(selected[id], descriptor.Methods)
		registry.descriptors[id] = descriptor
	}
	return registry, nil
}

func availabilityFor(enabled bool, methods []ConnectionMethod) Availability {
	if !enabled {
		return Availability{Code: OperatorDisabled, Reason: "The operator disabled this connector.", Action: "Ask the operator to enable it."}
	}
	for _, method := range methods {
		if method.Availability.Code == Available {
			return Availability{Code: Available}
		}
	}
	return Availability{Code: MissingSetup, Reason: "No connection method is available.", Action: "Ask the operator to configure a connection method."}
}

func (r *Registry) Availability(id model.DataSourceType, method string) Availability {
	if r == nil && id.IsADataSourceType() && id != model.DataSourceTypeUnknown {
		return Availability{Code: Available}
	}
	if r != nil {
		if descriptor, ok := r.descriptors[id]; ok {
			if method == "" || descriptor.Availability.Code == OperatorDisabled {
				return descriptor.Availability
			}
			for _, candidate := range descriptor.Methods {
				if method == candidate.ID {
					return candidate.Availability
				}
			}
		}
	}
	return Availability{Code: Unsupported, Reason: "This build does not support this connector or connection method.", Action: "Ask the operator about connector support."}
}

func (r *Registry) Require(id model.DataSourceType, method string) error {
	availability := r.Availability(id, method)
	if availability.Code == Available {
		return nil
	}
	return ErrConnectorUnavailable.WithPublicDetail(availability.Reason + " " + availability.Action)
}

// StoredMethod derives connection availability from public credential metadata.
// HTTP callback configuration applies to interactive consent. Stored grants can make requests without it.
func StoredMethod(id model.DataSourceType, provider string) string {
	switch {
	case id.IsCustom():
		return MethodToken
	case id == model.DataSourceTypeHubSpot:
		if provider == "hubspot" {
			return MethodOAuth
		}
		return MethodToken
	case provider != "" && (id == model.DataSourceTypeBigQuery || id == model.DataSourceTypeGoogleWorkspace || id == model.DataSourceTypeStripe):
		return MethodOAuth
	default:
		return ""
	}
}

// RequireRuntime also checks the method using Core's existing runtime credential
// shape. Older queued requests already carry the same shape.
func (r *Registry) RequireRuntime(id model.DataSourceType, credentials []byte) error {
	switch {
	case id.IsCustom():
		return r.Require(id, MethodToken)
	case id == model.DataSourceTypeHubSpot:
		var payload struct {
			AccessToken string `json:"access_token"`
		}
		if json.Unmarshal(credentials, &payload) == nil && payload.AccessToken != "" {
			return r.Require(id, MethodOAuth)
		}
		return r.Require(id, MethodToken)
	default:
		return r.Require(id, "")
	}
}

func (r *Registry) Descriptors() []Descriptor {
	if r == nil {
		return nil
	}
	descriptors := make([]Descriptor, 0, len(r.descriptors))
	for _, value := range r.descriptors {
		value.Config = slices.Clone(value.Config)
		value.Operations = cloneReadOperations(value.Operations)
		value.Methods = slices.Clone(value.Methods)
		for i := range value.Methods {
			value.Methods[i].Secrets = slices.Clone(value.Methods[i].Secrets)
			if value.Availability.Code == OperatorDisabled {
				value.Methods[i].Availability = value.Availability
			}
		}
		value.Capability.Capabilities = value.Capability.Capabilities.Clone()
		value.Capability.SupportedSinkReplayStrategies = slices.Clone(value.Capability.SupportedSinkReplayStrategies)
		value.Capability.IncrementalSourceCheckpointKinds = slices.Clone(value.Capability.IncrementalSourceCheckpointKinds)
		value.Capability.ProofMetadata.Operations = slices.Clone(value.Capability.ProofMetadata.Operations)
		descriptors = append(descriptors, value)
	}
	slices.SortFunc(descriptors, func(a, b Descriptor) int { return strings.Compare(string(a.ID), string(b.ID)) })
	return descriptors
}

func (r *Registry) registration(id model.DataSourceType) (Registration, bool) {
	if r == nil {
		return Registration{}, false
	}
	registration, ok := r.registrations[id]
	return registration, ok
}

func (r *Registry) Operations(id model.DataSourceType) []ReadOperation {
	registration, _ := r.registration(id)
	return cloneReadOperations(registration.Operations)
}

func (r *Registry) Capability(id model.DataSourceType) (catalog.Descriptor, bool) {
	if !id.IsCustom() {
		return catalog.DescriptorFor(id)
	}
	registration, ok := r.registration(id)
	if !ok {
		return catalog.Descriptor{}, false
	}
	return registration.descriptor().Capability, true
}

func (r *Registry) ValidateConfig(id model.DataSourceType, config []byte) error {
	registration, ok := r.registration(id)
	if !ok {
		return r.Require(id, MethodToken)
	}
	return validateRegisteredPayload(config, registration.Config)
}

func (r *Registry) ValidateCredentials(id model.DataSourceType, credentials []byte) error {
	registration, ok := r.registration(id)
	if !ok {
		return r.Require(id, MethodToken)
	}
	return validateRegisteredPayload(credentials, registration.Token)
}

func (r *Registry) ValidateStatement(id model.DataSourceType, statement []byte) error {
	registration, ok := r.registration(id)
	if !ok {
		return r.Require(id, MethodToken)
	}
	_, err := registration.statement(statement)
	return err
}

func (r *Registry) Factory(base NewConnectorFunc) NewConnectorFunc {
	return func(ctx context.Context, id model.DataSourceType, config, credentials []byte) (Connector, error) {
		if err := r.RequireRuntime(id, credentials); err != nil {
			return nil, err
		}
		if !id.IsCustom() {
			return base(ctx, id, config, credentials)
		}
		if providercall.HasCheck(ctx) {
			return nil, errRegisteredDelegation
		}
		if err := r.ValidateConfig(id, config); err != nil {
			return nil, err
		}
		if err := r.ValidateCredentials(id, credentials); err != nil {
			return nil, err
		}
		registration, _ := r.registration(id)
		adapter, err := registration.New(ctx, bytes.Clone(config), bytes.Clone(credentials))
		if err != nil || adapter == nil {
			return nil, errRegisteredConnection
		}
		return registeredConnector{adapter: adapter, registration: registration}, nil
	}
}

func (r Registration) descriptor() Descriptor {
	keys := make([]string, len(r.Operations))
	for i, operation := range r.Operations {
		keys[i] = operation.Key
	}
	return Descriptor{
		ID: r.ID, Name: r.Name, Config: r.Config, Operations: r.Operations,
		Methods: []ConnectionMethod{{ID: MethodToken, Name: "Access token", Availability: Availability{Code: Available}, Secrets: r.Token}},
		Capability: catalog.Descriptor{
			Type: r.ID, QueryOperationType: catalog.OperationTypeRegistered, SchemaFamily: catalog.SchemaFamilyObjectAPI,
			SupportLevel: catalog.SupportLevelPreview, SupportsPipelineSource: true, ForcedReadOnly: true,
			Capabilities: model.ConnectorCapabilityDetails{
				ReadOperations: keys, SourcePayloads: []model.ContractRepresentation{model.ContractRepresentationRows},
				Authentication: model.ConnectorAuthenticationSupport{Modes: []string{MethodToken}},
			},
		},
	}
}

func (r Registration) validate() error {
	if !r.ID.IsCustom() {
		return xerror.Wrapf("invalid registered connector ID %q", r.ID)
	}
	if !validRegisteredLabel(r.Name) || r.New == nil || len(r.Token) == 0 || len(r.Operations) == 0 || len(r.Operations) > 32 {
		return xerror.Wrapf("incomplete registration for connector %q", r.ID)
	}
	if err := validateFieldDefinitions(append(slices.Clone(r.Config), r.Token...)); err != nil {
		return xerror.Wrapf("connector %q config and credentials: %w", r.ID, err)
	}
	for _, field := range r.Token {
		if field.Type != FieldString {
			return xerror.Wrapf("connector %q token fields must be strings", r.ID)
		}
	}
	operations := make(map[string]bool, len(r.Operations))
	for _, operation := range r.Operations {
		if !registeredFieldKey.MatchString(operation.Key) || operations[operation.Key] || !validRegisteredLabel(operation.Label) || len(operation.Columns) == 0 {
			return xerror.Wrapf("invalid or duplicate read operation for connector %q", r.ID)
		}
		operations[operation.Key] = true
		if err := validateFieldDefinitions(operation.Fields); err != nil {
			return xerror.Wrapf("connector %q operation fields: %w", r.ID, err)
		}
		if err := validateFieldDefinitions(operation.Columns); err != nil {
			return xerror.Wrapf("connector %q operation columns: %w", r.ID, err)
		}
	}
	return nil
}

func validateFieldDefinitions(fields []Field) error {
	if len(fields) > 32 {
		return xerror.Wrapf("at most 32 fields are allowed")
	}
	keys := make(map[string]bool, len(fields))
	for _, field := range fields {
		if !registeredFieldKey.MatchString(field.Key) || keys[field.Key] || !validRegisteredLabel(field.Label) {
			return xerror.Wrapf("invalid or duplicate field")
		}
		switch field.Type {
		case FieldString, FieldInteger, FieldBoolean:
		default:
			return xerror.Wrapf("unsupported field type")
		}
		keys[field.Key] = true
	}
	return nil
}

func validRegisteredLabel(label string) bool { return len(label) > 0 && len(label) <= 100 }

func cloneReadOperations(operations []ReadOperation) []ReadOperation {
	cloned := slices.Clone(operations)
	for i := range cloned {
		cloned[i].Fields = slices.Clone(cloned[i].Fields)
		cloned[i].Columns = slices.Clone(cloned[i].Columns)
	}
	return cloned
}

func validateRegisteredPayload(raw []byte, fields []Field) error {
	var payload map[string]json.RawMessage
	if len(raw) > maxRegisteredPayloadBytes || json.Unmarshal(raw, &payload) != nil || payload == nil {
		return xerror.ValidationFailed().Detail("registered fields must be a JSON object within the size limit")
	}
	for _, field := range fields {
		value, ok := payload[field.Key]
		if !ok && !field.Required {
			continue
		}
		if !ok || !validRegisteredFieldValue(field, value) {
			return xerror.ValidationFailed().Detailf("invalid or missing field %s", field.Key)
		}
		delete(payload, field.Key)
	}
	if len(payload) > 0 {
		return xerror.ValidationFailed().Detail("registered fields contain an unknown key")
	}
	return nil
}

func validRegisteredFieldValue(field Field, value []byte) bool {
	if bytes.Equal(value, []byte("null")) {
		return false
	}
	switch field.Type {
	case FieldString:
		var s string
		return json.Unmarshal(value, &s) == nil && (!field.Required || s != "")
	case FieldInteger:
		var n int64
		return json.Unmarshal(value, &n) == nil && n >= -(1<<53)+1 && n <= (1<<53)-1
	case FieldBoolean:
		var b bool
		return json.Unmarshal(value, &b) == nil
	default:
		return false
	}
}

type registeredStatement struct {
	Type      string          `json:"type"`
	Operation string          `json:"operation"`
	Fields    json.RawMessage `json:"fields"`
}

func (r Registration) statement(raw []byte) (registeredStatement, error) {
	var statement registeredStatement
	if len(raw) > maxRegisteredPayloadBytes || !json.Valid(raw) {
		return statement, xerror.ValidationFailed().Detail("invalid registered operation")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&statement); err != nil || statement.Type != catalog.OperationTypeRegistered {
		return statement, xerror.ValidationFailed().Detail("invalid registered operation")
	}
	for _, operation := range r.Operations {
		if operation.Key == statement.Operation {
			return statement, validateRegisteredPayload(statement.Fields, operation.Fields)
		}
	}
	return statement, xerror.ValidationFailed().Detail("operation is unsupported by this connector")
}

type registeredConnector struct {
	adapter      ReadAdapter
	registration Registration
}

func (c registeredConnector) TestConnection(ctx context.Context) error {
	if c.adapter.TestConnection(ctx) != nil {
		return errRegisteredConnection
	}
	return ctx.Err()
}

func (c registeredConnector) Close() error {
	if c.adapter.Close() != nil {
		return errRegisteredConnection
	}
	return nil
}

func (c registeredConnector) Execute(ctx context.Context, raw json.RawMessage, params map[string]types.TypedParam, limits ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	if providercall.HasCheck(ctx) {
		return nil, errRegisteredDelegation
	}
	statement, err := c.registration.statement(raw)
	if err != nil {
		return nil, err
	}
	if len(params) != 0 {
		return nil, xerror.ValidationFailed().Detail("registered operations require values in the fields object")
	}
	bounds := types.ResolveExecutionLimits(limits...)
	bounds.ReadOnly = true
	started := time.Now()
	rows, err := c.adapter.Read(ctx, statement.Operation, statement.Fields, bounds)
	if err != nil {
		return nil, errRegisteredRead
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if bounds.MaxResultRows > 0 && len(rows) > bounds.MaxResultRows {
		return nil, errRegisteredRead.WithPublicDetail("The connector read exceeded the configured row limit.")
	}
	var columns []string
	for _, operation := range c.registration.Operations {
		if operation.Key == statement.Operation {
			for _, field := range operation.Columns {
				columns = append(columns, field.Key)
			}
			break
		}
	}
	output := result.NewObjectRowsResult(c.registration.ID.String(), &result.ObjectRowsResult{
		ObjectType: statement.Operation, Operation: statement.Operation, Rows: rows, ColumnNames: columns, RowCount: len(rows),
	}, time.Since(started).Milliseconds(), nil)
	if err := output.CheckResponseSize(bounds.MaxResponseBytes); err != nil {
		if xerror.Is(err, xerror.ExecutionResponseSizeExceeded()) {
			return nil, err
		}
		return nil, errRegisteredRead
	}
	return output, nil
}
