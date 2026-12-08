package http

import (
	"encoding/json"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (s *server) WithConnectorRegistry(registry *connector.Registry) *Server {
	s.connectorRegistry = registry
	return s
}

func (s *server) ListConnectorDescriptors(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	return c.JSON(s.listConnectorDescriptors())
}

type connectorDescriptorsResponse struct {
	Connectors []api.ConnectorDescriptor `json:"connectors"`
}

func (s *server) listConnectorDescriptors() connectorDescriptorsResponse {
	descriptors := s.connectorRegistry.Descriptors()
	connectors := make([]api.ConnectorDescriptor, 0, len(descriptors))
	for _, descriptor := range descriptors {
		connectors = append(connectors, connectorDescriptorToAPI(descriptor))
	}
	return connectorDescriptorsResponse{Connectors: connectors}
}

func connectorDescriptorToAPI(descriptor connector.Descriptor) api.ConnectorDescriptor {
	capability := descriptor.Capability
	maturity := capability.Maturity()
	converted := api.ConnectorDescriptor{
		Id: descriptor.ID.String(), Name: descriptor.Name, Availability: connectorAvailabilityToAPI(descriptor.Availability),
		Config: connectorFieldsToAPI(descriptor.Config), Methods: make([]api.ConnectorMethod, 0, len(descriptor.Methods)),
		OperationType: capability.QueryOperationType, SchemaFamily: string(capability.SchemaFamily),
		SupportsPipelineSource: capability.SupportsPipelineSource, SupportsPipelineSink: capability.SupportsPipelineSink,
		ForcedReadOnly: capability.ForcedReadOnly,
		Maturity: &api.ConnectorMaturity{
			Qualification: maturity.Qualification,
			Limitations:   maturity.Limitations, SourcePagination: maturity.SourcePagination, ProviderModes: maturity.ProviderModes,
			SinkLimitation:  maturity.SinkLimitation,
			CredentialModes: maturity.CredentialModes,
		},
	}
	if maturity.Level != "" {
		converted.Maturity.Level = new(api.ConnectorMaturityLevel(maturity.Level))
	}
	for _, workflow := range maturity.SourceWorkflows {
		converted.Maturity.SourceWorkflows = append(converted.Maturity.SourceWorkflows, api.ConnectorSourceWorkflowMaturity{
			Name: workflow.Name, Level: api.ConnectorMaturityLevel(workflow.Level), ObjectType: workflow.ObjectType, Limitation: workflow.Limitation,
		})
	}
	for _, method := range descriptor.Methods {
		converted.Methods = append(converted.Methods, api.ConnectorMethod{
			Id: method.ID, Name: method.Name, Availability: connectorAvailabilityToAPI(method.Availability), Secrets: connectorFieldsToAPI(method.Secrets),
		})
	}
	if len(descriptor.Operations) > 0 {
		operations := make([]api.ConnectorReadOperation, 0, len(descriptor.Operations))
		for _, operation := range descriptor.Operations {
			operations = append(operations, api.ConnectorReadOperation{
				Key: operation.Key, Label: operation.Label, Fields: connectorFieldsToAPI(operation.Fields), Columns: connectorFieldsToAPI(operation.Columns),
			})
		}
		converted.Operations = &operations
	}
	return converted
}

func connectorFieldsToAPI(fields []connector.Field) *[]api.ConnectorField {
	if len(fields) == 0 {
		return nil
	}
	values := make([]api.ConnectorField, 0, len(fields))
	for _, field := range fields {
		values = append(values, api.ConnectorField{Key: field.Key, Label: field.Label, Type: api.ConnectorFieldType(field.Type), Required: field.Required})
	}
	return &values
}

func connectorAvailabilityToAPI(value connector.Availability) api.ConnectorAvailability {
	response := api.ConnectorAvailability{Code: api.ConnectorAvailabilityCode(value.Code)}
	if value.Reason != "" {
		response.Reason = &value.Reason
	}
	if value.Action != "" {
		response.Action = &value.Action
	}
	return response
}

func decodeRegisteredConnectorID(value string) (model.DataSourceType, error) {
	id := model.DataSourceType(value)
	if !id.IsCustom() {
		return "", xerror.ValidationFailed().Detail("invalid registered connector ID")
	}
	return id, nil
}

func registeredDataSourceRequest(body []byte) (bool, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil || fields == nil {
		return false, apierror.InvalidRequestBody()
	}
	_, generic := fields["connector_id"]
	if _, typed := fields["type"]; generic && typed {
		return false, apierror.ValidationFailed("Select a data source with either connector_id or type.")
	}
	return generic, nil
}

func registeredFieldObject(raw []byte, key string) (json.RawMessage, error) {
	var envelope map[string]json.RawMessage
	if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 {
		return nil, xerror.ValidationFailed().Detail("invalid registered connector payload")
	}
	var fields map[string]json.RawMessage
	value := envelope[key]
	if json.Unmarshal(value, &fields) != nil || fields == nil {
		return nil, xerror.ValidationFailed().Detail("registered connector payload requires a fields object")
	}
	return value, nil
}
