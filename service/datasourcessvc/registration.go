package datasourcessvc

import (
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

func (s *service) requireNewConnector(id model.DataSourceType) error {
	switch {
	case id.IsCustom(), id == model.DataSourceTypeHubSpot:
		return s.connectorRegistry.Require(id, connector.MethodToken)
	}
	return s.connectorRegistry.Require(id, "")
}

func storedConnectorMethod(id model.DataSourceType, metadata *repods.CredentialMetadata) string {
	if metadata == nil {
		return connector.StoredMethod(id, "")
	}
	return connector.StoredMethod(id, metadata.Provider)
}

func registeredSchema(id model.DataSourceType, operations []connector.ReadOperation) SchemaResult {
	objects := make([]SchemaObjectAPIObject, 0, len(operations))
	for _, operation := range operations {
		fields := make([]SchemaObjectAPIField, 0, len(operation.Columns))
		for _, column := range operation.Columns {
			fields = append(fields, SchemaObjectAPIField{Name: column.Key, Label: column.Label, Type: string(column.Type)})
		}
		objects = append(objects, SchemaObjectAPIObject{
			Name: operation.Key, Label: operation.Label, Fields: fields,
			Operations: []SchemaObjectAPIOperation{{Name: operation.Key, Label: operation.Label}},
		})
	}
	return Schema[ObjectAPISchemaPayload]{
		SchemaTypeValue: SchemaTypeObjectAPI, Type: id.String(), Payload: ObjectAPISchemaPayload{Objects: objects},
	}
}
