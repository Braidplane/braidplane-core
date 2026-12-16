package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	httpconnector "github.com/Braidplane/braidplane-core/connector/http"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func registeredStatementType(statement []byte) bool {
	var marker struct {
		Type string `json:"type"`
	}
	return json.Unmarshal(statement, &marker) == nil && marker.Type == catalog.OperationTypeRegistered
}

func (s *service) validateSavedConnectorStatement(ctx context.Context, org, source slug.Slug, data json.RawMessage, params []*QueryParameter) error {
	statement, err := ExtractQueryStatement(data)
	if err != nil && s.connectorRegistry != nil {
		return ErrInvalidInput.With(err)
	}
	fields, _ := decodeStatementFields(statement)
	ack := fields["acknowledgement"]
	if s.connectorRegistry == nil && ack == nil {
		return nil
	}
	ds, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
	if err != nil {
		return err
	}
	if ds.Type == model.DataSourceTypeHTTP && ack != nil {
		if err := httpconnector.ValidateAcknowledgement(ack); err != nil {
			return ErrInvalidInput.With(err)
		}
	}
	if s.connectorRegistry == nil {
		return nil
	}
	if !ds.Type.IsCustom() {
		if registeredStatementType(statement) {
			return ErrInvalidInput.Detail("registered operations require a registered connector")
		}
		return nil
	}
	if err := s.connectorRegistry.Require(ds.Type, connector.MethodToken); err != nil {
		return err
	}
	if len(params) != 0 {
		return ErrInvalidInput.Detail("registered operations require fields instead of query parameters")
	}
	return s.connectorRegistry.ValidateStatement(ds.Type, statement)
}
