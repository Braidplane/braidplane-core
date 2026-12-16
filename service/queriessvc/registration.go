package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func registeredStatementType(statement []byte) bool {
	var marker struct {
		Type string `json:"type"`
	}
	return json.Unmarshal(statement, &marker) == nil && marker.Type == catalog.OperationTypeRegistered
}

func (s *service) validateSavedConnectorStatement(ctx context.Context, org, source slug.Slug, data json.RawMessage, params []*QueryParameter) error {
	statement, err := ExtractQueryStatement(data)
	if err != nil {
		if s.connectorRegistry == nil {
			return nil
		}
		return ErrInvalidInput.With(err)
	}
	if s.datasourcesSvc == nil {
		return xerror.Unexpected().Detail("data source service is required to validate a saved operation")
	}
	ds, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
	if err != nil {
		return err
	}
	if !ds.Type.IsCustom() {
		if s.connectorRegistry != nil && registeredStatementType(statement) {
			return ErrInvalidInput.Detail("registered operations require a registered connector")
		}
		if err := connector.ValidateBuiltinStatement(ds.Type, statement); err != nil {
			return ErrInvalidInput.With(err)
		}
		return nil
	}
	if s.connectorRegistry == nil {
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
