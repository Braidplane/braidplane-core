package datasourcessvc

import (
	"encoding/json"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

func (s *service) connectionTimeoutConfig(current *repods.DataSource, seconds int) ([]byte, error) {
	var field string
	switch current.Type {
	case model.DataSourceTypePostgres, model.DataSourceTypeMySQL, model.DataSourceTypeMongoDB, model.DataSourceTypeFTP:
		field = "connect_timeout"
	case model.DataSourceTypeBigQuery, model.DataSourceTypeHTTP, model.DataSourceTypeHubSpot, model.DataSourceTypeS3:
		field = "timeout_seconds"
	default:
		return nil, ErrDelegatedDataSourceUpdateUnsupported
	}
	if err := s.connectorRegistry.Require(current.Type, storedConnectorMethod(current.Type, current.Credential)); err != nil {
		return nil, err
	}
	if seconds < 0 || seconds > 300 {
		return nil, ErrInvalidInput.WithPublicDetail("Set the timeout from 1 to 300 seconds, or use 0 for the connector default.")
	}
	var saved map[string]json.RawMessage
	if err := json.Unmarshal(current.Config, &saved); err != nil || saved == nil {
		return nil, ErrInvalidInput
	}

	if seconds == 0 {
		delete(saved, field)
	} else {
		saved[field] = json.RawMessage(strconv.Itoa(seconds))
	}
	encoded, err := json.Marshal(saved)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return encoded, nil
}
