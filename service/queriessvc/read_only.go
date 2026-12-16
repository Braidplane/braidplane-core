package queriessvc

import (
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

// enforceReadOnlyDirectExecution blocks direct connector dispatch when a read-only data source
// receives a statement that is mutating or cannot be classified as read-only.
func enforceReadOnlyDirectExecution(
	ds *datasourcessvc.DataSource,
	dsSlug slug.Slug,
	statementJSON json.RawMessage,
) error {
	if ds == nil {
		return nil
	}
	if !ds.ReadOnly {
		return ds.CheckWriteGrant()
	}

	if reason := connector.DirectOperationReadOnlyRejection(ds.Type, statementJSON); reason == "" {
		return nil
	} else {
		return datasourcessvc.ErrDataSourceReadOnly.Detailf(
			"data source %s is read-only: %s",
			dsSlug,
			reason,
		)
	}
}

// DirectOperationIsReadOnly reports whether the connector recognizes a safe read.
func DirectOperationIsReadOnly(dsType model.DataSourceType, statementJSON json.RawMessage) bool {
	return connector.DirectOperationIsReadOnly(dsType, statementJSON)
}
