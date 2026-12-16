package connector

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/connector/param"
	"github.com/Braidplane/braidplane-core/connector/sql/snowflake"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
)

// OperationSupportsRole checks whether the saved operation can run as a source or sink.
func OperationSupportsRole(d catalog.Descriptor, raw json.RawMessage, operation, sql string, sink bool) bool {
	if sink && !d.SupportsPipelineSink || !sink && !d.SupportsPipelineSource {
		return false
	}
	operation = strings.TrimSpace(operation)
	switch d.QueryOperationType {
	case catalog.OperationTypeSnowflake:
		if !sink {
			return !snowflake.IsPipelineMerge(sql)
		}
		return snowflake.SupportsPipelineSinkSQL(sql)
	case catalog.OperationTypeGoogleWorkspace:
		statement, err := googleworkspace.DecodeStatement(raw)
		return err == nil && statement.IsRead() != sink
	case catalog.OperationTypeBigQuery:
		if operation == "" {
			operation = "query"
		}
	case catalog.OperationTypeStripe, catalog.OperationTypeHubSpot, catalog.OperationTypeGit, catalog.OperationTypeFTP, catalog.OperationTypeS3:
		operation = strings.ToLower(operation)
		if operation == "" {
			// The default is a read (HubSpot may infer either list or search).
			return !sink
		}
	case catalog.OperationTypeMongoDB:
		if _, dynamic := param.ExactParamName(operation); dynamic {
			// MongoDB substitutes parameters before decoding its operation.
			return true
		}
		operation = strings.ToLower(operation)
	default:
		// Authored SQL and generic HTTP requests can serve either pipeline role.
		return true
	}
	if sink {
		return slices.Contains(d.Capabilities.WriteOperations, operation)
	}
	return slices.Contains(d.Capabilities.ReadOperations, operation)
}
