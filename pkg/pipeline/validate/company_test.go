package validate

import (
	"testing"

	"github.com/stretchr/testify/require"

	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func TestHubSpotActionContract(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"archive_company", "associate_contact_company"} {
		stmt := map[string]any{"type": "hubspot", "object_type": "companies", "operation": op, "rows": "{{input}}"}
		sink := &pipelinespec.SinkSpec{OperationType: "hubspot", DataSourceSlug: "crm", OperationInline: stmt, IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe}
		require.NoError(t, validateSinkOperationContract(sink))
		sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassIdempotentWithKey
		require.Error(t, validateSinkOperationContract(sink))
		sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassUnsafe
		stmt["rows"] = "fixed"
		require.Error(t, validateSinkOperationContract(sink))
		sink.OperationInline = nil
		sink.OperationRef = "archive"
		require.Error(t, validateSinkOperationContract(sink))
	}
}
