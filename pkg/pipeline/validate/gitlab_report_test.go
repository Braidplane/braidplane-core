package validate

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGitLabProjectReport(t *testing.T) {
	p, err := Load("report.pipeline.yaml", []byte(`metadata:
  slug: reports
  name: Project reports
steps:
  - kind: query
    slug: issues
    query:
      data_source_ref: selected-project
      operation_type: git
      operation_inline:
        type: git
        operation: project_report
        object_type: issues
        updated_from: "2026-01-01T00:00:00Z"
        updated_before: "2026-01-02T00:00:00Z"
`))
	require.NoError(t, err)
	q := p.Steps[0].Query
	q.OperationInline["object_type"] = "merge_requests"
	require.NoError(t, validateQueryOperationContract(q))
	q.OperationInline["project_id"] = "43"
	require.Error(t, validateQueryOperationContract(q))
	delete(q.OperationInline, "project_id")
	for _, invalid := range []string{"2026-01-01T00:00:00Z", "2026-01-02T00:00:00.0000000001Z", "2026-01-02T00:00:00+01:00"} {
		q.OperationInline["updated_before"] = invalid
		require.Error(t, validateQueryOperationContract(q), invalid)
	}
}
