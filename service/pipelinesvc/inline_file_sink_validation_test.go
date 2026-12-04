package pipelinesvc

import (
	"testing"

	"github.com/stretchr/testify/require"

	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func TestValidateInlineFileSinkDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, backend, field, message string
		operation, config             map[string]any
	}{
		{"missing path", "ftp", "operation_inline.path", "relative file", map[string]any{"operation": "write"}, nil},
		{"path outside base", "git", "operation_inline.path", "parent traversal", map[string]any{"operation": "write", "path": "../out.csv"}, nil},
		{"Git administration path", "git", "operation_inline.path", "Git administration directories", map[string]any{"operation": "write", "path": "nested/.GiT/config"}, nil},
		{"FTP control character", "ftp", "operation_inline.path", "control characters", map[string]any{"operation": "write", "path": "out\r\n.csv"}, nil},
		{"read operation", "git", "operation_inline.operation", "must be write", map[string]any{"operation": "read", "path": "out.csv"}, nil},
		{"incompatible type", "ftp", "operation_inline.type", "must match", map[string]any{"type": "git", "operation": "write", "path": "out.csv"}, nil},
		{"invalid format", "ftp", "operation_inline.format", "must be auto, csv", map[string]any{"operation": "write", "path": "out.csv", "format": "xml"}, nil},
		{"invalid delimiter", "git", "operation_inline.delimiter", "single valid CSV delimiter", map[string]any{"operation": "write", "path": "out.csv", "delimiter": "||"}, nil},
		{"conflicting path", "git", "config.path", "belongs in sink.operation_inline", map[string]any{"operation": "write", "path": "out.csv"}, map[string]any{"path": "different.csv"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := newCRUDTestService(t, &fakeServicePipelineStore{})
			pipeline := &pipelinespec.Pipeline{
				Metadata: pipelinespec.Metadata{Slug: "export", Name: "Export"},
				Steps: []pipelinespec.Step{
					{Kind: "query", Slug: "source", Query: &pipelinespec.QueryRef{DataSourceSlug: "source", OperationType: "sql", OperationRef: "read"}},
					{Kind: "sink", Slug: "write", Sink: &pipelinespec.SinkSpec{
						Input:          &pipelinespec.StepInput{FromStep: "source"},
						DataSourceSlug: "output", OperationType: tc.backend, OperationInline: tc.operation, Config: tc.config,
						IdempotencyClass: pipelinespec.SinkIdempotencyClassDeduplicatedByLedger,
					}},
				},
			}
			result, err := service.Validate(t.Context(), "acme", "default", "", "export", pipeline)
			require.NoError(t, err)
			require.False(t, result.Valid)
			require.Len(t, result.Diagnostics, 1)
			require.Equal(t, "steps[1].sink."+tc.field, result.Diagnostics[0].Field)
			require.Contains(t, result.Diagnostics[0].Message, tc.message)
		})
	}
}
