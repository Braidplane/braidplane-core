package views

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/runlineage"
)

func TestLineageOutputPrefersRecordedCountsAndFallsBackToRetainedMetadata(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, details, result, vendor, want string }{
		{"empty collection", `{"kind":"documents","document_count":0}`, "", "", "0 documents"},
		{"response without body", `{"kind":"http_response","status_code":204}`, "", "", "HTTP 204"},
		{"empty file", `{"kind":"file_read","row_count":0,"target_path":"input.csv"}`, "", "", "0 rows read"},
		{"unmeasured read", `{"kind":"file_read","target_path":" input.csv "}`, "", "", "Read input.csv"},
		{"binary write", `{"kind":"file_write","written_bytes":512,"target_path":"output.bin"}`, "", "", "512 bytes written"},
		{"unmeasured write", `{"kind":"file_write","target_path":" output.csv "}`, "", "", "Wrote output.csv"},
		{"missing document count", `{"kind":"documents"}`, " documents ", " mongo ", "documents / mongo"},
		{"invalid read count", `{"kind":"file_read","row_count":"bad"}`, "file", "", "file"},
		{"invalid write count", `{"kind":"file_write","written_bytes":"bad"}`, "", "s3", "s3"},
		{"invalid row count", `{"kind":"rows","row_count":"bad"}`, "", "", "Output metadata unavailable"},
		{"unknown discriminator", `{"kind":12}`, "", "", "Output metadata unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			output := &api.PipelineRunStepOutputSnapshot{ResultType: tc.result, VendorType: tc.vendor}
			require.NoError(t, json.Unmarshal([]byte(tc.details), &output.Details))
			var run api.PipelineRunRecord
			run.Timeline.Snapshots = []api.PipelineRunStepSnapshot{{Step: "transfer", Output: output}}
			page := renderRunHistoryWithoutLineage(t, run, "steps")
			require.Contains(t, page, tc.want)
			require.NotContains(t, page, "No step snapshots recorded.")
			require.NotContains(t, page, "0 rows written")
		})
	}
}

func TestLineageBoundaryLinksFailedInputWithoutImplyingStepCompletion(t *testing.T) {
	t.Parallel()
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const href = "/orgs/acme/projects/ops/runs/nightly?lineage_step=publish"
	view := runlineage.View{Available: true, Nodes: []runlineage.Node{
		{Slug: "extract", Status: runlineage.StatusSucceeded, Kind: "query", Downstream: []string{"convert", "audit"}},
		{Slug: "convert", Status: runlineage.StatusSucceeded, Kind: "transform", Upstream: []string{"extract"}, Downstream: []string{"publish"}},
		{Slug: "publish", Status: runlineage.StatusFailed, Boundary: "input", FailureFrom: "convert", Href: href, Kind: "transform", Upstream: []string{"convert"}, Downstream: []string{"notify"}},
		{Slug: "notify", Status: runlineage.StatusPending, Blocked: true, Kind: "custom", Upstream: []string{"publish"}},
		{Slug: "audit", Status: runlineage.StatusRunning, StartedAt: &started, Kind: "query", Upstream: []string{"extract"}},
	}, Edges: []runlineage.Edge{
		{FromSlug: "extract", ToSlug: "convert", Tone: runlineage.StatusSucceeded, Kinds: []string{"step_input"}},
		{FromSlug: "convert", ToSlug: "publish", Tone: runlineage.StatusFailed, Label: "region · Failed input", Kinds: []string{"query_parameter", "step_input"}, InputNames: []string{"region"}, Href: href},
		{FromSlug: "publish", ToSlug: "notify", Tone: runlineage.StatusNotReached, Kinds: []string{"custom_input"}},
		{FromSlug: "extract", ToSlug: "audit", Tone: runlineage.StatusRunning, Dashed: true, Label: "parameter", Kinds: []string{"query_parameter"}},
	}}
	var out strings.Builder
	require.NoError(t, PipelineRunLineageGraph("acme", "ops", "prod", api.PipelineRunRecord{}, view).Render(t.Context(), &out))
	page := out.String()
	require.Contains(t, page, `href="`+href+`" aria-label="region · Failed input. Failed input boundary: convert to publish via parameter and step input (region)"`)
	require.Contains(t, page, `aria-label="Failed input boundary at publish"`)
	require.Contains(t, page, `aria-label="output port at publish"`)
	require.Contains(t, page, "publish to notify via custom input")
	require.Contains(t, page, `stroke-dasharray="6 6"`)
	require.Contains(t, page, "Blocked</span>")
	require.Contains(t, page, "parameter. extract to audit via parameter")
	require.Contains(t, page, "Running</span>")
	require.Equal(t, "Completion: Started; no completion recorded · Run evidence: No persisted snapshot", lineageObservedSummary(view.Nodes[4]))
}

func TestLineageBoundaryDistinguishesUnstartedAndCanceledSteps(t *testing.T) {
	t.Parallel()
	require.Equal(t, "Pending", lineageNodeStatusLabel(runlineage.Node{Status: runlineage.StatusPending}))
	require.Equal(t, "Canceled", lineageNodeStatusLabel(runlineage.Node{Status: runlineage.StatusCanceled}))
}

func TestLineageBoundaryHidesConflictingOperationReferences(t *testing.T) {
	t.Parallel()
	require.Equal(t, "Unavailable", lineagePlannedOperationLabel(runlineage.PlannedEvidence{OperationRef: "export", UsesInline: true}))
	require.Equal(t, "export", lineagePlannedOperationLabel(runlineage.PlannedEvidence{OperationRef: " export "}))
	require.Equal(t, "query", lineagePlannedOperationLabel(runlineage.PlannedEvidence{OperationType: " query "}))
}
