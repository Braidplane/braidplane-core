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

func renderRunHistoryWithoutLineage(t *testing.T, run api.PipelineRunRecord, section string) string {
	t.Helper()
	var out strings.Builder
	ctx := WithEntityPageURL(t.Context(), "/?section="+section)
	require.NoError(t, PipelineRunDetailPageContent("acme", "ops", "prod", run, nil, false, "", runlineage.Unavailable("Version no longer retained"), DefaultOrganizationPermissions(), RunCompletionInspection{}).Render(ctx, &out))
	return out.String()
}

func TestRunHistoryShowsCheckpointEventsWithoutSnapshots(t *testing.T) {
	t.Parallel()
	var run api.PipelineRunRecord
	run.Metadata.RunSlug = "nightly"
	html := renderRunHistoryWithoutLineage(t, run, "steps")
	require.Contains(t, html, "No events recorded.")
	require.Contains(t, html, "No step snapshots recorded.")
	require.Contains(t, html, "Version no longer retained")
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct{ event, label, tone, dot string }{
		{"checkpoint_committed", "Checkpoint committed", "success", "success"},
		{"checkpoint_blocked", "Checkpoint blocked", "warning", "warning"},
		{"checkpoint_skipped", "Checkpoint skipped", "ghost", "base-300"},
	} {
		t.Run(tc.event, func(t *testing.T) {
			history := run
			history.Timeline.Events = []api.PipelineRunTimelineEvent{{Type: tc.event, At: start.Add(time.Minute)}, {Type: "checkpoint_observed", At: start}}
			page := renderRunHistoryWithoutLineage(t, history, "steps")
			require.NotContains(t, page, "No events recorded.")
			require.Contains(t, page, "No step snapshots recorded.")
			require.Contains(t, page, `badge-info badge-sm badge-outline">Checkpoint observed`)
			require.Contains(t, page, `badge-`+tc.tone+` badge-sm badge-outline">`+tc.label)
			require.Contains(t, page, `bg-`+tc.dot+`">`)
			require.Less(t, strings.Index(page, "Checkpoint observed"), strings.Index(page, tc.label))
		})
	}
}

func TestRunHistoryPreservesStaleCheckpointReplayReason(t *testing.T) {
	t.Parallel()
	var run api.PipelineRunRecord
	run.Metadata.Incremental.Mode = api.Full
	run.Metadata.Incremental.CheckpointStatus = api.PipelineRunCheckpointStatusNotApplicable
	require.NotContains(t, renderRunHistoryWithoutLineage(t, run, "attempts"), "Incremental diagnostics")
	run.Metadata.Incremental.ReplayBlockedReason = "Checkpoint revision is stale"
	page := renderRunHistoryWithoutLineage(t, run, "attempts")
	require.Contains(t, page, "Replay blocked: Checkpoint revision is stale")
	require.NotContains(t, page, ">not_applicable<")
	for _, tc := range []struct {
		mode   api.PipelineRunMode
		status api.PipelineRunCheckpointStatus
		tone   string
	}{
		{api.Incremental, "committed", "badge-success"},
		{api.Backfill, "skipped", "badge-warning"},
		{api.Incremental, "unchanged", "badge-info"},
		{api.Incremental, "unknown", "badge-ghost"},
	} {
		run.Metadata.Incremental.Mode = tc.mode
		run.Metadata.Incremental.CheckpointStatus = tc.status
		page = renderRunHistoryWithoutLineage(t, run, "attempts")
		require.Contains(t, page, ">"+string(tc.mode)+"</span>")
		require.Regexp(t, `class="[^"]*`+tc.tone+`[^"]*">`+string(tc.status)+`</span>`, page)
	}
}

func TestRunHistoryDistinguishesPartialAPIAttributionFromUnreadableSources(t *testing.T) {
	t.Parallel()
	var run api.PipelineRunRecord
	require.NoError(t, json.Unmarshal([]byte(`{"type":"api","summary":"Nightly import","entrypoint":"api","actor_type":"api_key","request_id":"req-import","trace_id":"trace-import","parameter_keys":["region","day"]}`), &run.Metadata.Source))
	page := renderRunHistoryWithoutLineage(t, run, "overview")
	for _, label := range []string{"Nightly import via api", ">api_key<", "Request req-import / Trace trace-import", "region, day"} {
		require.Contains(t, page, label)
	}
	for _, source := range []string{
		`{"type":42}`,
		`{"type":"future"}`,
		`{"type":"api","request_id":42}`,
		`{"type":"manual","actor_type":42}`,
		`{"type":"completion","actor_type":42}`,
		`{"type":"schedule","actor_type":42}`,
		`{"type":"webhook","actor_type":42}`,
	} {
		require.NoError(t, json.Unmarshal([]byte(source), &run.Metadata.Source))
		page = renderRunHistoryWithoutLineage(t, run, "overview")
		require.Contains(t, page, "Source unavailable", source)
		require.Contains(t, page, "Actor unavailable", source)
		require.Contains(t, page, "No request context", source)
		require.NotContains(t, page, "req-import")
	}
}

func TestRunHistorySelectionKeepsPipelineScopeAndHandlesMissingProject(t *testing.T) {
	t.Parallel()
	require.Equal(t, "/orgs/acme/projects/ops/runs?environment_slug=prod&pipeline_slug=export&run_slug=nightly", runSelectionHrefWithFilters("acme", "ops", "prod", "nightly", "", "", "", "export", "", ""))
	require.Equal(t, "/organizations/acme/projects", runSelectionHrefWithFilters("acme", " ", "prod", "nightly", "", "", "", "export", "", ""))
	require.Equal(t, "/orgs/acme/projects/ops/runs", runSelectionHrefWithFilters("acme", "ops", "", "", "", "", "", "", "", ""))
	require.Equal(t, "/orgs/acme/projects/ops/runs/nightly", buildEnvironmentRunDetailHref("acme", "ops", "", "nightly"))
}

func TestRunHistoryLabelsSinkLocationsOnlyForRecordedSinkSteps(t *testing.T) {
	t.Parallel()
	sink := api.PipelineStepKind("sink")
	for _, tc := range []struct{ result, vendor, label string }{
		{"workspace_file", "", "File ID"},
		{"file", "git", "Repository path"},
		{"git", "google_workspace", "File ID"},
	} {
		output := &api.PipelineRunStepOutputSnapshot{ResultType: tc.result, VendorType: tc.vendor}
		require.NoError(t, json.Unmarshal([]byte(`{"kind":"file_write","target_path":"reports/summary"}`), &output.Details))
		snapshot := &api.PipelineRunStepSnapshot{Step: "deliver", Output: output}
		require.False(t, runSinkOutputView(snapshot).Visible)
		snapshot.Kind = &sink
		var out strings.Builder
		require.NoError(t, PipelineRunSinkOutputPanel(runSinkOutputView(snapshot)).Render(t.Context(), &out))
		require.Contains(t, out.String(), tc.label)
		require.Contains(t, out.String(), "reports/summary")
	}
}
