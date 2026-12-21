package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/cli/apiclient"
)

func runExecutionFixture(t *testing.T, server, command string) (string, error) {
	t.Helper()
	return runExecutionWithToken(t, server, command, "xto_pat_fixture")
}

func runExecutionWithToken(t *testing.T, server, command, token string) (string, error) {
	t.Helper()
	t.Setenv("BRAIDPLANE_PROJECT", "etl")
	t.Setenv("BRAIDPLANE_ENVIRONMENT", "dev")
	t.Setenv("BRAIDPLANE_SERVER_URL", server+"/api")
	t.Setenv("BRAIDPLANE_ORG", "acme")
	t.Setenv("BRAIDPLANE_API_KEY", "")
	t.Setenv("BRAIDPLANE_PAT", token)
	var out, stderr bytes.Buffer
	err := runWithRuntime(append([]string{"braidplane"}, strings.Fields(command)...), &out, &stderr, cliRuntime{configPath: filepath.Join(t.TempDir(), "config.toml")})
	return out.String(), err
}

const (
	executionTriggerArgs = " --name Nightly --pipeline orders --enabled --type webhook --version-policy latest_deployed"
	executionBootstrap   = "pipeline bootstrap orders --request-slug seed --seeds-json "
	executionDelivery    = "pipeline trigger delivery list --trigger nightly"
	executionFire        = "pipeline trigger fire list nightly"
)

func TestPipelineExecutionResponseFailures(t *testing.T) {
	payloadCommands := []string{
		"pipeline deployment list", "pipeline deployment get orders", "pipeline deployment preview orders --spec-hash abc --resolution-inputs {}",
		"pipeline validation list", "pipeline validation get first", "pipeline validation revalidate orders",
		"pipeline drift list", "pipeline drift get first",
		"notification delivery list first", "alert delivery list --notification first", "alert policy source-metadata",
		executionFire, executionDelivery, "pipeline trigger delivery get first --trigger nightly", "pipeline trigger delivery replay first --trigger nightly",
		"pipeline version compile orders " + strings.Repeat("a", 64), "pipeline creation list", "pipeline creation get first", "pipeline creation retry first",
		"pipeline recency get orders", "pipeline capabilities", "pipeline execution status orders",
		"pipeline run recover first", "pipeline run completion first", "pipeline run completion first --connected", "pipeline run progress first",
		"pipeline version plan orders " + strings.Repeat("a", 64),
	}
	// Other commands use different success statuses or perform follow-up requests.
	otherCommands := []string{
		"pipeline draft refresh-proposal orders", "pipeline create --from-query read-orders --data-source warehouse",
		"pipeline draft get orders", "pipeline draft discard orders", "pipeline draft publish orders",
		"pipeline apply", "pipeline list", "pipeline get orders", "pipeline version list orders", "pipeline version get orders abc",
		"pipeline run list orders", "pipeline run get first", "pipeline run retry-attempts first", "pipeline run start orders",
		"pipeline execution pause orders --expected-revision 1",
		"pipeline trigger list", "pipeline trigger get nightly", "pipeline trigger create" + executionTriggerArgs,
		"pipeline trigger update nightly" + executionTriggerArgs, "pipeline trigger delete nightly", "pipeline trigger webhook-secret rotate nightly",
		executionBootstrap + `{"read":{"value":1}} --input-json {"id":5}`,
		"pipeline deploy orders --spec-hash abc", "pipeline recency set orders --expected-revision 1 --maximum-age-seconds 300",
	}
	for index, command := range append(payloadCommands, otherCommands...) {
		t.Run(command, func(t *testing.T) {
			t.Run("unauthenticated", func(t *testing.T) {
				out, err := runExecutionWithToken(t, "http://127.0.0.1:1", command, "")
				require.ErrorContains(t, err, "missing CLI")
				require.Empty(t, out)
			})
			for _, tc := range []struct {
				name, content, body, want string
				status                    int
			}{
				{"denied", "application/json", `{"error":{"message":"fixture refused"}}`, "fixture refused", 403},
				{"missing", "text/plain", "no payload", "missing", 200},
				{"malformed", "application/json", "{", "unexpected end", 200},
			} {
				if index >= len(payloadCommands) && tc.status == 200 {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					var requests []string
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						requests = append(requests, r.URL.Path)
						w.Header().Set("Content-Type", tc.content)
						w.WriteHeader(tc.status)
						_, _ = io.WriteString(w, tc.body)
					}))
					out, err := runExecutionFixture(t, server.URL, command)
					server.Close()
					require.Len(t, requests, 1)
					require.Empty(t, out)
					require.ErrorContains(t, err, tc.want)
				})
			}
		})
	}
}

func TestPipelineExecutionInvalidArguments(t *testing.T) {
	for _, tc := range []struct{ command, want string }{
		{"pipeline creation list --direction up", "direction"},
		{"pipeline create --from-query invalid! --data-source warehouse", "slug"},
		{"pipeline trigger create" + executionTriggerArgs + " --webhook-input-mapping /" + strings.Repeat("x", 501) + "=key", "500"},
		{"pipeline trigger create" + executionTriggerArgs + " --webhook-input-mapping /id=invalid!", "key"},
		{"pipeline trigger create --name Test --pipeline orders --enabled --version-policy pinned --pinned-version-hash abc --cron bad --timezone UTC --misfire-policy ignore", "misfire-policy"},
		{"pipeline recency get invalid!", "slug"},
		{"pipeline recency set invalid! --expected-revision 1 --maximum-age-seconds 1", "slug"},
		{"pipeline execution status invalid!", "slug"},
		{"pipeline list --limit=-1", "limit"},
		{"pipeline list --direction up", "direction"},
		{"pipeline run list orders --limit=-1", "limit"},
		{"pipeline run list orders --mode dry", "mode"},
		{"pipeline run list orders --status done", "status"},
		{"pipeline run list orders --sort-by id", "sort-by"},
		{"pipeline run list orders --order up", "order"},
		{"pipeline run list orders --direction back", "direction"},
		{"pipeline run start orders --backfill-json {}", "source_windows"},
		{"pipeline run start orders --backfill-json []", "cannot unmarshal array"},
		{"pipeline run start orders --input-json null", "JSON object"},
		{executionBootstrap + "{}", "source seeds"},
		{executionBootstrap + "[]", "cannot unmarshal array"},
		{executionBootstrap + `{"a":1} --input-json []`, "JSON object"},
		{"pipeline deploy orders --spec-hash abc --resolution-inputs []", "resolution inputs"},
		{"pipeline deployment preview orders --spec-hash abc --resolution-inputs null", "resolution inputs"},
		{"pipeline deployment list --direction sideways", "direction"},
		{"pipeline version list orders --limit 101", "limit"},
		{"pipeline creation list --limit 101", "limit"},
		{"pipeline validation list --limit 101", "limit"},
		{"pipeline drift list --limit=-1", "limit"},
		{"pipeline drift list --status pending", "status"},
		{"pipeline drift list --severity low", "severity"},
		{"notification delivery list first --limit 101", "limit"},
		{"notification delivery list first --order down", "order"},
		{"notification delivery list first --sort-by id", "sort-by"},
		{"notification delivery list first --direction up", "direction"},
		{"alert delivery list --notification first --limit-per-notification=-1", "limit-per-notification"},
		{"alert policy source-metadata --scope user", "scope"},
		{"alert policy source-metadata --source-kind invalid-value", "source-kind"},
		{"alert policy source-metadata --source-action invalid-value", "source-action"},
		{executionFire + " --direction up", "direction"},
		{executionFire + " --limit 101", "limit"},
		{executionDelivery + " --direction up", "direction"},
		{executionDelivery + " --limit 101", "limit"},
		{"pipeline trigger list --limit 101", "limit"},
		{"pipeline trigger update nightly" + executionTriggerArgs + " --preflight-lead-time 1m", "schedule"},
		{"pipeline trigger create" + executionTriggerArgs + " --pinned-version-hash abc", "latest_deployed"},
		{"pipeline trigger create" + executionTriggerArgs + " --retry-max-attempts 0", "retry-max-attempts"},
		{"pipeline trigger create" + executionTriggerArgs + " --retry-max-delay-seconds=-1", "retry delay"},
		{"pipeline trigger create" + executionTriggerArgs + " --retry-failure-kind platform --retry-failure-kind platform", "more than once"},
		{"pipeline trigger create --name Test --pipeline orders --enabled --version-policy latest_deployed", "schedule triggers require"},
		{"pipeline execution pause orders --expected-revision=-1", "expected revision"},
		{"pipeline recency set orders --expected-revision 0 --maximum-age-seconds 0", "maximum age"},
		{"pipeline run progress first --after-event=-1", "after-event"},
		{"pipeline run watch first --timeout-seconds=-1", "timeout"},
	} {
		t.Run(tc.command[:min(len(tc.command), 100)], func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("invalid arguments reached API") }))
			defer server.Close()
			out, err := runExecutionFixture(t, server.URL, tc.command)
			require.Empty(t, out)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestPipelineExecutionRecordedEvidence(t *testing.T) {
	var run api.PipelineRunRecord
	require.NoError(t, json.Unmarshal([]byte(`{
"metadata":{"incremental":{"backfill_series_slug":"series","backfill_chunk_index":1,"backfill_chunk_count":3}},
"timeline":{"structural_checks":[{"evidence":{"rows":12,"batch_scope":"observed"}}]},
"artifact_handoff":{"state":"accepted","child_run_slug":"child","selected_deployment_revision":7,"artifact_delivery":{"receipt_id":"00000000-0000-4000-8000-000000000001","producer_deployment_revision":4,"confirmed_at":"2026-01-02T00:00:00Z","expires_at":"2026-01-03T00:00:00Z"}},
"composition":{"status":"available","template_digest":"template","pins":[{"step":"fetch"}],"operations":[{"step":"read"}],"targets":[{"step":"save"}]}}`), &run))
	var out bytes.Buffer
	require.NoError(t, writePipelineRunOutput(&out, &run, "text"))
	for _, fact := range []string{"Backfill: series chunk 1/3", "Observed batch: 12 rows", "Accepted child: child", "Consumer deployment revision: 7", "Producer deployment revision: 4", "Confirmed at: 2026-01-02", "Expires at: 2026-01-03", "Portable template: template", "Pin: step=fetch", "Saved operation: step=read", "Recorded target: step=save"} {
		require.Contains(t, out.String(), fact)
	}
}

func TestPipelineExecutionFilters(t *testing.T) {
	const page = " --limit 7 --cursor token --direction PREV"
	const query = "limit=7&cursor=token&direction=prev"
	for _, tc := range []struct{ command, path, query string }{
		{"pipeline deployment get orders", "/pipelines/orders/deployment", ""},
		{executionFire + page, "/pipeline-triggers/nightly/fires", query},
		{executionDelivery + page, "/pipeline-triggers/nightly/deliveries", query},
		{"notification delivery list first" + page + " --order ASC --sort-by alert_delivery_attempt_created_at", "/notifications/first/delivery-attempts", query + "&order=asc&sort_by=alert_delivery_attempt_created_at"},
		{"alert delivery list --notification first --notification second --limit-per-notification 3", "/alert-delivery-attempts", "notification_slugs=first,second&limit_per_notification=3"},
		{"alert policy source-metadata --scope project_environment --project etl --environment dev --source-kind pipeline --source-action execute", "/alert-policy-source-metadata", "scope=project_environment&project_slug=etl&environment_slug=dev&source_kind=pipeline&source_action=execute"},
		{"pipeline validation list --pipeline orders --limit 3", "/pipeline-validation-results", "pipeline_slug=orders&limit=3"},
		{"pipeline validation get first", "/pipeline-validation-results/first", ""},
		{"pipeline drift list --pipeline orders --data-source warehouse --limit 3 --status open --severity warning", "/drift-impact-reports", "pipeline_slug=orders&data_source_slug=warehouse&limit=3&status=open&severity=warning"},
		{"pipeline drift get first", "/drift-impact-reports/first", ""},
	} {
		t.Run(tc.command, func(t *testing.T) {
			want, err := url.ParseQuery(tc.query)
			require.NoError(t, err)
			var requests []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.Method)
				if !strings.HasSuffix(r.URL.Path, tc.path) {
					t.Errorf("wrong path %s", r.URL.Path)
				}

				assert.Equal(t, want, r.URL.Query())
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, "{}")
			}))
			out, err := runExecutionFixture(t, server.URL, tc.command)
			server.Close()
			require.NoError(t, err)
			require.Equal(t, []string{http.MethodGet}, requests)
			require.True(t, json.Valid([]byte(out)))
		})
	}
}

func TestPipelineExecutionWatchTransitions(t *testing.T) {
	const first = `{"metadata":{"run_slug":"first","status":"running","started_at":"2026-01-01T00:00:00Z","step_count":2},"observed_at":"2026-01-01T00:00:01Z","worker_observed_at":"2026-01-01T00:00:01Z","server_time":"2026-01-01T00:00:02Z","worker_liveness":"stale","revision":5,"event_count":2,"next_after_event":1,"has_more":true,"events":[{"step":"fetch","type":"step","status":"running"}]}`
	const failed = `{"metadata":{"run_slug":"first","status":"failed","error_summary":"read failed"},"revision":2}`
	for _, tc := range []struct {
		name, second, want string
		status             int
	}{
		{"history replaced", "{}", "pipeline run first failed", 400},
		{"older revision", `{"metadata":{"run_slug":"first","status":"succeeded"},"after_event":1,"next_after_event":1,"event_count":1,"revision":4}`, "revision regressed", 200},
		{"stalled cursor", `{"metadata":{"run_slug":"first","status":"running"},"after_event":1,"next_after_event":1,"event_count":2,"has_more":true,"revision":6}`, "cursor is inconsistent", 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cursors []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/api/organizations/acme/projects/etl/environments/dev/runs/first/progress", r.URL.Path)
				cursors = append(cursors, r.URL.Query().Get("after_event"))
				w.Header().Set("Content-Type", "application/json")
				switch len(cursors) {
				case 1:
					_, _ = io.WriteString(w, first)
				case 2:
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.second)
				case 3:
					_, _ = io.WriteString(w, failed)
				default:
					w.WriteHeader(403)
				}
			}))
			var out, stderr bytes.Buffer
			client, err := newCLIAPIClient(cliAuthConfig{ServerURL: server.URL + "/api", Organization: "acme", APIKey: "fixture"})
			require.NoError(t, err)
			command := watchPipelineRunCommand{RunSlug: "first", cliOutputOptions: cliOutputOptions{Output: "text"}}
			err = command.watchProgress(t.Context(), &cliOutput{stdout: &out, stderr: &stderr}, client, "etl", "dev", 0)
			server.Close()
			require.ErrorContains(t, err, tc.want)
			for _, line := range []string{"elapsed 2000ms", "observed 2026-01-01T00:00:01Z", "Steps:", "Worker liveness is unknown", "step fetch running"} {
				require.Contains(t, out.String(), line)
			}
			if tc.status == 400 {
				require.Equal(t, []string{"0", "1", "0"}, cursors)
				require.Contains(t, stderr.String(), "resynchronizing from zero")
				require.True(t, strings.HasSuffix(out.String(), "read failed\n"))
			} else {
				require.Equal(t, []string{"0", "1"}, cursors)
				require.Equal(t, 1, strings.Count(out.String(), "Run first"))
			}
		})
	}
}

func TestPipelineExecutionFollowupFailures(t *testing.T) {
	const creations = "/api/organizations/acme/projects/etl/pipeline-creations"
	for _, tc := range []struct{ command, read, body, write, identityError string }{
		{"pipeline creation retry first", creations + "/first", `{"slug":"first","spec":{"metadata":{"slug":"orders","name":"Orders"},"steps":[]}}`, "POST " + creations, "different proposal identity"},
		{"pipeline create --from-query read-orders --data-source warehouse", "/api/organizations/acme/data-sources/warehouse/queries/read-orders", `{"slug":"read-orders","name":"Orders","query_statement":{"type":"postgres","sql":"SELECT 1"}}`, "POST " + creations, ""},
		{"pipeline recency set orders --expected-revision 1 --maximum-age-seconds 300", "/api/organizations/acme/pipeline-operational-capabilities", `{"successful_run_recency":true}`, "PUT /api/organizations/acme/projects/etl/environments/dev/pipelines/orders/successful-run-recency", ""},
	} {
		t.Run(tc.command, func(t *testing.T) {
			for _, failure := range []struct {
				name, content, body, want string
				status                    int
			}{
				{"malformed", "application/json", "{", "unexpected end", 200},
				{"missing", "text/plain", "", "missing", 200},
				{"conflict", "application/json", `{"error":{"message":"stale version"}}`, "stale version", 409},
			} {
				t.Run(failure.name, func(t *testing.T) {
					var calls []string
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						calls = append(calls, r.Method+" "+r.URL.Path)
						if len(calls) == 1 {
							w.Header().Set("Content-Type", "application/json")
							_, _ = io.WriteString(w, tc.body)
							return
						}
						w.Header().Set("Content-Type", failure.content)
						w.WriteHeader(failure.status)
						_, _ = io.WriteString(w, failure.body)
					}))
					out, err := runExecutionFixture(t, server.URL, tc.command)
					server.Close()
					require.Equal(t, []string{"GET " + tc.read, tc.write}, calls)
					require.Empty(t, out)
					want := failure.want
					if failure.name == "missing" && tc.identityError != "" {
						want = tc.identityError
					}
					require.ErrorContains(t, err, want)
				})
			}
		})
	}
}

func TestPipelineExecutionLocalFiles(t *testing.T) {
	t.Setenv("BRAIDPLANE_SERVER_URL", "http://127.0.0.1:1/api")
	t.Setenv("BRAIDPLANE_PROJECT", "etl")
	t.Setenv("BRAIDPLANE_ORG", "acme")
	t.Setenv("BRAIDPLANE_API_KEY", "synthetic")
	t.Setenv("BRAIDPLANE_PAT", "")
	missing := filepath.Join(t.TempDir(), "missing.json")
	contract := writeMappingTestFile(t, "shape.json", `{"name":"source","fields":[{"name":"sku","type":"string","required":true}]}`)
	empty := writeMappingTestFile(t, "empty.json", "null")
	large := writeMappingTestFile(t, "large.json", strings.Repeat("x", 1<<20+1))
	sql := writeMappingTestFile(t, "mapping.sql", "SELECT sku FROM input")
	compile := "pipeline version compile orders " + strings.Repeat("a", 64)
	for _, tc := range []struct{ command, path, want string }{
		{"pipeline create --file", missing, "missing.json"},
		{"pipeline update orders --file", missing, "missing.json"},
		{"pipeline draft save orders --file", missing, "missing.json"},
		{"pipeline draft save orders --file", writeMappingTestFile(t, "other.json", `{"metadata":{"slug":"other"},"steps":[]}`), "slug mismatch"},
		{compile + " --projection-file", missing, "cannot read projection"},
		{compile + " --projection-file", large, "1 MiB"},
		{compile + " --projection-file", sql, "invalid"},
		{compile + " --resource-scopes-file", missing, "cannot read resource"},
	} {
		t.Run(tc.command+" "+filepath.Base(tc.path), func(t *testing.T) {
			var out bytes.Buffer
			err := runWithRuntime(append(strings.Fields("braidplane "+tc.command), tc.path), &out, io.Discard, cliRuntime{configPath: missing})
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out.String())
		})
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"inspect", "--file", large}, "1 MiB"},
		{[]string{"suggest", "--input-contract", missing, "--output-contract", contract}, "cannot open"},
		{[]string{"check", "--input-contract", contract, "--output-contract", missing, "--file", sql}, "cannot open"},
		{[]string{"check", "--input-contract", contract, "--output-contract", contract, "--file", missing}, "cannot open"},
		{[]string{"test", "--step", "map", "--file", missing, "--fixture", empty}, "TRANSFORM_FIXTURE_SQL_INVALID"},
		{[]string{"test", "--step", "map", "--file", sql, "--fixture", missing}, "TRANSFORM_FIXTURE_INVALID"},
		{[]string{"test", "--step", "map", "--file", sql, "--fixture", empty, "--input-contract", missing}, "TRANSFORM_FIXTURE_CONTRACT_INVALID"},
		{[]string{"test", "--step", "map", "--file", sql, "--fixture", empty, "--output-contract", empty}, "TRANSFORM_FIXTURE_CONTRACT_INVALID"},
	} {
		t.Run(tc.args[0], func(t *testing.T) {
			var out bytes.Buffer
			err := runWithArgs(append([]string{"braidplane", "pipeline", "mapping"}, tc.args...), &out, io.Discard)
			require.Error(t, err)
			require.Contains(t, out.String(), tc.want)
			require.NotContains(t, out.String(), missing)
		})
	}
}

func TestPipelineExecutionUnreadableSource(t *testing.T) {
	for _, kind := range []string{"manual", "completion", "api", "schedule", "future"} {
		t.Run(kind, func(t *testing.T) {
			var source api.PipelineRunSourceSummary
			require.NoError(t, json.Unmarshal([]byte(`{"type":"`+kind+`","actor_type":"user","actor_slug":"alice","attempt_number":"invalid"}`), &source))
			require.Equal(t, "unavailable", pipelineRunSourceActorText(&source))
		})
	}
}

type executionLineWriter struct{ remaining int }

func (w *executionLineWriter) Write(p []byte) (int, error) {
	if w.remaining == 0 {
		return 0, io.ErrClosedPipe
	}
	w.remaining--
	return len(p), nil
}

func TestPipelineExecutionBrokenOutput(t *testing.T) {
	summary := "aborted"
	page := &api.PipelineRunProgress{Metadata: api.PipelineRunMetadata{StepCount: 1, ErrorSummary: &summary}, WorkerLiveness: "stale", Events: []api.PipelineRunTimelineEvent{{}}}
	for line := range 5 {
		require.ErrorIs(t, writePipelineRunProgress(&executionLineWriter{remaining: line}, page, "text"), io.ErrClosedPipe)
	}
	require.ErrorContains(t, writePipelineRunOutput(failingWriter{}, &api.PipelineRunRecord{}, "text"), "write failed")
}

func TestPipelineExecutionWatchDrainsTerminalPages(t *testing.T) {
	var cursors []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cursors = append(cursors, r.URL.Query().Get("after_event"))
		w.Header().Set("Content-Type", "application/json")
		switch len(cursors) {
		case 1:
			_, _ = io.WriteString(w, `{"metadata":{"run_slug":"first","status":"succeeded"},"event_count":2,"next_after_event":1,"has_more":true,"events":[{"step":"fetch","status":"succeeded"}]}`)
		case 2:
			_, _ = io.WriteString(w, `{"metadata":{"run_slug":"first","status":"succeeded"},"event_count":2,"after_event":1,"next_after_event":2,"events":[{"step":"publish","status":"succeeded"}]}`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	out, err := runExecutionFixture(t, server.URL, "pipeline run watch first --timeout-seconds 10 --output text")
	server.Close()
	require.NoError(t, err)
	require.Equal(t, []string{"0", "1"}, cursors)
	require.Contains(t, out, "fetch succeeded")
	require.Contains(t, out, "publish succeeded")
	require.Less(t, strings.Index(out, "fetch succeeded"), strings.Index(out, "publish succeeded"))
}
