package frontend

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEditing1052SaveRecovery(t *testing.T) {
	t.Parallel()
	raw, current := editDraft1052(t)
	for _, tc := range []struct {
		name        string
		retry       bool
		status      int
		reply, want string
	}{
		{"expired retry", true, 401, "", "session has expired"},
		{"competing retry", true, 409, editConflict1052, `"draft_preserved":true`},
		{"denied retry", true, 403, editDenied1052, "ACCESS_DENIED"},
		{"unknown retry", true, 503, "unavailable", "SAVE_FAILED"},
		{"missing retry representation", true, 200, "", "new-hash"},
		{"missing initial representation", false, 200, "", "new-hash"},
		{"denied", false, 403, editDenied1052, "ACCESS_DENIED"},
		{"unknown", false, 503, "unavailable", "SAVE_FAILED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			writes := int32(1)
			if tc.retry {
				writes++
			}
			status, body, _ := editRequest1052(t, (*Router).handleBuilderSave, "POST", editPath1052, raw, writes, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					assert.Equal(t, editPipe1052, r.URL.Path)
					writeJSON(w, current)
					return
				}
				assert.Equal(t, "PUT", r.Method)
				assert.Equal(t, editPipe1052+"/draft", r.URL.Path)
				var draft api.SavePipelineDraftJSONRequestBody
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&draft))
				if attempts.Add(1) == 1 {
					assert.Equal(t, new("old-hash"), draft.ExpectedSpecHash)
					if tc.retry {
						w.WriteHeader(409)
						writeJSON(w, editConflict1052)
						return
					}
				} else {
					assert.Equal(t, new("new-hash"), draft.ExpectedSpecHash)
				}
				if tc.reply == "" {
					w.Header().Set("Content-Type", "text/plain")
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.reply)
			})
			require.Equal(t, tc.status, status, body)
			require.Contains(t, body, tc.want)
			if status == 200 {
				var saved builderSaveResponse
				require.NoError(t, json.Unmarshal([]byte(body), &saved))
				require.Equal(t, "acme-users-sync", saved.Draft.PipelineSlug)
				require.Len(t, saved.Draft.Spec.Steps, 2)
			}
		})
	}
}

func TestEditing1052DraftResponses(t *testing.T) {
	t.Parallel()
	raw, current := editDraft1052(t)
	for _, tc := range []struct {
		name              string
		handler           editHandler1052
		endpoint, payload string
		code              int
		reply             string
		status            int
		want              string
	}{
		{"malformed publish", (*Router).handleBuilderPublishPipelineDraft, "", "{", 0, "", 400, "error"},
		{"expired publish", (*Router).handleBuilderPublishPipelineDraft, "/draft:publish", "{}", 401, "", 401, "session has expired"},
		{"denied publish", (*Router).handleBuilderPublishPipelineDraft, "/draft:publish", "{}", 403, editDenied1052, 403, "ACCESS_DENIED"},
		{"unknown publish", (*Router).handleBuilderPublishPipelineDraft, "/draft:publish", "{}", 503, "down", 503, "PUBLISH_FAILED"},
		{"corrupt publish", (*Router).handleBuilderPublishPipelineDraft, "/draft:publish", "{}", 200, "{", 500, "PUBLISH_FAILED"},
		{"refreshed", (*Router).handleBuilderRefreshPipelineProposal, "/draft:refresh-proposal", "", 200, current, 200, "new-hash"},
		{"denied refresh", (*Router).handleBuilderRefreshPipelineProposal, "/draft:refresh-proposal", "", 403, editDenied1052, 403, "ACCESS_DENIED"},
		{"corrupt refresh", (*Router).handleBuilderRefreshPipelineProposal, "/draft:refresh-proposal", "", 200, "{", 500, "PROPOSAL_REFRESH_FAILED"},
		{"unavailable discard", (*Router).handleBuilderDiscardPipelineDraft, "/draft", "", 503, "", 503, "DISCARD_DRAFT_FAILED"},
		{"corrupt save", (*Router).handleBuilderSave, "/draft", raw, 200, "{", 500, "SAVE_FAILED"},
		{"expired discard", (*Router).handleBuilderDiscardPipelineDraft, "/draft", "", 401, editDenied1052, 401, "session has expired"},
		{"denied discard", (*Router).handleBuilderDiscardPipelineDraft, "/draft", "", 403, editDenied1052, 403, "ACCESS_DENIED"},
		{"malformed creation", (*Router).handleBuilderCreatePipeline, "", "{", 0, "", 422, "graph validation"},
		{"corrupt creation", (*Router).handleBuilderCreatePipeline, "/pipeline-creations", raw, 200, "{", 502, "Retry the same definition"},
		{"invalid creation slug", (*Router).handleBuilderCreatePipeline, "/pipeline-creations", raw, 200, `{"slug":"!","project_slug":"default","pipeline_slug":"acme-users-sync"}`, 502, "invalid identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := int32(1)
			if tc.code == 0 {
				writes = 0
			}
			status, body, _ := editRequest1052(t, tc.handler, "POST", editPath1052, tc.payload, writes, func(w http.ResponseWriter, r *http.Request) {
				if tc.code == 0 {
					http.NotFound(w, r)
					return
				}
				target := editPipe1052
				if tc.endpoint == "/pipeline-creations" {
					target = editProject1052
				}
				method := http.MethodPost
				if tc.endpoint == "/draft" {
					method = http.MethodDelete
					if tc.payload != "" {
						method = http.MethodPut
					}
				}
				assert.Equal(t, method, r.Method)
				assert.Equal(t, target+tc.endpoint, r.URL.Path)
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, tc.reply)
			})
			require.Equal(t, tc.status, status)
			assert.Contains(t, body, tc.want)
		})
	}
}

func TestEditing1052Mapping(t *testing.T) {
	t.Parallel()
	const shape = `{"name":"products","fields":[{"name":"sku","type":"string"}]}`
	const suggest = `{"action":"suggest","source":` + shape + `,"destination":` + shape
	const fixture = `{"action":"fixture","step":"map-products","fixture_json":"{\"inputs\":{\"input\":[{\"sku\":\"test\"}]}}",`
	const ref = `"source_ref":{"contract_slug":"products","revision_slug":"v1","schema_object_id":"product"}`
	for _, tc := range []struct {
		name, payload string
		status        int
		want          string
	}{
		{"missing fields", `{"action":"render"}`, 422, "supply fields"},
		{"empty mapping", `{"action":"render","mapping":{}}`, 422, `"valid":false`},
		{"missing input", suggest + `}`, 422, "select a transform input"},
		{"bad relation", suggest + `,"mapping":{"input":"bad input"}}`, 422, `"valid":false`},
		{"matching field", suggest + `,"mapping":{"input":"input"}}`, 200, "sku"},
		{"empty contracts", fixture + `"input_contracts":{}}`, 422, `"passed":false`},
		{"missing named input", fixture + `"input_contracts":{"absent":null}}`, 422, "Supply valid fixture inputs"},
		{"missing context", fixture + ref + `}`, 400, "MAPPING_CONTRACT_UNAVAILABLE"},
		{"wrong revision", fixture + ref + `,"org":"acme-hq","project":"default"}`, 422, "MAPPING_CONTRACT_UNAVAILABLE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, _ := editRequest1052(t, (*Router).handleBuilderMapping, "POST", editPath1052, tc.payload, 0, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, editProject1052+"/contracts/products/revisions/v1/inspection", r.URL.Path)
				writeJSON(w, `{"revision":{"slug":"v2","digest":"other"},"schema_object_id":"product","document_valid":true,"projection_available":true,"shape":`+shape+`}`)
			})
			assert.Equal(t, tc.status, status, body)
			assert.Contains(t, body, tc.want)
		})
	}
}

func TestEditing1052BuilderPresentation(t *testing.T) {
	t.Parallel()
	installed := []api.ConnectorDescriptor{
		{Id: "offline"},
		{Id: "postgres", Availability: api.ConnectorAvailability{Code: api.ConnectorAvailabilityCodeAvailable}, OperationType: "sql", ForcedReadOnly: true, SupportsPipelineSource: true},
	}
	var descriptors []builderConnectorDescriptor
	require.NoError(t, json.Unmarshal([]byte(builderConnectorDescriptorsJSON(installed)), &descriptors))
	require.Len(t, descriptors, 1)
	assert.Equal(t, "postgres", descriptors[0].Type)
	assert.True(t, descriptors[0].ForcedReadOnly)
	assert.True(t, descriptors[0].SupportsPipelineSource)
	assert.False(t, descriptors[0].SupportsPipelineSink)
	state := views.BuilderBlueprintState{DeepLinkProjectSlug: "default", TargetEnvironmentSlug: "dev"}
	allowed, reason := builderRunAvailability(state)
	assert.False(t, allowed)
	assert.Contains(t, reason, "validation")
	state.IsValid = true
	allowed, reason = builderRunAvailability(state)
	assert.False(t, allowed)
	assert.Contains(t, reason, "draft builder state")
	for _, kind := range []string{"query", "transform", "sink"} {
		node := builderBlueprintNodeFromGraphNode(builderGraphNode{StepSlug: "pending"}, pipelinespec.Step{Kind: kind, Slug: "pending"}, nil)
		assert.Equal(t, "pending", node.Slug)
		assert.Equal(t, kind, node.Kind)
		assert.Equal(t, 2, node.X)
		assert.Equal(t, 1, node.Y)
	}
	step := pipelinespec.Step{Slug: "project", Kind: "transform", Transform: &pipelinespec.TransformSpec{SQL: "SELECT sku FROM input", OutputKind: model.TransformOutputKindRows}}
	node := builderBlueprintNodeFromGraphNode(builderGraphNode{StepSlug: "project"}, step, nil)
	assert.Equal(t, step.Transform.SQL, node.TransformSQL)
	assert.Equal(t, "rows", node.TransformOutputKind)
}

func TestEditing1052Schema(t *testing.T) {
	t.Parallel()
	const object = `{"type":"stripe","schema_status":"ready","schema":{"schema_type":"object_api","type":"stripe","objects":[{"name":"charges","fields":[{"name":"id","type":"string"}]}]}}`
	status, body, _ := editRequest1052(t, (*Router).handleBuilderSchema, "GET", editPath1052+"?org_slug=acme-hq&data_source_slug=billing", "", 0, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/organizations/acme-hq/data-sources/billing", r.URL.Path)
		writeJSON(w, object)
	})
	require.Equal(t, 200, status)
	var result struct{ Datasets []builderSchemaDataset }
	require.NoError(t, json.Unmarshal([]byte(body), &result))
	require.Len(t, result.Datasets, 1, body)
	assert.Equal(t, "charges", result.Datasets[0].Name)
	require.Len(t, result.Datasets[0].Fields, 1)
	assert.True(t, result.Datasets[0].Fields[0].Nullable)
	for _, raw := range []string{
		`{"type":"unsupported"}`,
		`{"type":"postgres","schema":{"schema_type":"sql","tables":false}}`,
		`{"type":"mongodb","schema":{"schema_type":"document","collections":false}}`,
		`{"type":"s3","schema":{"schema_type":"file","files":false}}`,
		`{"type":"stripe","schema":{"schema_type":"object_api","objects":false}}`,
	} {
		var ds api.DataSource
		require.NoError(t, json.Unmarshal([]byte(raw), &ds))
		assert.Empty(t, builderSchemaDatasets(&ds))
	}
}

func TestEditing1052MissingComparison(t *testing.T) {
	t.Parallel()
	raw, current := editDraft1052(t)
	var pipeline api.Pipeline
	require.NoError(t, json.Unmarshal([]byte(current), &pipeline))
	pipeline.Draft = nil
	canonical, err := json.Marshal(pipeline)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		handler editHandler1052
		payload string
		code    int
		reply   string
	}{
		{"save lookup failed", (*Router).handleBuilderSave, raw, 503, ""},
		{"publish lookup failed", (*Router).handleBuilderPublishPipelineDraft, "{}", 503, ""},
		{"draft gone", (*Router).handleBuilderPublishPipelineDraft, "{}", 200, string(canonical)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			status, body, _ := editRequest1052(t, tc.handler, "POST", editPath1052, tc.payload, 1, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					reads.Add(1)
					assert.Equal(t, editPipe1052, r.URL.Path)
					editReply1052(w, tc.code, tc.reply)
					return
				}
				editReply1052(w, 409, editConflict1052)
			})
			assert.Equal(t, int32(1), reads.Load())
			assert.Equal(t, 409, status)
			assert.Contains(t, body, `"draft_preserved":true`)
			assert.NotContains(t, body, "conflict_diff")
		})
	}
}

func TestEditing1052ProposalStatus(t *testing.T) {
	t.Parallel()
	_, current := editDraft1052(t)
	for _, tc := range []struct{ state, field, expected string }{
		{"publish_failed", "failed_at", "failure recorded"},
		{"publish_queued", "queued_at", "queued"},
	} {
		t.Run(tc.state, func(t *testing.T) {
			reply := strings.Replace(current, `"draft":{`, fmt.Sprintf(`"draft":{"draft_state":%q,"%s":"2026-03-01T10:00:00+02:00","publication_mode":"repository_credential","initiating_member":"operator",`, tc.state, tc.field), 1)
			status, body, _ := editRequest1052(t, (*Router).handleBuilderProposalReview, "GET", editPath1052, "", 0, func(w http.ResponseWriter, r *http.Request) {
				writeJSON(w, reply)
			})
			require.Equal(t, 200, status)
			var review builderProposalReviewResponse
			require.NoError(t, json.Unmarshal([]byte(body), &review))
			assert.Equal(t, tc.state, review.DraftState)
			assert.Equal(t, "2026-03-01T08:00:00Z ("+tc.expected+")", review.StatusObservedAt)
			assert.Contains(t, review.Attribution, "operator")
			assert.Contains(t, review.Attribution, "project's Git connection")
		})
	}
}

func TestEditing1052OrganizationUnavailable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code, status int
		reply, want  string
	}{
		{401, 303, editDenied1052, "login"},
		{503, 200, "", "Failed to load organizations"},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			status, body, location := editRequest1052(t, (*Router).handleBuilderBlueprintPage, "GET", builderPath, "", 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/organizations" {
					editReply1052(w, tc.code, tc.reply)
					return
				}
				http.NotFound(w, r)
			})
			assert.Equal(t, tc.status, status)
			assertEditResponse1052(t, status, body, location, tc.want)
		})
	}
}

func TestEditing1052Validation(t *testing.T) {
	t.Parallel()
	state, err := builderStateFromPipelineSpec("single-query.pipeline.yaml", mustReadPipelineFixture(t, "single-query.pipeline.yaml"))
	require.NoError(t, err)
	state.Context.TargetOrgSlug = "acme-hq"
	state.Context.TargetProjectSlug = "default"
	state.Context.TargetEnvironmentSlug = "dev"
	raw, err := serializeBuilderStateCanonical(state)
	require.NoError(t, err)
	for _, tc := range []struct {
		code, status int
		reply, want  string
	}{
		{403, 403, editDenied1052, "ACCESS_DENIED"},
		{200, 500, "{", "builder state could not be exported"},
		{429, 429, "", "builder state could not be exported"},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			status, body, _ := editRequest1052(t, (*Router).handleBuilderValidate, "POST", editPath1052, string(raw), 1, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, editProject1052+"/environments/dev/pipeline-validation", r.URL.Path)
				editReply1052(w, tc.code, tc.reply)
			})
			assert.Equal(t, tc.status, status)
			assert.Contains(t, body, tc.want)
		})
	}
}

func TestEditing1052RetryReadback(t *testing.T) {
	t.Parallel()
	raw, current := editDraft1052(t)
	// The retry acknowledges the save without returning JSON. The immediate
	// lookup fails, so only a verified draft on the next read can restore state.
	var reads, writes atomic.Int32
	status, body, _ := editRequest1052(t, (*Router).handleBuilderSave, "POST", editPath1052, raw, 2, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			assert.Equal(t, editPipe1052, r.URL.Path)
			if reads.Add(1) == 2 {
				w.WriteHeader(503)
				return
			}
			writeJSON(w, current)
			return
		}
		assert.Equal(t, editPipe1052+"/draft", r.URL.Path)
		assert.Equal(t, http.MethodPut, r.Method)
		if writes.Add(1) == 1 {
			editReply1052(w, 409, editConflict1052)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(200)
	})
	require.Equal(t, 200, status)
	assert.Equal(t, int32(3), reads.Load())
	var saved builderSaveResponse
	require.NoError(t, json.Unmarshal([]byte(body), &saved))
	assert.Equal(t, new("new-hash"), saved.ExpectedVersionID)
	assert.Equal(t, new("new-hash"), saved.DraftBasedOnVersionID)
	assert.Equal(t, "acme-users-sync", saved.Draft.PipelineSlug)
	assert.Len(t, saved.Draft.Spec.Steps, 2)
}
