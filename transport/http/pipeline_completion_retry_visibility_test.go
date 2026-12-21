package http

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func TestPipelineRunCompletionEvidenceAcrossRetries(t *testing.T) {
	for _, endpoint := range []string{"completion", "connected"} {
		for _, scenario := range []string{"missing run", "missing evidence", "restricted retry", "waiting", "failed"} {
			t.Run(endpoint+"/"+scenario, func(t *testing.T) {
				var calls []string
				service := &fakePipelinesService{
					GetRunFn: func(_ context.Context, org, project, env slug.Slug, run string) (*pipelinesvc.PipelineRunDetail, error) {
						calls = append(calls, "run/"+org.String()+"/"+project.String()+"/"+env.String()+"/"+run)
						if scenario == "missing run" {
							return nil, pipelinesvc.ErrPipelineRunNotFound
						}
						return &pipelinesvc.PipelineRunDetail{}, nil
					},
					GetRunCompletionFn: func(_ context.Context, org, project, env, run slug.Slug) (*model.PipelineRunCompletion, error) {
						calls = append(calls, "completion/"+org.String()+"/"+project.String()+"/"+env.String()+"/"+run.String())
						if scenario == "missing evidence" {
							return nil, pipelinesvc.ErrPipelineRunNotFound
						}
						evidence := &model.PipelineRunCompletion{RootRunSlug: "root", PipelineSlug: "orders", Attempts: []model.PipelineCompletionAttempt{{RunSlug: "root", AttemptNumber: 1, Status: "failed", VersionHash: "original"}}}
						if scenario == "waiting" {
							evidence.WaitingForRetry = true
							return evidence, nil
						}
						evidence.FinalAttemptRunSlug = new(slug.Slug("retry"))
						evidence.Attempts = append(evidence.Attempts, model.PipelineCompletionAttempt{RunSlug: "retry", AttemptNumber: 2, Status: "failed", VersionHash: "original"})
						evidence.Closed = true
						evidence.Outcome = new("failed")
						return evidence, nil
					},
				}
				cfg := testServerConfig{pipelinesService: service, authService: fakeAuthService{CanFn: func(_ context.Context, in authorization.Input) (bool, error) {
					if in.Target.Slug == "retry" {
						calls = append(calls, "authorize/retry")
						return scenario != "restricted retry", nil
					}
					return true, nil
				}}}
				resp := sendPipelineHandlerRequest(t, cfg, "GET "+pipelineRequestEnvironmentPath+"/runs/root/"+endpoint, nil)
				defer func() { require.NoError(t, resp.Body.Close()) }()
				want := []string{"run/acme/etl/dev/root"}
				if scenario != "missing run" {
					if endpoint == "connected" {
						want = append(want, want[0])
					}
					want = append(want, "completion/acme/etl/dev/root")
					if scenario == "restricted retry" || scenario == "failed" {
						want = append(want, "authorize/retry")
					}
				}
				require.Equal(t, want, calls)
				if scenario == "missing run" || endpoint == "completion" && scenario == "missing evidence" {
					require.Equal(t, http.StatusNotFound, resp.StatusCode)
					missing := pipelinesvc.ErrPipelineRunNotFound
					assertErrorResponse(t, resp, apierror.New(http.StatusNotFound, missing.Code(), missing.Message()))
					return
				}
				if scenario == "restricted retry" && endpoint == "completion" {
					require.Equal(t, http.StatusForbidden, resp.StatusCode)
					assertErrorResponse(t, resp, apierror.Forbidden("pipelines", "read"))
					return
				}
				require.Equal(t, http.StatusOK, resp.StatusCode)
				var result api.PipelineRunCompletion
				if endpoint == "connected" {
					graph := parseResponse[api.PipelineRunConnected](t, resp)
					require.Equal(t, "root", graph.SelectedRunSlug)
					if scenario == "restricted retry" || scenario == "missing evidence" {
						require.True(t, graph.ContextUnavailable)
						require.Empty(t, graph.Nodes)
						return
					}
					require.Len(t, graph.Nodes, 1)
					result = graph.Nodes[0].Completion
				} else {
					result = parseResponse[api.PipelineRunCompletion](t, resp)
				}
				require.Equal(t, "root", result.RootRunSlug)
				require.Equal(t, scenario == "waiting", result.WaitingForRetry)
				require.Equal(t, scenario == "failed", result.Closed)
				if scenario == "waiting" {
					require.Nil(t, result.Outcome)
					require.Len(t, result.Attempts, 1)
					return
				}
				require.Equal(t, new("failed"), result.Outcome)
				require.Len(t, result.Attempts, 2)
				require.Equal(t, "retry", result.Attempts[1].RunSlug)
			})
		}
	}
}

// A run can disappear or become unreadable between selection and traversal.
func TestPipelineConnectedRunLostDuringTraversal(t *testing.T) {
	for _, scenario := range []string{"access revoked", "run removed"} {
		t.Run(scenario, func(t *testing.T) {
			var reads, lookups, checks int
			cfg := testServerConfig{
				authService: fakeAuthService{CanFn: func(context.Context, authorization.Input) (bool, error) {
					checks++
					return checks == 1 || scenario != "access revoked", nil
				}},
				pipelinesService: &fakePipelinesService{
					GetRunFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesvc.PipelineRunDetail, error) {
						reads++
						if reads > 1 {
							return nil, pipelinesvc.ErrPipelineRunNotFound
						}
						return &pipelinesvc.PipelineRunDetail{}, nil
					},
					GetRunCompletionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.PipelineRunCompletion, error) {
						lookups++
						return nil, pipelinesvc.ErrPipelineRunNotFound
					},
				},
			}
			resp := sendPipelineHandlerRequest(t, cfg, "GET "+pipelineRequestEnvironmentPath+"/runs/root/connected", nil)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusOK, resp.StatusCode)
			graph := parseResponse[api.PipelineRunConnected](t, resp)
			require.True(t, graph.ContextUnavailable)
			require.Empty(t, graph.Nodes)
			require.Zero(t, lookups)
			require.Equal(t, 2, checks)
			if scenario == "access revoked" {
				require.Equal(t, 1, reads)
			} else {
				require.Equal(t, 2, reads)
			}
		})
	}
}
