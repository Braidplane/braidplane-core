package http

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinediff "github.com/Braidplane/braidplane-core/pkg/pipeline/diff"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

func TestProofReceiptLookupAuditsOnlySuccessfulScopedReads(t *testing.T) {
	const path = "projects/ops/environments/prod/proof-receipts"
	var audits, lookups int
	checkScope := func(o, p, e slug.Slug) {
		lookups++
		assert.Equal(t, slug.Slug("acme"), o)
		assert.Equal(t, slug.Slug("ops"), p)
		assert.Equal(t, slug.Slug("prod"), e)
	}
	cfg := testServerConfig{authService: environmentRepositoryProofAuth(true), eventsService: &fakeEventsService{CreateEventFn: func(_ context.Context, input eventssvc.CreateEventParams) (*model.Event, error) {
		audits++
		assert.Equal(t, "current", input.Metadata["proof_receipt_slug"])
		return &model.Event{}, nil
	}}, proofReceiptService: &fakeProofReceiptService{
		ListFn: func(_ context.Context, o, p, e slug.Slug, _ model.ListRequest) (model.ListResponse[*proofreceiptsvc.ReceiptDetail], error) {
			checkScope(o, p, e)
			return model.ListResponse[*proofreceiptsvc.ReceiptDetail]{}, proofreceipts.ErrReceiptNotFound
		},
		GetFn: func(_ context.Context, o, p, e, id slug.Slug) (*proofreceiptsvc.ReceiptDetail, error) {
			checkScope(o, p, e)
			if id == "missing" {
				return nil, proofreceipts.ErrReceiptNotFound
			}
			assert.Equal(t, slug.Slug("current"), id)
			run, previous := slug.Slug("run-one"), slug.Slug("previous")
			return &proofreceiptsvc.ReceiptDetail{
				Receipt: model.ProofReceipt{ID: id, SupersedesReceiptID: &previous, DeployedCompatibility: &model.ProofDeployedCompatibility{
					PipelineSlug: "orders", DeploymentRevision: 7, BaselineSpecHash: "baseline",
					Impact: &pipelinediff.CheckResult{Severity: pipelinediff.SeverityBreaking, Findings: []pipelinediff.Finding{{Severity: pipelinediff.SeverityBreaking, Message: "step removed"}}},
				}},
				LifecycleLinks: []proofreceiptsvc.LifecycleLink{{Kind: model.ProofLifecycleLinkKindRun, RunSlug: &run}},
			}, nil
		},
	}}
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path, nil, 404)
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path+"/missing", nil, 404)
	require.Zero(t, audits)
	var receipt api.ProofReceipt
	require.NoError(t, json.Unmarshal(checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path+"/current", nil, http.StatusOK), &receipt))
	require.Equal(t, 3, lookups)
	require.Equal(t, 1, audits)
	require.Equal(t, new("previous"), receipt.SupersedesReceiptId)
	require.Len(t, receipt.LifecycleLinks, 1)
	require.Equal(t, new("run-one"), receipt.LifecycleLinks[0].RunSlug)
	comparison := receipt.DeployedCompatibility
	require.NotNil(t, comparison)
	require.Equal(t, "orders", comparison.PipelineSlug)
	require.Equal(t, new(int64(7)), comparison.DeploymentRevision)
	require.Equal(t, new("baseline"), comparison.BaselineSpecHash)
	require.Len(t, comparison.Findings, 1)
	require.Equal(t, "step removed", comparison.Findings[0].Message)
	require.Equal(t, "breaking", string(comparison.Findings[0].Severity))
}

func TestProofObservationPlansValidateConnectorSelectors(t *testing.T) {
	for _, raw := range []string{
		`{"connector_type":"mongodb","host":"db.example.org","port":0,"database":"sales","collection":"orders"}`,
		`{"connector_type":"postgres","host":"db.example.org","port":65536,"database":"sales","schema":"public","table":"orders"}`,
		`{"connector_type":"mysql","port":-1}`,
		`{"connector_type":"s3","bucket":"demo","unexpected":true}`,
		`{"connector_type":"google_workspace","resource":12}`,
	} {
		var target api.ProofObservationTarget
		require.NoError(t, json.Unmarshal([]byte(raw), &target))
		_, err := proofObservationTargetPlan(target)
		require.Error(t, err, raw)
	}
	for _, raw := range []string{
		`{"connector_type":"mongodb","host":"db.example.org","port":27017,"database":"sales","collection":"orders"}`,
		`{"connector_type":"s3","endpoint":"https://storage.example.org","region":"us-east-1","bucket":"demo-bucket","key":"orders.csv"}`,
	} {
		var target api.ProofObservationTarget
		require.NoError(t, json.Unmarshal([]byte(raw), &target))
		plan, err := proofObservationTargetPlan(target)
		require.NoError(t, err)
		kind, err := target.Discriminator()
		require.NoError(t, err)
		require.Contains(t, plan.Operation, kind)
		require.NotEmpty(t, plan.Routes)
	}
}

func TestOperationalProofSelectionRejectsInvalidWindowAndIdentity(t *testing.T) {
	valid := toAPIOperationalSelection(model.ProofOperationalSelection{
		Candidate:     model.ProofCandidateIdentity{OrganizationSlug: "acme", ProjectSlug: "ops", EnvironmentSlug: "prod", ProviderConnectionSlug: "repo"},
		CandidateSlug: "change", Pipeline: "orders", Run: "run", Step: "step",
	})
	for _, field := range []string{"pipeline", "target", "series", "source"} {
		t.Run(field, func(t *testing.T) {
			input := valid
			switch field {
			case "pipeline":
				input.Pipeline = "bad!"
			case "target":
				input.Target = "bad!"
			case "series":
				input.Window.BackfillSeriesSlug = new("bad!")
			case "source":
				input.Window.SourceSteps = []string{"bad!"}
			}
			_, err := fromAPIOperationalSelection(input)
			require.Error(t, err)
		})
	}
}

func TestOperationalProofCompilationValidatesSourceAndSelection(t *testing.T) {
	s := &server{proofReceiptService: &fakeOperationalReceiptService{}}
	scope := proofreceiptsvc.ObservationScope{Organization: "acme", Project: "ops", Environment: "prod"}
	for _, source := range []string{"bad!", "source"} {
		_, err := s.compileOperationalProofReceipt(t.Context(), scope, "alice", api.CompileOperationalProofReceiptInput{SourceReceiptId: source})
		var validation *apierror.Error
		require.ErrorAs(t, err, &validation)
		require.Equal(t, http.StatusBadRequest, validation.HTTPStatus)
	}
}
