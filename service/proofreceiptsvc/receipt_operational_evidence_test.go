package proofreceiptsvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

var receiptEvidenceScope = ObservationScope{Organization: "acme", Project: "data", Environment: "prod"}

func TestReceiptSuccessfulRunDoesNotProveIncompleteCheck(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status pipelinerun.CheckStatus
		want   model.ProofVerdict
	}{
		{pipelinerun.CheckStatusPassed, model.ProofVerdictInconclusive},
		{pipelinerun.CheckStatusSkipped, model.ProofVerdictUnverified},
		{pipelinerun.CheckStatusUnavailable, model.ProofVerdictUnverified},
	} {
		t.Run(tc.status.String(), func(t *testing.T) {
			s, repo, runs, selection, _ := newOperationalFixture(t)
			var timeline pipelinerun.RunTimeline
			require.NoError(t, json.Unmarshal(runs.run.Timeline, &timeline))
			timeline.Status = "succeeded"
			runs.run.Status = "succeeded"
			check := &timeline.StructuralChecks[0]
			check.Status = tc.status
			check.Evidence = nil
			check.EvidenceDigest = ""
			selection.EvidenceDigest = ""
			raw, err := json.Marshal(timeline)
			require.NoError(t, err)
			runs.run.Timeline = raw
			got, err := s.CompileOperational(t.Context(), receiptEvidenceScope, "reviewer", repo.stored.Value.ID, selection)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Value.AggregateVerdict)
			require.Len(t, got.Value.Claims, 1)
			claim := got.Value.Claims[0]
			require.Equal(t, tc.want, claim.Verdict)
			require.Nil(t, claim.ActualEvidenceLevel)
			require.Len(t, claim.Evidence, 1)
			require.NotNil(t, got.Value.Operational)
			require.NotEmpty(t, got.Value.Operational.RecordDigest)
			require.Equal(t, got.Value.Operational.RecordDigest, claim.Evidence[0].Digest)
			require.Equal(t, selection, got.Value.Operational.Selection)
			require.Equal(t, repo.stored.Value.ID, got.Value.Operational.SourceReceiptID)
			require.Len(t, repo.created, 1)
		})
	}
}

func receiptDelegate(ctx context.Context) context.Context {
	return authorization.WithDelegatedPrincipal(ctx, authorization.DelegatedPrincipal{Organization: "acme", User: "reviewer"}, nil, func(context.Context, postgres.DBTX) error { return nil })
}

func TestReceiptOperationalAdmissionRejectsUnboundEvidence(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{
		"invalid selection", "missing source", "different source", "retention lock",
		"candidate", "pipeline", "bindings", "missing bindings", "resolution",
		"duplicate check", "other attempt", "settings", "secrets", "evidence", "receipt", "delegated lock",
	} {
		t.Run(stage, func(t *testing.T) {
			s, repo, runs, selection, _ := newOperationalFixture(t)
			ctx := t.Context()
			source := repo.stored.Value.ID
			failure := xerror.Unexpected().Detail(stage)
			var want error = proofevidence.ErrAuthorizationDenied
			switch stage {
			case "invalid selection":
				selection.CheckID = ""
			case "missing source":
				repo.stored = nil
				want = proofreceipts.ErrReceiptNotFound
			case "different source":
				repo.stored.Value.Candidate.HeadSHA = "other"
			case "retention lock", "evidence", "receipt":
				s.base.repo = &receiptWriteFailure{fakeReceiptRepository: repo, stage: stage, err: failure}
				want = failure
			case "candidate":
				repo.targetErr = failure
				want = failure
			case "pipeline":
				repo.target.CanonicalSpec = json.RawMessage("{")
			case "bindings":
				s.base.bindings = receiptInputFailure{failure}
				want = failure
			case "missing bindings":
				s.base.bindings = receiptInputFailure{}
			case "resolution":
				runs.run.Resolution = nil
			case "duplicate check", "other attempt":
				var timeline pipelinerun.RunTimeline
				require.NoError(t, json.Unmarshal(runs.run.Timeline, &timeline))
				if stage == "duplicate check" {
					timeline.StructuralChecks = append(timeline.StructuralChecks, timeline.StructuralChecks[0])
				} else {
					timeline.StructuralChecks[0].AttemptNumber++
				}
				raw, err := json.Marshal(timeline)
				require.NoError(t, err)
				runs.run.Timeline = raw
			case "settings":
				runs.run.Settings = []byte("{")
			case "secrets":
				s.base.secrets = receiptInputFailure{failure}
				want = failure
			case "delegated lock":
				ctx = receiptDelegate(ctx)
				want = xerror.ExecutionUnavailable()
			}
			got, err := s.CompileOperational(ctx, receiptEvidenceScope, "reviewer", source, selection)
			switch stage {
			case "pipeline":
				require.ErrorContains(t, err, "decode pipeline")
			case "settings":
				var syntax *json.SyntaxError
				require.ErrorAs(t, err, &syntax)
			default:
				require.ErrorIs(t, err, want)
			}
			require.Nil(t, got)
			require.Empty(t, repo.created)
		})
	}
}

func TestReceiptOperationalHistorySeparatesCurrentPolicyFromCapture(t *testing.T) {
	t.Parallel()
	s, repo, runs, selection, _ := newOperationalFixture(t)
	stored, err := s.CompileOperational(t.Context(), receiptEvidenceScope, "reviewer", repo.stored.Value.ID, selection)
	require.NoError(t, err)
	repo.stored = stored
	repo.listed = []*proofreceipts.Receipt{stored}
	before, err := json.Marshal(stored.Value)
	require.NoError(t, err)
	runs.err = xerror.Forbidden(xerror.DataSource)
	page, err := s.List(t.Context(), "acme", "data", "prod", model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, model.ProofOperationalEvidenceStatusChanged, page.Items[0].OperationalEvidenceStatus)
	require.Equal(t, model.ProofVerdictUnverified, page.Items[0].OperationalCurrentVerdict)
	require.Equal(t, model.ProofVerdictPassed, page.Items[0].Receipt.AggregateVerdict)
	runs.err = xerror.Unexpected().Detail("run storage unavailable")
	page, err = s.List(t.Context(), "acme", "data", "prod", model.ListRequest{})
	require.ErrorIs(t, err, runs.err)
	require.Empty(t, page.Items)
	detail, err := s.Get(t.Context(), "acme", "data", "prod", stored.Value.ID)
	require.ErrorIs(t, err, runs.err)
	require.Nil(t, detail)
	after, err := json.Marshal(stored.Value)
	require.NoError(t, err)
	require.JSONEq(t, string(before), string(after))
	stored.Value.Operational.PolicyVersion = "retired"
	calls := runs.calls
	detail, err = s.Get(t.Context(), "acme", "data", "prod", stored.Value.ID)
	require.NoError(t, err)
	require.Equal(t, calls, runs.calls)
	require.Equal(t, model.ProofOperationalEvidenceStatusChanged, detail.OperationalEvidenceStatus)
	require.Equal(t, model.ProofVerdictUnverified, detail.OperationalCurrentVerdict)
	require.Equal(t, model.ProofVerdictPassed, detail.Receipt.AggregateVerdict)
}

type receiptListOutage struct {
	*fakeReceiptRepository
	err error
}

func (r receiptListOutage) List(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, model.ListRequest, bool) ([]*proofreceipts.Receipt, error) {
	return nil, r.err
}

func TestReceiptCatalogRejectsPartialOrForeignPages(t *testing.T) {
	t.Parallel()
	s, repo, _, _, _ := newOperationalFixture(t)
	live := &LiveCompiler{base: s.base}
	repo.listed = []*proofreceipts.Receipt{repo.stored}
	repo.stored.Superseded = true
	ctx := receiptDelegate(t.Context())
	repo.linksErr = xerror.Unexpected().Detail("links unavailable")
	detail, err := s.Get(ctx, "acme", "data", "prod", repo.stored.Value.ID)
	require.NoError(t, err)
	require.Equal(t, model.ProofVerdictSuperseded, detail.Receipt.AggregateVerdict)
	page, err := s.List(ctx, "acme", "data", "prod", model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, detail.Receipt, page.Items[0].Receipt)
	require.NotEqual(t, model.ProofVerdictSuperseded, repo.stored.Value.AggregateVerdict)
	page, err = s.List(ctx, "acme", "data", "other", model.ListRequest{})
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Empty(t, page.Items)
	for _, reader := range []Service{s, live} {
		page, err = reader.List(t.Context(), "acme", "data", "prod", model.ListRequest{})
		require.ErrorIs(t, err, repo.linksErr)
		require.Empty(t, page.Items)
	}
	repo.linksErr = nil
	page, err = live.List(t.Context(), "acme", "data", "prod", model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, model.ProofVerdictSuperseded, page.Items[0].Receipt.AggregateVerdict)
	outage := receiptListOutage{repo, xerror.Unexpected().Detail("catalog unavailable")}
	s.base.repo = outage
	page, err = s.List(t.Context(), "acme", "data", "prod", model.ListRequest{})
	require.ErrorIs(t, err, outage.err)
	require.Empty(t, page.Items)
	repo.stored = nil
	detail, err = s.Get(t.Context(), "acme", "data", "prod", "missing")
	require.ErrorIs(t, err, proofreceipts.ErrReceiptNotFound)
	require.Nil(t, detail)
}

func TestReceiptOperationalPlanRequiresExactSource(t *testing.T) {
	t.Parallel()
	_, _, runs, selection, _ := newOperationalFixture(t)
	plan, err := deploymentplan.Read(runs.run.Resolution, runs.run.ResolutionDigest)
	require.NoError(t, err)
	plan.Targets = nil
	require.ErrorIs(t, authorizeOperationalInputs(t.Context(), selection.Candidate, plan), proofevidence.ErrAuthorizationDenied)
	plan.CompiledPlan = nil
	require.ErrorIs(t, authorizeOperationalInputs(t.Context(), selection.Candidate, plan), proofevidence.ErrAuthorizationDenied)
}

func TestReceiptPolicyRejectsUnrepresentableExpiry(t *testing.T) {
	t.Parallel()
	selection, obs, now := operationalPolicyFixture(t)
	obs.ExpiresAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	verdict, digest, err := admitOperationalCheck(selection, obs, now)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Equal(t, model.ProofVerdictUnknown, verdict)
	require.Empty(t, digest)
}
