package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func deploymentReviewerContext(t *testing.T) context.Context {
	t.Helper()
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "org", User: "reviewer"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	return authorization.WithPipelineInputAuthorization(ctx, allowAuthorizationService{}, "previewPipelineDeployment")
}

func TestDeploymentSelectionRejectsUnavailableRetainedPlans(t *testing.T) {
	t.Parallel()
	ctx := deploymentReviewerContext(t)
	org := slug.Slug("org")
	version := &repo.PipelineVersion{PipelineSlug: "orders"}
	digest := "retained"
	for _, missing := range []bool{true, false} {
		db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
			require.Contains(t, sql, "FindPipelineDeploymentResolution")
			require.Equal(t, []any{"orders", digest}, args[3:])
			return pipelineStorageFixtureRow(func(dst []any) error {
				if missing {
					return pgx.ErrNoRows
				}
				*dst[1].(*[]byte) = []byte("corrupt")
				return nil
			})
		}}
		svc := service{txm: fakePipelineStoreTxManager{tx: db}, resolutions: deploymentresolutions.NewRepository()}
		pipeline, err := svc.queuedPipelineAtAdmission(ctx, org, "project", "dev", version, &digest)
		require.Nil(t, pipeline)
		require.ErrorIs(t, err, deploymentplan.ErrInvalid)
		producer, err := svc.delegatedArtifactProducer(ctx, db, org, "project", "dev", "orders", &digest, authorization.Input{OrgSlug: &org})
		require.Nil(t, producer)
		require.ErrorIs(t, err, ErrDeploymentPreviewDenied)
		baseline, err := svc.deploymentPreviewBaseline(t.Context(), db, org, "project", "dev", "orders", &repo.PipelineDeployment{CurrentResolutionDigest: &digest}, DeployPipelineRequest{})
		require.NoError(t, err)
		require.Equal(t, "unavailable", baseline.Status)
		require.Empty(t, baseline.Targets)
	}
	svc := service{}
	producer, err := svc.delegatedArtifactProducer(ctx, nil, org, "project", "dev", "orders", nil, authorization.Input{OrgSlug: &org})
	require.Nil(t, producer)
	require.ErrorIs(t, err, ErrDeploymentPreviewDenied)
	id, err := svc.resolveDeployment(ctx, nil, org, "project", "dev", version, DeployPipelineRequest{ResolveCurrentRuntimeInputs: true, ResolutionDigest: &digest, ExpectedRevision: new(int64)}, false)
	require.Empty(t, id)
	require.ErrorIs(t, err, deploymentplan.ErrInvalid)
}

func TestDeploymentSelectionPreservesCompletionVersionFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ failure, want error }{{repo.ErrPipelineVersionNotFound, deploymentplan.ErrInvalid}, {context.Canceled, context.Canceled}} {
		svc := service{pipelineStore: &fakeServicePipelineStore{findVersionBySpecHashFn: func(_ context.Context, _, _, id slug.Slug, hash string) (*repo.PipelineVersion, error) {
			require.Equal(t, slug.Slug("orders"), id)
			require.Equal(t, "pinned", hash)
			return nil, tc.failure
		}}}
		err := svc.ValidateCompletionExecutionContext(t.Context(), "org", "project", "dev", &model.PipelineCompletionSnapshot{PipelineSlug: "orders", VersionHash: "pinned"})
		require.ErrorIs(t, err, tc.want)
	}
}

func TestDeploymentBaselineRejectsSubstitutedAndUnreadableVersions(t *testing.T) {
	t.Parallel()
	for _, v := range []*repo.PipelineVersion{{ID: 8, SpecHash: "original"}, {ID: 7, SpecHash: "changed"}, {ID: 7, SpecHash: "original", SpecJSONB: []byte("{")}} {
		svc := service{pipelineStore: &fakeServicePipelineStore{
			findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDeployment, error) {
				return &repo.PipelineDeployment{CurrentVersionID: 7, CurrentVersionSpecHash: "original"}, nil
			},
			findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*repo.PipelineVersion, error) {
				return v, nil
			},
		}}
		result, err := svc.CompareDeployment(t.Context(), "org", "project", "dev", "users", []byte(comparisonCandidate))
		require.Nil(t, result)
		if v.SpecJSONB == nil {
			require.ErrorIs(t, err, ErrPipelineVersionNotFound)
		} else {
			require.ErrorContains(t, err, "could not decode the deployed pipeline version")
		}
	}
}

func TestDeploymentTargetRequiresMatchingStepAndSource(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	step := spec.Steps[0]
	svc := service{}
	for _, name := range []string{"matching", "pipeline", "step"} {
		bound := testPipelineSpec()
		switch name {
		case "pipeline":
			bound.Metadata.Slug = "different"
		case "step":
			bound.Steps[0].Slug = "different"
		}
		targets, err := deploymentBindings(spec, &datasourcerefssvc.ResolvedPipeline{
			Pipeline: bound,
			Resolutions: []model.ResolvedPipelineDataSourceRef{{
				PipelineSlug: spec.Metadata.Slug, RefSlug: step.Query.DataSourceSlug, DataSourceSlug: step.Query.DataSourceSlug,
			}},
		})
		if name == "matching" {
			require.NoError(t, err)
			require.Len(t, targets, 1)
			require.Equal(t, step.Slug, targets[0].Step)
			continue
		}
		require.Nil(t, targets)
		require.ErrorIs(t, err, deploymentplan.ErrInvalid)
	}
	for _, plan := range []*deploymentplan.Plan{nil, {CompiledDigest: "missing"}} {
		targets, err := svc.deploymentPreviewTargets(t.Context(), nil, "org", "project", "dev", spec, nil, plan, DeployPipelineRequest{})
		require.Nil(t, targets)
		require.Error(t, err)
		if plan == nil {
			require.ErrorIs(t, err, ErrDeploymentPreviewUnavailable)
		}
	}
	binding := deploymentplan.Target{Step: step.Slug, Role: "query", DataSource: "warehouse", Reference: step.Query.DataSourceSlug}
	req := DeployPipelineRequest{PreviewAccess: func(context.Context, slug.Slug, slug.Slug, bool) error { return nil }, PreviewDigest: ptrString("reviewed")}
	db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
		require.Contains(t, sql, "LockDeploymentPreviewBinding")
		return pipelineStorageFixtureRow(func(dst []any) error { *dst[0].(*slug.Slug) = "replacement"; return nil })
	}}
	op := deploymentStepOperationFor(step)
	state, err := svc.deploymentPreviewTarget(t.Context(), db, "org", "project", "dev", spec.Metadata.Slug, binding, op, contractplan.Operation{}, false, req)
	require.ErrorIs(t, err, ErrDeploymentPreviewStale)
	require.Zero(t, state)
	req.PreviewDigest = nil
	svc.dataSourceService = &fakeDataSourceService{findBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
		return nil, context.Canceled
	}}
	state, err = svc.deploymentPreviewTarget(t.Context(), db, "org", "project", "dev", spec.Metadata.Slug, binding, op, contractplan.Operation{}, false, req)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, state)
	saved := &queries.OperationSnapshot{DataSourceType: model.DataSourceTypePostgres, UpdatedAt: time.Unix(100, 0)}
	pin := contractplan.Operation{DataSourceType: saved.DataSourceType, Revision: saved.UpdatedAt.UTC().Format(time.RFC3339Nano), Content: []byte("{}")}
	require.True(t, previewOperationMatchesSnapshot(pin, saved, nil))
	pin.Revision = "previous"
	require.False(t, previewOperationMatchesSnapshot(pin, saved, nil))
	pin.Revision = saved.UpdatedAt.UTC().Format(time.RFC3339Nano)
	pin.Content = []byte("{")
	require.False(t, previewOperationMatchesSnapshot(pin, saved, nil))
}

type reviewedProofLookup struct {
	noopProofLinks
	receipt *proofreceipts.Receipt
	failure error
}

func (r reviewedProofLookup) FindBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*proofreceipts.Receipt, error) {
	return r.receipt, r.failure
}

func TestDeploymentSelectionRejectsUnusableProofBeforeLinking(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want error
	}{
		{"compiled", ErrProofReceiptLinkMismatch},
		{"missing", ErrProofReceiptLinkMismatch},
		{"lookup", context.Canceled},
		{"no source", ErrDeploymentPreviewDenied},
		{"operational", ErrProofReceiptLinkMismatch},
		{"lock", context.Canceled},
		{"spec", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookup := reviewedProofLookup{receipt: &proofreceipts.Receipt{SourceSlug: "git", SourceID: 8}}
			candidate := &deploymentPreviewCandidate{}
			receipt := slug.Slug("receipt")
			req := DeployPipelineRequest{ProofReceiptSlug: &receipt}
			switch tc.name {
			case "compiled":
				candidate.plan = &deploymentplan.Plan{}
			case "missing":
				lookup.failure = proofreceipts.ErrReceiptNotFound
			case "lookup":
				lookup.failure = context.Canceled
			case "no source":
				lookup.receipt.SourceID = 0
			case "operational":
				lookup.receipt.Value.Operational = &model.ProofOperationalCapture{}
			case "lock":
				req.PreviewDigest = ptrString("reviewed")
			}
			store := &fakeServicePipelineStore{findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
				return nil, context.Canceled
			}}
			svc := service{pipelineStore: store, proofLinks: lookup}
			db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
				require.Equal(t, "lock", tc.name)
				require.Contains(t, sql, "LockReviewedDeploymentProof")
				return pipelineStorageFixtureRow(func([]any) error { return context.Canceled })
			}}
			err := svc.bindReviewedDeploymentProof(deploymentReviewerContext(t), db, ExecutionScope{Org: "org", Project: "project", Environment: "dev", Pipeline: "orders"}, nil, nil, req, candidate)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.name == "spec", store.findSpecCalls > 0)
		})
	}
}

func TestDeploymentSelectionRejectsFlatArtifactConsumer(t *testing.T) {
	t.Parallel()
	svc := service{}
	spec := testPipelineSpec()
	spec.Steps[0].Query.ArtifactInput = true
	version := &repo.PipelineVersion{SpecJSONB: mustJSON(t, spec)}
	id, err := svc.resolveDeployment(t.Context(), nil, "org", "project", "dev", version, DeployPipelineRequest{}, false)
	require.Empty(t, id)
	require.ErrorIs(t, err, errArtifactHandoffDisabled)
	store := pipelineStore{}
	require.ErrorIs(t, saveDraft(&store, t.Context(), nil, "org", "project", "editor", spec, nil), errArtifactHandoffDisabled)
	require.ErrorContains(t, saveDraft(&store, t.Context(), nil, "org", "project", "editor", nil, nil), "required")
	spec.Steps[0].Query.Parameters = map[string]any{"invalid": make(chan int)}
	spec.Steps[0].Query.ArtifactInput = false
	require.ErrorContains(t, saveDraft(&store, t.Context(), nil, "org", "project", "editor", spec, nil), "unsupported type")
}

func TestDeploymentSelectionRejectsChangedResolutionValue(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	previous := deploymentplan.Plan{Pipeline: spec, Inputs: []deploymentplan.Input{{Key: "region", Value: "west"}}}
	current := deploymentplan.Plan{Pipeline: spec, Inputs: []deploymentplan.Input{{Key: "region", Value: "east"}}}
	require.False(t, sameExecutableResolution(&previous, &current, false, false))
	current.Inputs[0].Value = "west"
	require.True(t, sameExecutableResolution(&previous, &current, false, false))
}

func TestDeploymentSelectionRechecksReferencedContractRevisions(t *testing.T) {
	t.Parallel()
	ctx := deploymentReviewerContext(t)
	pin := model.PinnedODCSPort{ContractSlug: "orders", RevisionSlug: "published", Digest: "original"}
	content := contractplan.OperationContent{ContractPins: []model.PinnedODCSPort{pin}}
	projection := &odcs.ProjectionRequest{Inputs: []odcs.ProjectionInput{{Contract: "orders", Revision: "published", Digest: "original"}}}
	for _, plan := range []*contractplan.Plan{{ProjectionInputs: projection}, {Operations: []contractplan.Operation{{Content: mustJSON(t, content)}}}} {
		for _, current := range []string{"original", "replacement", ""} {
			db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
				require.Contains(t, sql, "LockReviewedODCSRevision")
				require.Contains(t, args, pin.ContractSlug)
				require.Contains(t, args, pin.RevisionSlug)
				return pipelineStorageFixtureRow(func(dst []any) error {
					if current == "" {
						return pgx.ErrNoRows
					}
					*dst[0].(*string) = current
					return nil
				})
			}}
			err := authorizeDeploymentPreviewContractPins(ctx, db, "org", "project", plan, true, false)
			if current == "original" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrDeploymentPreviewStale)
			}
		}
	}
	corrupt := &contractplan.Plan{Operations: []contractplan.Operation{{Content: []byte("{")}}}
	require.ErrorIs(t, authorizeDeploymentPreviewContractPins(ctx, nil, "org", "project", corrupt, true, false), ErrDeploymentPreviewDenied)
}
