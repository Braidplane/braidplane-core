package pipelinesvc

import (
	"context"
	"fmt"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestDeploymentPreviewDigestIncludesTargetFingerprints(t *testing.T) {
	version := &pipelinesrepo.PipelineVersion{SpecHash: "fixture-version", PipelineSlug: "sync"}
	req := DeployPipelineRequest{ExpectedRevision: new(int64(0))}
	candidate := deploymentPreviewCandidate{
		resolved: &datasourcerefssvc.ResolvedPipeline{},
		targets:  []deploymentPreviewState{{ConfigDigest: "fixture-config", DeclarationDigest: "fixture-operation"}},
	}
	baseline := deploymentPreviewComparison{Status: "live", Targets: []deploymentPreviewState{{BindingRevision: "original"}}}
	digest, err := candidate.digest("org", "project", "dev", version, req, baseline)
	require.NoError(t, err)

	for _, change := range []struct {
		name  string
		apply func(*deploymentPreviewState)
	}{
		{"config", func(target *deploymentPreviewState) { target.ConfigDigest = "updated-config" }},
		{"declaration", func(target *deploymentPreviewState) { target.DeclarationDigest = "updated-operation" }},
	} {
		t.Run(change.name, func(t *testing.T) {
			modified := candidate.targets[0]
			change.apply(&modified)
			next := candidate
			next.targets = []deploymentPreviewState{modified}
			nextDigest, err := next.digest("org", "project", "dev", version, req, baseline)
			require.NoError(t, err)
			require.NotEqual(t, digest, nextDigest)
		})
	}
	baseline.Targets[0].BindingRevision = "rebound"
	nextDigest, err := candidate.digest("org", "project", "dev", version, req, baseline)
	require.NoError(t, err)
	require.NotEqual(t, digest, nextDigest)
}

func TestDeploymentPreviewConfirmationErrors(t *testing.T) {
	unavailable := xerror.Unexpected().Detail("synthetic authorization failure")
	require.ErrorIs(t, previewResolutionError(unavailable), unavailable)
	require.ErrorIs(t, previewResolutionError(fmt.Errorf("authorize target: %w", context.DeadlineExceeded)), context.DeadlineExceeded)
	require.ErrorIs(t, previewResolutionError(context.Canceled), context.Canceled)
	require.ErrorIs(t, deploymentPreviewConfirmationError(unavailable), unavailable)
	require.ErrorIs(t, deploymentPreviewConfirmationError(ErrDeploymentPreviewDenied), ErrDeploymentPreviewDenied)
	require.ErrorIs(t, deploymentPreviewConfirmationError(datasourcerefssvc.ErrDataSourceRefNotFound), ErrDeploymentPreviewStale)
	require.ErrorIs(t, deploymentPreviewConfirmationError(&pgconn.PgError{Code: "55P03"}), ErrDeploymentPreviewStale)
}

func TestDeploymentEventRecordsCurrentRuntimeInputResolution(t *testing.T) {
	event := pipelineDeploymentEvent{projectSlug: "project", environmentSlug: "qa", pipelineSlug: "fixture"}
	rollback, err := event.EventRecord()
	require.NoError(t, err)
	require.NotContains(t, rollback.Metadata, "current_runtime_inputs_resolved")

	event.resolvedCurrentInputs = true
	fresh, err := event.EventRecord()
	require.NoError(t, err)
	require.Equal(t, true, fresh.Metadata["current_runtime_inputs_resolved"])
}

func TestFreshDeploymentResolutionRequiresDelegatedAuthorization(t *testing.T) {
	var svc service
	request := DeployPipelineRequest{
		ResolveCurrentRuntimeInputs: true,
		ResolutionDigest:            new("sha256:historical"),
		PreviewAccess:               func(context.Context, slug.Slug, slug.Slug, bool) error { return nil },
	}
	_, err := svc.prepareDeploymentResolution(t.Context(), nil, "org", "project", "qa", nil, request, false, nil)
	require.ErrorIs(t, err, ErrDeploymentPreviewDenied)
}

func TestConfirmAdditionalProtectedReferenceEnvironmentsRequiresExactUnion(t *testing.T) {
	expansions := []datasourcerefssvc.ReviewedRefExpansion{
		{ProtectedEnvironment: "deployment-target", AdditionalProtectedEnvironments: []slug.Slug{"sandbox", "production"}},
		{AdditionalProtectedEnvironments: []slug.Slug{"production", "recovery"}},
	}
	require.NoError(t, confirmAdditionalProtectedReferenceEnvironments(expansions, []slug.Slug{"recovery", "production", "sandbox"}))
	for _, confirmations := range [][]slug.Slug{
		nil,
		{"sandbox", "production"},
		{"sandbox", "production", "production"},
		{"sandbox", "production", "deployment-target"},
		{"sandbox", "production", "recovery", "deployment-target"},
	} {
		require.ErrorIs(t, confirmAdditionalProtectedReferenceEnvironments(expansions, confirmations), datasourcerefssvc.ErrReviewedRefExpansionProtected)
	}
}
