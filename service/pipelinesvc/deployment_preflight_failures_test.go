package pipelinesvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func TestScheduledPreflight_Selection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, selected string
		wantErr        error
	}{
		{"deployment", "", context.Canceled},
		{"unknown", "", xerror.InvalidInput(xerror.PipelineTrigger)},
		{"empty", "", xerror.InvalidInput(xerror.PipelineTrigger)},
		{"pinned", "old", nil},
		{"refresh", "old", nil},
		{"latest", "current", deploymentplan.ErrInvalid},
		{"missing", "old", repo.ErrPipelineVersionNotFound},
		{"binding", "old", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var versionReads, deploymentReads int
			spec := testPipelineSpec()
			resolver := &fakeDataSourceRefResolver{}
			if tc.name == "binding" {
				resolver.err = context.Canceled
			}
			store := &fakeServicePipelineStore{
				findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDeployment, error) {
					deploymentReads++
					if tc.name == "deployment" {
						return nil, context.Canceled
					}
					return &repo.PipelineDeployment{CurrentVersionSpecHash: "current", CurrentResolutionDigest: ptrString("pinned")}, nil
				},
				findVersionBySpecHashFn: func(_ context.Context, _, _, id slug.Slug, hash string) (*repo.PipelineVersion, error) {
					versionReads++
					require.Equal(t, tc.selected, hash)
					if tc.name == "missing" {
						return nil, repo.ErrPipelineVersionNotFound
					}
					return &repo.PipelineVersion{PipelineSlug: id, SpecHash: hash, SpecJSONB: mustJSON(t, spec)}, nil
				},
			}
			svc := service{pipelineStore: store, dataSourceRefResolver: resolver, txm: fakePipelineStoreTxManager{tx: &fakeDBTX{}}, resolutions: deploymentresolutions.NewRepository()}
			policy := model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &tc.selected}
			var refresh *string
			switch tc.name {
			case "unknown":
				policy.Mode = model.PipelineTriggerVersionPolicyModeUnknown
			case "latest":
				policy.Mode = model.PipelineTriggerVersionPolicyModeLatestDeployed
			case "refresh":
				refresh = ptrString("old")
				policy.Mode = model.PipelineTriggerVersionPolicyModeLatestDeployed
			}
			target, err := svc.ResolveScheduledPreflight(t.Context(), "org", "project", "dev", spec.Metadata.Slug, policy, refresh, nil)
			if tc.wantErr != nil {
				require.True(t, xerror.Is(err, tc.wantErr), "%v", err)
			} else {
				require.NoError(t, err)
			}
			if refresh != nil {
				require.Zero(t, deploymentReads)
			} else {
				require.Equal(t, 1, deploymentReads)
			}
			if tc.selected == "" {
				require.Nil(t, target)
				require.Zero(t, versionReads)
				return
			}
			require.Equal(t, 1, versionReads)
			require.NotNil(t, target)
			require.Equal(t, tc.selected, target.VersionHash)
			if tc.name == "latest" {
				require.Equal(t, ptrString("pinned"), target.ResolutionDigest)
				require.Zero(t, resolver.resolveCalls)
			} else {
				require.Nil(t, target.ResolutionDigest)
			}
			if err != nil {
				require.Nil(t, target.Pipeline)
			} else {
				require.Equal(t, spec.Metadata.Slug, target.Pipeline.Metadata.Slug)
				require.Equal(t, slug.Slug("dev"), resolver.lastEnvironmentSlug)
			}
		})
	}
}

type scheduledTransformValidator struct {
	fakePipelineRuntime
	calls int
	err   error
}

func (r *scheduledTransformValidator) PreValidateTransforms(context.Context, slug.Slug, *pipelinespec.Pipeline) error {
	r.calls++
	return r.err
}

func TestScheduledPreflight_Diagnostics(t *testing.T) {
	t.Parallel()
	svc := service{}
	spec := testPipelineSpec()
	diagnostic, err := svc.ValidateScheduledPreflight(t.Context(), "org", "dev", spec)
	require.Error(t, err)
	require.Nil(t, diagnostic)
	runtime := &scheduledTransformValidator{err: context.Canceled}
	svc.runtime = runtime
	workspace := testPipelineSpec()
	workspace.Steps[0].Query.OperationType = pipelinespec.OperationTypeGoogleWorkspace
	diagnostic, err = svc.ValidateScheduledPreflight(t.Context(), "org", "", workspace)
	require.NoError(t, err)
	require.NotNil(t, diagnostic)
	require.NotEmpty(t, diagnostic.Message)
	diagnostic, err = svc.ValidateScheduledPreflight(t.Context(), "org", "dev", &pipelinespec.Pipeline{})
	require.NoError(t, err)
	require.NotNil(t, diagnostic)
	require.Zero(t, runtime.calls)
	diagnostic, err = svc.ValidateScheduledPreflight(t.Context(), "org", "dev", spec)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, diagnostic)
	runtime.err = xerror.InvalidInput(xerror.RuntimeVariable)
	diagnostic, err = svc.ValidateScheduledPreflight(t.Context(), "org", "dev", spec)
	require.NoError(t, err)
	require.NotNil(t, diagnostic)
	require.NotEmpty(t, diagnostic.Code)
	runtime.err = nil
	diagnostic, err = svc.ValidateScheduledPreflight(t.Context(), "org", "dev", spec)
	require.NoError(t, err)
	require.Nil(t, diagnostic)
	require.Equal(t, 3, runtime.calls)
}

func TestDeploymentPreview_BaselineAvailability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, status string
		cause        error
	}{
		{"first", "no_deployment", nil},
		{"unreadable", "unavailable", repo.ErrPipelineVersionNotFound},
		{"canceled", "", context.Canceled},
		{"expired", "", context.DeadlineExceeded},
		{"resolution", "unavailable", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads int
			store := &fakeServicePipelineStore{findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*repo.PipelineVersion, error) {
				reads++
				require.Equal(t, "current", hash)
				return nil, tc.cause
			}}
			svc := service{pipelineStore: store, resolutions: deploymentresolutions.NewRepository()}
			current := &repo.PipelineDeployment{CurrentVersionSpecHash: "current"}
			if tc.name == "first" {
				current = nil
			}
			if tc.name == "resolution" {
				current.CurrentResolutionDigest = ptrString("retained")
			}
			baseline, err := svc.deploymentPreviewBaseline(t.Context(), &fakeDBTX{}, "org", "project", "dev", "users", current, DeployPipelineRequest{})
			if tc.status == "" {
				require.ErrorIs(t, err, tc.cause)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.status, baseline.Status)
			require.Empty(t, baseline.Targets)
			if tc.name == "first" || tc.name == "resolution" {
				require.Zero(t, reads)
			} else {
				require.Equal(t, 1, reads)
			}
		})
	}
}

func TestDeploymentPreview_CandidateFailures(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	for _, tc := range []struct {
		name  string
		want  error
		calls []string
	}{
		{"access", ErrDeploymentPreviewDenied, nil},
		{"blank", xerror.InvalidRequired(xerror.PipelineVersion), nil},
		{"version", context.Canceled, []string{"version"}},
		{"current", context.Canceled, []string{"version", "current"}},
		{"invalid", ErrDeploymentPreviewUnavailable, []string{"version", "current"}},
		{"resolver", context.DeadlineExceeded, []string{"version", "current"}},
		{"unbound", ErrDeploymentPreviewUnavailable, []string{"version", "current"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			resolver := &fakeDataSourceRefResolver{}
			if tc.name == "resolver" {
				resolver.err = context.DeadlineExceeded
			}
			store := &fakeServicePipelineStore{
				findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*repo.PipelineVersion, error) {
					calls = append(calls, "version")
					require.Equal(t, "candidate", hash)
					if tc.name == "version" {
						return nil, context.Canceled
					}
					raw := mustJSON(t, spec)
					if tc.name == "invalid" {
						raw = []byte("{")
					}
					return &repo.PipelineVersion{PipelineSlug: spec.Metadata.Slug, SpecHash: hash, SpecJSONB: raw}, nil
				},
				findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDeployment, error) {
					calls = append(calls, "current")
					if tc.name == "current" {
						return nil, context.Canceled
					}
					return nil, ErrPipelineDeploymentNotFound
				},
				deployFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, repo.DeployParams) (*repo.PipelineDeployment, error) {
					t.Fatal("preview deployed candidate")
					return nil, errFakeRepositoryMethodNotUsed
				},
			}
			svc := service{pipelineStore: store, txm: fakePipelineStoreTxManager{tx: &fakeDBTX{}}, dataSourceRefResolver: resolver}
			req := DeployPipelineRequest{SpecHash: " candidate ", PreviewAccess: func(context.Context, slug.Slug, slug.Slug, bool) error { t.Fatal("unresolved target"); return nil }}
			if tc.name == "access" {
				req.PreviewAccess = nil
			}
			if tc.name == "blank" {
				req.SpecHash = " "
			}
			preview, err := svc.PreviewDeployment(t.Context(), "org", "project", "dev", spec.Metadata.Slug, req)
			require.Nil(t, preview)
			require.True(t, xerror.Is(err, tc.want), "%v", err)
			require.Equal(t, tc.calls, calls)
			if tc.name == "resolver" || tc.name == "unbound" {
				require.Equal(t, 1, resolver.resolveCalls)
			} else {
				require.Zero(t, resolver.resolveCalls)
			}
		})
	}
}
