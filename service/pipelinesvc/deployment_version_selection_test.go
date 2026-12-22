package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
)

func TestDeploymentReviewInputsRejectBeforeLookup(t *testing.T) {
	t.Parallel()
	negative, revision := int64(-1), int64(2)
	digest := "reviewed"
	delegated := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "acme", User: "editor", PrincipalID: "member:1"}, authorization.DelegationScopeKeys(authorization.SourceDelegatedUser), func(context.Context, postgres.DBTX) error { return nil })
	invalid := xerror.InvalidInput(xerror.PipelineDeployment)
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		request DeployPipelineRequest
		want    error
	}{
		{"unreviewed delegation", delegated, DeployPipelineRequest{SpecHash: "abc"}, ErrDelegatedDeploymentReviewRequired},
		{"runtime inputs without review", t.Context(), DeployPipelineRequest{ResolveCurrentRuntimeInputs: true}, invalid},
		{"extra direct confirmation", t.Context(), DeployPipelineRequest{AdditionalProtectedEnvironmentConfirmations: []slug.Slug{"prod"}}, invalid},
		{"negative revision", t.Context(), DeployPipelineRequest{ExpectedRevision: &negative}, invalid},
		{"missing revision", t.Context(), DeployPipelineRequest{PreviewDigest: &digest}, invalid},
		{"missing access check", delegated, DeployPipelineRequest{PreviewDigest: &digest, ExpectedRevision: &revision}, ErrDeploymentPreviewDenied},
		{"blank version", t.Context(), DeployPipelineRequest{SpecHash: "  "}, xerror.InvalidRequired(xerror.PipelineVersion)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &service{}
			got, err := svc.Deploy(tc.ctx, "acme", "data", "prod", "sync", model.UserEventActor("editor"), tc.request)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
		})
	}
}

func TestVersionLookupFallbackRequiresExactMiss(t *testing.T) {
	t.Parallel()
	failure := context.DeadlineExceeded
	for _, tc := range []struct {
		name                               string
		specErr, exactErr, prefixErr, want error
	}{
		{"missing pipeline", ErrPipelineNotFound, nil, nil, ErrPipelineNotFound},
		{"lookup interrupted", nil, failure, nil, failure},
		{"ambiguous", nil, pipelinesrepo.ErrPipelineVersionNotFound, pipelinesrepo.ErrPipelineVersionAmbiguous, xerror.InvalidInput(xerror.PipelineVersion)},
		{"missing version", nil, pipelinesrepo.ErrPipelineVersionNotFound, pipelinesrepo.ErrPipelineVersionNotFound, ErrPipelineVersionNotFound},
		{"prefix interrupted", nil, pipelinesrepo.ErrPipelineVersionNotFound, failure, failure},
		{"unique prefix", nil, pipelinesrepo.ErrPipelineVersionNotFound, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := &pipelinesrepo.PipelineVersion{SpecHash: "abc123def", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))}
			var calls []string
			store := &fakeServicePipelineStore{
				findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineSpec, error) {
					return &pipelinesrepo.PipelineSpec{}, tc.specErr
				},
				findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*pipelinesrepo.PipelineVersion, error) {
					calls = append(calls, "exact "+hash)
					return nil, tc.exactErr
				},
				findVersionBySpecHashPrefixFn: func(_ context.Context, org, project, pipeline slug.Slug, hash string) (*pipelinesrepo.PipelineVersion, error) {
					require.Equal(t, []slug.Slug{"acme", "data", "sync"}, []slug.Slug{org, project, pipeline})
					calls = append(calls, "prefix "+hash)
					return version, tc.prefixErr
				},
			}
			svc := &service{pipelineStore: store}
			got, err := svc.GetVersion(t.Context(), "acme", "data", "sync", "abc123")
			require.ErrorIs(t, err, tc.want)
			if tc.want == nil {
				require.Equal(t, version.SpecHash, got.Summary.SpecHash)
				require.Equal(t, slug.Slug("sync"), got.Spec.Metadata.Slug)
			} else {
				require.Nil(t, got)
			}
			switch {
			case tc.specErr != nil:
				require.Empty(t, calls)
			case xerror.Is(tc.exactErr, failure):
				require.Equal(t, []string{"exact abc123"}, calls)
			default:
				require.Equal(t, []string{"exact abc123", "prefix abc123"}, calls)
			}
		})
	}
}

func TestDeploymentBaselineResolution(t *testing.T) {
	t.Parallel()
	missing := pipelinesrepo.ErrPipelineVersionNotFound
	for _, tc := range []struct {
		name, input, expected     string
		exactErr, prefixErr, want error
	}{
		{"empty", " ", "", nil, nil, xerror.InvalidRequired(xerror.PipelineVersion)},
		{"exact", " abcdef12 ", "abcdef12", nil, nil, nil},
		{"unique", " abc ", "abcdef12", missing, nil, nil},
		{"unknown remains a precondition", " deadbeef ", "deadbeef", missing, missing, nil},
		{"ambiguous", "abc", "", missing, pipelinesrepo.ErrPipelineVersionAmbiguous, xerror.InvalidInput(xerror.PipelineVersion)},
		{"store unavailable", "abc", "", context.Canceled, nil, context.Canceled},
		{"prefix unavailable", "abc", "", missing, context.Canceled, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := &pipelinesrepo.PipelineVersion{SpecHash: "abcdef12"}
			svc := &service{pipelineStore: &fakeServicePipelineStore{
				findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
					return version, tc.exactErr
				},
				findVersionBySpecHashPrefixFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
					require.ErrorIs(t, tc.exactErr, missing)
					return version, tc.prefixErr
				},
			}}
			got, err := svc.resolveExpectedDeploymentSpecHash(t.Context(), "acme", "data", "sync", tc.input)
			require.ErrorIs(t, err, tc.want)
			if tc.want != nil {
				require.Nil(t, got)
			} else {
				require.Equal(t, tc.expected, *got)
			}
		})
	}
}

func TestDeploymentReviewInputsHonorEnvironmentProtection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		lookupErr, want error
	}{
		{"missing environment", ErrProjectEnvironmentNotFound, ErrProjectEnvironmentNotFound},
		{"lookup interrupted", context.Canceled, context.Canceled},
		{"confirmation absent", nil, protectedenv.ErrConfirmationRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeServicePipelineStore{projectEnvironmentProtectionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
				return &model.ProjectEnvironmentProtection{Protected: true, EnvironmentSlug: "prod"}, tc.lookupErr
			}}
			svc := &service{pipelineStore: store, admission: testAdmissionService(), runtime: &fakePipelineRuntime{}}
			actor := model.UserEventActor("editor")
			_, err := svc.Deploy(t.Context(), "acme", "data", "prod", "sync", actor, DeployPipelineRequest{SpecHash: "deployed"})
			require.ErrorIs(t, err, tc.want)
			store.findDeploymentFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineDeployment, error) {
				return &pipelinesrepo.PipelineDeployment{CurrentVersionSpecHash: "deployed"}, nil
			}
			_, err = svc.StartRun(t.Context(), "acme", "data", "prod", "sync", nil, nil, actor, testRunSource(actor), nil)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestDeploymentReviewInputsStopBeforePointerWrite(t *testing.T) {
	t.Parallel()
	receipt := slug.Slug("candidate")
	empty := " "
	for _, tc := range []struct {
		name                               string
		request                            DeployPipelineRequest
		versionErr, syncErr, specErr, want error
	}{
		{name: "lookup interrupted", versionErr: context.Canceled, want: context.Canceled},
		{name: "blank baseline", request: DeployPipelineRequest{ExpectedCurrentSpecHash: &empty}, want: xerror.InvalidRequired(xerror.PipelineVersion)},
		{name: "ref synchronization interrupted", syncErr: context.Canceled, want: context.Canceled},
		{name: "missing proof source", request: DeployPipelineRequest{ProofReceiptSlug: &receipt}, specErr: ErrPipelineNotFound, want: ErrPipelineNotFound},
		{name: "receipt unavailable", request: DeployPipelineRequest{ProofReceiptSlug: &receipt}, want: ErrProofReceiptLinkMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version := &pipelinesrepo.PipelineVersion{ID: 8, SpecHash: "candidate", PipelineSlug: "sync", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))}
			store := &fakeServicePipelineStore{
				findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
					return version, tc.versionErr
				},
				findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineSpec, error) {
					return &pipelinesrepo.PipelineSpec{}, tc.specErr
				},
				deployFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, pipelinesrepo.DeployParams) (*pipelinesrepo.PipelineDeployment, error) {
					t.Fatal("failed preflight must not write a deployment")
					return nil, context.Canceled
				},
			}
			svc := &service{pipelineStore: store, txm: &recordingPipelineGitTxManager{}, admission: testAdmissionService(), proofLinks: newTestProofLinks()}
			if tc.syncErr != nil {
				svc.dataSourceRefResolver = &fakeDataSourceRefResolver{syncErr: tc.syncErr}
			}
			request := tc.request
			request.SpecHash = version.SpecHash
			got, err := svc.Deploy(t.Context(), "acme", "data", "dev", "sync", model.UserEventActor("editor"), request)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
		})
	}
}

type interruptedDeploymentProofRead struct{ noopProofLinks }

func (interruptedDeploymentProofRead) FindDeploymentLink(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*proofreceipts.LifecycleLink, error) {
	return nil, context.DeadlineExceeded
}

func TestDeploymentReviewInputsDistinguishProofStates(t *testing.T) {
	t.Parallel()
	deployment := &pipelinesrepo.PipelineDeployment{PipelineSlug: "sync", CurrentVersionSpecHash: "deployed", DeployedAt: time.Now().UTC()}
	store := &fakeServicePipelineStore{findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineDeployment, error) {
		return deployment, nil
	}}
	svc := &service{pipelineStore: store, txm: &recordingPipelineGitTxManager{}, proofLinks: interruptedDeploymentProofRead{}, executionClock: fixedClock{at: deployment.DeployedAt}}
	get := func() (*PipelineDeploymentDetail, error) {
		return svc.GetDeployment(t.Context(), "acme", "data", "dev", "sync")
	}
	got, err := get()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, got)
	link := &proofreceipts.LifecycleLink{Identifier: deploymentLinkIdentifier("sync", deployment), SpecHash: "deployed", RetainUntil: deployment.DeployedAt}
	svc.proofLinks = failingProofRunLinks{deployment: link}
	got, err = get()
	require.NoError(t, err)
	require.Equal(t, "expired", got.ProofLink.Status)
	link.RetainUntil = deployment.DeployedAt.Add(time.Hour)
	link.Superseded = true
	got, err = get()
	require.NoError(t, err)
	require.Equal(t, "superseded", got.ProofLink.Status)
}

func TestVersionLookupCatalogReadFailures(t *testing.T) {
	t.Parallel()
	store := &fakeServicePipelineStore{
		findSpecFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineSpec, error) {
			return &pipelinesrepo.PipelineSpec{Slug: "sync"}, nil
		},
		listVersionsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) ([]*pipelinesrepo.PipelineVersion, error) {
			return nil, context.DeadlineExceeded
		},
		listDeploymentsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) ([]*pipelinesrepo.PipelineDeployment, error) {
			return nil, context.DeadlineExceeded
		},
		findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
			return &pipelinesrepo.PipelineVersion{SpecHash: "deployed", SpecJSONB: []byte("{")}, nil
		},
	}
	svc := &service{pipelineStore: store}
	versions, err := svc.ListVersions(t.Context(), "acme", "data", "sync", nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, versions.Items)
	version, err := svc.GetVersion(t.Context(), "acme", "data", "sync", "deployed")
	require.ErrorContains(t, err, "decode pipeline version deployed")
	require.Nil(t, version)
	deployments, err := svc.ListDeployments(t.Context(), "acme", "data", "dev", nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, deployments.Items)
	store.projectEnvironmentEnabledFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug) (bool, error) { return false, context.Canceled }
	deployments, err = svc.ListDeployments(t.Context(), "acme", "data", "dev", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, deployments.Items)
}

func TestDeploymentBaselineConflictDoesNotRetryPointerWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		failure, want error
	}{
		{"revision conflict", pipelinesrepo.ErrPipelineDeploymentConflict, ErrPipelineDeploymentConflict},
		{"storage interrupted", context.Canceled, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := 0
			revision := int64(3)
			version := &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "candidate", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))}
			store := &fakeServicePipelineStore{
				findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
					return version, nil
				},
				deployFn: func(_ context.Context, _, _, _ slug.Slug, params pipelinesrepo.DeployParams) (*pipelinesrepo.PipelineDeployment, error) {
					writes++
					require.Equal(t, version.ID, params.VersionID)
					require.Equal(t, revision, *params.ExpectedRevision)
					return nil, tc.failure
				},
			}
			events := &fakePipelineEventRecorder{}
			svc := newCRUDTestServiceWithEvents(t, store, events)
			got, err := svc.Deploy(t.Context(), "acme", "data", "dev", "sync", model.UserEventActor("editor"), DeployPipelineRequest{SpecHash: version.SpecHash, ExpectedRevision: &revision})
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Equal(t, 1, writes)
			require.Empty(t, events.calls)
		})
	}
}
