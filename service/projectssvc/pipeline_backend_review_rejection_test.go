package projectssvc

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func TestBackendTemplateReviewRejectsUnavailableInputs(t *testing.T) {
	t.Parallel()
	failure := fmt.Errorf("read failed")
	for _, tc := range []struct {
		name   string
		change func(*backendReplacement)
		want   error
	}{
		{"missing owner", func(f *backendReplacement) { f.params.ProviderOwner = " " }, xerror.ValidationFailed()},
		{"invalid target", func(f *backendReplacement) { f.params.RepositoryName = ".." }, xerror.ValidationFailed()},
		{"empty branch", func(f *backendReplacement) { f.params.TrackedBranch = " " }, ErrPipelineBackendTrackedBranchInvalid},
		{"absolute directory", func(f *backendReplacement) { f.params.PipelineDir = "/jobs" }, xerror.InvalidInput(xerror.Project)},
		{"project lookup", func(f *backendReplacement) { f.lookupErr = failure }, failure},
		{"source lookup", func(f *backendReplacement) { f.sourceErr = failure }, failure},
		{"inactive", func(f *backendReplacement) { f.source.IsActive = false }, ErrPipelineBackendDataSourceUnavailable},
		{"read only", func(f *backendReplacement) { f.source.ReadOnly = true }, ErrPipelineBackendReadOnly},
		{"plain git", func(f *backendReplacement) { f.source.Type = model.DataSourceTypeGit }, pipelinegit.ErrRepositoryBootstrapUnsupported},
		{"invalid config", func(f *backendReplacement) { f.source.Config = []byte("{") }, xerror.Unexpected()},
		{"no remote", func(f *backendReplacement) { f.source.Config = []byte("{}") }, ErrPipelineBackendDataSourceUnavailable},
		{"missing credential", func(f *backendReplacement) { f.source.Credential = nil }, xerror.InvalidCredentials()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newBackendReplacement(t)
			f.params.Mode = model.SetProjectPipelineBackendModeCreateFromTemplate
			tc.change(f)
			review, err := ServiceWithLogging{_base: f.svc}.ReviewPipelineBackendTemplate(t.Context(), "acme", "sales", f.params)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, review)
			require.Zero(t, f.manager.bootstrapCalls)
		})
	}
}

type checkedTemplateManager struct {
	recordingRepositoryManager
	beforeCheck func()
}

func (m *checkedTemplateManager) BootstrapRepository(ctx context.Context, _ pipelinegit.RepositoryBootstrapOperation) (*pipelinegit.RepositoryBootstrapResult, error) {
	m.bootstrapCalls++
	m.beforeCheck()
	return nil, providercall.Check(ctx)
}

func TestBackendTemplateConfirmationRechecksSource(t *testing.T) {
	t.Parallel()
	failure := fmt.Errorf("source lookup failed")
	for _, tc := range []struct {
		name   string
		change func(*backendReplacement)
		want   error
	}{
		{"connection revised", func(f *backendReplacement) { f.source.ConnectionRevision++ }, ErrPipelineBackendDataSourceChanged},
		{"credential removed", func(f *backendReplacement) { f.source.Credential = nil }, ErrPipelineBackendDataSourceChanged},
		{"source unavailable", func(f *backendReplacement) { f.sourceErr = failure }, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newBackendReplacement(t)
			manager := &checkedTemplateManager{beforeCheck: func() { tc.change(f) }}
			f.svc.repositoryManager = manager
			f.params.Mode = model.SetProjectPipelineBackendModeCreateFromTemplate
			logged := ServiceWithLogging{_base: f.svc}
			require.True(t, logged.SupportsPipelineBackendTemplateReview())
			review, err := logged.ReviewPipelineBackendTemplate(t.Context(), "acme", "sales", f.params)
			require.NoError(t, err)
			require.True(t, review.ReplacesBackend)
			f.params.TemplateReviewDigest = review.Digest
			got, err := f.svc.SetProjectPipelineBackend(t.Context(), "acme", "sales", f.params)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Equal(t, 1, manager.bootstrapCalls)
			require.Nil(t, manager.deleted)
			require.Zero(t, f.executor.request)
		})
	}
}

func TestBackendTemplateCreationRejectsConflictingExpectations(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*backendReplacement)
		want   error
	}{
		{"adoption timestamp", func(f *backendReplacement) { f.params.ExpectedProjectUpdatedAt = &f.saved.UpdatedAt }, xerror.ValidationFailed()},
		{"digest with expected repository", func(f *backendReplacement) {
			f.params.TemplateReviewDigest = "review"
			f.params.ExpectedRepository = "github.com/acme/source"
		}, xerror.ValidationFailed()},
		{"credential lost after review", func(f *backendReplacement) { f.params.TemplateReviewDigest = "review"; f.source.Credential = nil }, xerror.InvalidCredentials()},
		{"bootstrap unavailable", func(f *backendReplacement) { f.svc.repositoryManager = nil }, xerror.ExecutionUnavailable()},
		{"unsupported provider", func(f *backendReplacement) { f.source.Type = model.DataSourceTypeGitlab }, pipelinegit.ErrRepositoryBootstrapUnsupported},
		{"invalid owner", func(f *backendReplacement) { f.params.ProviderOwner = "acme/team" }, xerror.ValidationFailed()},
		{"project unavailable", func(f *backendReplacement) { f.lookupErr = errUnexpectedProjectRepoCall }, errUnexpectedProjectRepoCall},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newBackendReplacement(t)
			f.params.Mode = model.SetProjectPipelineBackendModeCreateFromTemplate
			tc.change(f)
			got, err := f.svc.SetProjectPipelineBackend(t.Context(), "acme", "sales", f.params)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Zero(t, f.manager.bootstrapCalls)
		})
	}
}
