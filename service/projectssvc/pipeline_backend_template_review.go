package projectssvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

// PipelineBackendTemplateReview identifies the project and source revision of a proposed repository creation.
type PipelineBackendTemplateReview struct {
	Digest          string
	PipelineDir     string
	ReplacesBackend bool
}

type pipelineBackendTemplateReviewer interface {
	SupportsPipelineBackendTemplateReview() bool
	ReviewPipelineBackendTemplate(context.Context, slug.Slug, slug.Slug, model.SetProjectPipelineBackend) (PipelineBackendTemplateReview, error)
}

func (d ServiceWithLogging) SupportsPipelineBackendTemplateReview() bool {
	reviewer, ok := d._base.(pipelineBackendTemplateReviewer)
	return ok && reviewer.SupportsPipelineBackendTemplateReview()
}

func (s *service) SupportsPipelineBackendTemplateReview() bool {
	return s.repositoryManager != nil && s.dataSourcesService != nil &&
		s.remoteGitExecutor != nil && s.remoteGitMaxBytes > 0
}

func (d ServiceWithLogging) ReviewPipelineBackendTemplate(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (PipelineBackendTemplateReview, error) {
	reviewer, ok := d._base.(pipelineBackendTemplateReviewer)
	if !ok {
		return PipelineBackendTemplateReview{}, xerror.ExecutionUnavailable().Detail("repository template review is unavailable")
	}
	return reviewer.ReviewPipelineBackendTemplate(ctx, org, project, params)
}

func (s *service) ReviewPipelineBackendTemplate(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (PipelineBackendTemplateReview, error) {
	selection, err := s.reviewPipelineBackendTemplate(ctx, org, project, params)
	return selection.review, err
}

type backendTemplateSelection struct {
	review            PipelineBackendTemplateReview
	backend           resolvedProjectPipelineBackend
	credentialVersion string
	sourceVersion     string
	execution         pipelinegit.ReviewedBackendExecution
}

func (s *service) reviewPipelineBackendTemplate(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (backendTemplateSelection, error) {
	if !s.SupportsPipelineBackendTemplateReview() {
		return backendTemplateSelection{}, xerror.ExecutionUnavailable().Detail("repository template review is unavailable")
	}
	owner, name, err := templateRepositoryTarget(params.ProviderOwner, params.RepositoryName)
	if err != nil {
		return backendTemplateSelection{}, err
	}
	branch, err := validateTrackedBranch(params.TrackedBranch)
	if err != nil {
		return backendTemplateSelection{}, err
	}
	directory, err := validatePipelineDir(params.PipelineDir)
	if err != nil {
		return backendTemplateSelection{}, err
	}
	current, err := s.GetProject(ctx, org, project)
	if err != nil {
		return backendTemplateSelection{}, err
	}
	source, err := s.dataSourcesService.FindBySlug(ctx, org, params.DataSourceSlug)
	if err != nil {
		return backendTemplateSelection{}, err
	}
	if source == nil || !source.IsActive {
		return backendTemplateSelection{}, ErrPipelineBackendDataSourceUnavailable
	}
	if source.ReadOnly {
		return backendTemplateSelection{}, ErrPipelineBackendReadOnly
	}
	if source.Type != model.DataSourceTypeGithub {
		return backendTemplateSelection{}, pipelinegit.ErrRepositoryBootstrapUnsupported
	}
	var config gitconnector.ProviderConfig
	if err := json.Unmarshal(source.Config, &config); err != nil {
		return backendTemplateSelection{}, xerror.Unexpected().With(err)
	}
	if config.Repository.ID != "" {
		return backendTemplateSelection{}, pipelinegit.ErrRepositoryBootstrapUnsupported.WithPublicDetail("The selected GitHub App connection is bound to an existing repository.")
	}
	if strings.TrimSpace(config.Repository.WebURL) == "" {
		return backendTemplateSelection{}, ErrPipelineBackendDataSourceUnavailable
	}
	if source.Credential == nil || source.Credential.Kind != credentialssvc.CredentialKindStaticSecret || source.Credential.Status != credentialssvc.CredentialStatusActive {
		return backendTemplateSelection{}, xerror.InvalidCredentials().Detail("repository template review requires an active static GitHub credential")
	}
	version := credentialssvc.RuntimeCredentialVersion(source.Credential.Slug, source.Credential.UpdatedAt)
	sourceVersion := backendTemplateSourceVersion(source)
	digest := fmt.Appendf(nil, "%q|%q|%d|%d|%q|%q|%q|%q|%q|%q|%q",
		org, project, current.CreatedAt.UnixNano(), current.UpdatedAt.UnixNano(), params.DataSourceSlug, sourceVersion,
		strings.ToLower(owner), strings.ToLower(name), branch, directory, model.PipelineRepositoryTemplateVersion)
	return backendTemplateSelection{
		review: PipelineBackendTemplateReview{
			Digest:          fmt.Sprintf("sha256:%x", sha256.Sum256(digest)),
			PipelineDir:     directory,
			ReplacesBackend: current.PipelineBackend != nil,
		},
		backend: resolvedProjectPipelineBackend{
			expectedProjectUpdatedAt: &current.UpdatedAt,
			dataSourceSlug:           params.DataSourceSlug,
			provider:                 source.Type,
			repo:                     repostore.NormalizeRemoteURL(config.Repository.WebURL),
			trackedBranch:            branch,
			pipelineDir:              directory,
		},
		credentialVersion: version,
		sourceVersion:     sourceVersion,
		execution: pipelinegit.ReviewedBackendExecution{
			Org: org, Project: project, Source: params.DataSourceSlug, Credential: source.Credential.Slug,
			ProjectUpdatedAt: &current.UpdatedAt, SourceUpdatedAt: source.UpdatedAt,
			CredentialUpdatedAt: source.Credential.UpdatedAt, ConnectionRevision: source.ConnectionRevision,
		},
	}, nil
}

func backendTemplateSourceVersion(source *datasourcessvc.DataSource) string {
	if source == nil || !source.IsActive || source.ReadOnly || source.Credential == nil ||
		source.Credential.Kind != credentialssvc.CredentialKindStaticSecret || source.Credential.Status != credentialssvc.CredentialStatusActive {
		return ""
	}
	return fmt.Sprintf("%s|%d|%d|%d|%s|%s", source.Type, source.CreatedAt.UnixNano(), source.UpdatedAt.UnixNano(),
		source.ConnectionRevision, model.GitConfigurationHash(source.Config),
		credentialssvc.RuntimeCredentialVersion(source.Credential.Slug, source.Credential.UpdatedAt))
}

func (s *service) applyReviewedPipelineBackendTemplate(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (*model.Project, error) {
	if params.Mode != model.SetProjectPipelineBackendModeCreateFromTemplate || params.ExpectedProjectUpdatedAt != nil || params.ExpectedRepository != "" {
		return nil, xerror.ValidationFailed().Detail("template_review_digest can confirm only the reviewed repository template creation")
	}
	selection, err := s.reviewPipelineBackendTemplate(ctx, org, project, params)
	if err != nil {
		return nil, err
	}
	if params.TemplateReviewDigest != selection.review.Digest {
		return nil, ErrPipelineBackendProjectChanged.WithPublicDetail("The project, source, or repository target changed. Request a new template review.")
	}
	verifySource := func(ctx context.Context) error {
		source, err := s.dataSourcesService.FindBySlug(ctx, org, params.DataSourceSlug)
		if err != nil {
			return err
		}
		if backendTemplateSourceVersion(source) != selection.sourceVersion {
			return ErrPipelineBackendDataSourceChanged
		}
		return nil
	}
	ctx = pipelinegit.WithReviewedBackendExecution(ctx, selection.execution)
	ctx = providercall.WithCheck(ctx, verifySource)
	ctx = datasourcessvc.WithGitExecutionCredentialCheck(ctx, selection.credentialVersion, func(ctx context.Context, actual string) error {
		if actual != selection.credentialVersion {
			return ErrPipelineBackendDataSourceChanged
		}
		return verifySource(ctx)
	})
	backend := selection.backend
	backend.verifyTemplateSource = verifySource
	return s.createProjectPipelineBackend(ctx, org, project, params, backend)
}
