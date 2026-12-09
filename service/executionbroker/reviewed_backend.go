package executionbroker

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

const (
	kindReviewedBackendBootstrap = "reviewed_backend_template_bootstrap"
	kindReviewedBackendSnapshot  = "reviewed_backend_template_snapshot"
	kindReviewedBackendCleanup   = "reviewed_backend_template_cleanup"
)

func reviewedBackendRepositoryKind(action string) string {
	switch action {
	case pipelinegit.RepositoryActionBootstrap:
		return kindReviewedBackendBootstrap
	case pipelinegit.RepositoryActionDelete:
		return kindReviewedBackendCleanup
	default:
		return ""
	}
}

func bindReviewedBackendExecution(ctx context.Context, tx postgres.DBTX, id uuid.UUID, org, source slug.Slug, auth datasourcessvc.GitExecutionAuth, reviewed *pipelinegit.ReviewedBackendExecution) error {
	if reviewed == nil || org != reviewed.Org || source != reviewed.Source || auth.GitDataSourceSlug != source.String() ||
		auth.DataSourceType != model.DataSourceTypeGithub || !auth.GitWritable || auth.GitCredentialSlug != reviewed.Credential.String() {
		return pipelinegit.ErrReviewedBackendExecutionStale
	}
	revision, err := time.Parse(time.RFC3339Nano, auth.GitCredentialRevision)
	if err != nil || !revision.Equal(reviewed.CredentialUpdatedAt) {
		return pipelinegit.ErrReviewedBackendExecutionStale
	}
	bound, err := requestrepo.New().BindReviewedBackend(ctx, tx, id, requestrepo.ReviewedBackendTarget{
		Org: org, Project: reviewed.Project, Source: source, Credential: reviewed.Credential,
		ProjectUpdatedAt: reviewed.ProjectUpdatedAt, SourceUpdatedAt: reviewed.SourceUpdatedAt,
		CredentialUpdatedAt: reviewed.CredentialUpdatedAt, ConnectionRevision: reviewed.ConnectionRevision,
	})
	if err != nil {
		return err
	}
	if !bound {
		return pipelinegit.ErrReviewedBackendExecutionStale
	}
	return nil
}

func (b *Broker) guardReviewedBackendExecution(ctx context.Context, id, claim uuid.UUID) context.Context {
	return providercall.WithCheck(ctx, func(ctx context.Context) error {
		allowed, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (bool, error) {
			return requestrepo.New().CheckReviewedBackendDispatch(ctx, db, id, claim)
		})
		if err != nil {
			return err
		}
		if !allowed {
			return pipelinegit.ErrReviewedBackendExecutionStale
		}
		return nil
	})
}
