package pipelinesvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func TestDraftGitHubPublicationRequiresCapturedBinding(t *testing.T) {
	t.Parallel()
	delegated := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "acme", User: "editor", PrincipalID: "member:1"}, authorization.DelegationScopeKeys(authorization.SourceDelegatedUser), func(context.Context, postgres.DBTX) error { return nil })
	authority := testProposalAuthority()
	authority.AuthoritySource = "github_app_installation"
	store := &fakeServicePipelineStore{prepareGitDraftPublishFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, *string, *string, bool) (*GitDraftPublishRequest, error) {
		return &GitDraftPublishRequest{ProjectSlug: "data", PipelineSlug: "orders", MemberSlug: "editor", PublishAttemptID: "publish", Authority: authority}, nil
	}}
	producer := &countingDraftProposalProducer{}
	txm := &recordingPipelineGitTxManager{}
	svc := &service{txm: txm, pipelineStore: store, projectBackend: fakeProjectBackendService{}, pipelineGitProducer: producer}
	err := svc.QueueDraftPublication(delegated, "acme", "data", "orders", "editor", model.UserEventActor("editor"), nil, false)
	require.ErrorIs(t, err, ErrPipelineProposalAuthorityDenied)
	require.ErrorIs(t, txm.rollbackErr, ErrPipelineProposalAuthorityDenied)
	require.Zero(t, producer.publish)
	require.Zero(t, producer.refresh)
}

func TestDraftCatalogDiscardsPartialMemberResults(t *testing.T) {
	t.Parallel()
	store := &fakeServicePipelineStore{
		listFn: func(context.Context, slug.Slug, slug.Slug, model.ListRequest) ([]*pipelinesrepo.PipelineSpec, error) {
			return []*pipelinesrepo.PipelineSpec{{Slug: "orders"}, {Slug: "payments"}}, nil
		},
		findDraftFn: func(_ context.Context, _, _, pipeline, member slug.Slug) (*pipelinesrepo.PipelineDraft, error) {
			require.Equal(t, slug.Slug("editor"), member)
			if pipeline == "orders" {
				return &pipelinesrepo.PipelineDraft{}, nil
			}
			return nil, context.Canceled
		},
	}
	svc := &service{pipelineStore: store}
	page, err := svc.List(t.Context(), "acme", "data", "editor", model.ListRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, page.Items)
	store.listFn = func(context.Context, slug.Slug, slug.Slug, model.ListRequest) ([]*pipelinesrepo.PipelineSpec, error) {
		return nil, context.DeadlineExceeded
	}
	page, err = svc.List(t.Context(), "acme", "data", "editor", model.ListRequest{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, page.Items)
}
