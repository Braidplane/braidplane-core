package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinecreations"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

type interruptedCreationPersistence struct {
	*creationMemoryRepo
	stage string
}

func (r interruptedCreationPersistence) Create(ctx context.Context, db postgres.DBTX, org, project slug.Slug, row *pipelinecreations.Row) (bool, error) {
	if r.stage == "insert" {
		return false, context.Canceled
	}
	return r.creationMemoryRepo.Create(ctx, db, org, project, row)
}

func (r interruptedCreationPersistence) Find(ctx context.Context, db postgres.DBTX, org, project, id slug.Slug) (*pipelinecreations.Row, error) {
	if r.stage == "readback" {
		return nil, context.Canceled
	}
	return r.creationMemoryRepo.Find(ctx, db, org, project, id)
}

func (r interruptedCreationPersistence) Update(context.Context, postgres.DBTX, slug.Slug, slug.Slug, *pipelinecreations.Row) (bool, error) {
	if r.stage == "concurrent" {
		return false, nil
	}
	return false, context.Canceled
}

func TestCreationPersistenceFailurePreventsQueueing(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"insert", "readback", "update"} {
		t.Run(stage, func(t *testing.T) {
			svc, repo, _, producer, _ := creationFixture(t, allowAuthorizationService{})
			svc.repo = interruptedCreationPersistence{repo, stage}
			created, err := svc.Create(t.Context(), "acme", "project", "alice", model.UserEventActor("alice"), testPipelineSpec())
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, created)
			require.Empty(t, producer.publishArgs.CreationSlug)
		})
	}
}

func TestCreationPersistencePreservesRecordedPublication(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"update", "concurrent", "plain Git result", "corrupt result", "invalid source", "revoked attempt", "missing project", "existence lookup", "missing member", "retry authority"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			svc, repo, store, producer, _ := creationFixture(t, allowAuthorizationService{})
			spec := testPipelineSpec()
			created, err := svc.Create(ctx, "acme", "project", "alice", model.UserEventActor("alice"), spec)
			require.NoError(t, err)
			args := producer.publishArgs
			completion := pipelinegit.ProposalCompletion{
				CreationSlug:     created.Slug,
				OrganizationSlug: "acme",
				ProjectSlug:      "project",
				PipelineSlug:     spec.Metadata.Slug,
				MemberSlug:       "alice",
				PublishAttemptID: args.PublishAttemptID,
				DraftSpecHash:    args.DraftSpecHash,
				Authority:        args.Authority,
				BranchName:       args.BranchName,
				BranchHeadSHA:    "synthetic-head",
				Provider:         "github",
				ProposalID:       "42",
				ProposalURL:      "https://github.com/customer/repo/pull/42",
				ProposalState:    "open",
			}
			switch stage {
			case "update", "concurrent":
				svc.repo = interruptedCreationPersistence{repo, stage}
			case "plain Git result":
				completion.Provider = "git"
			case "corrupt result":
				repo.row.Status = "proposal_open"
				repo.row.Result = []byte("{")
			case "invalid source":
				args.Content = []byte("metadata: [")
				repo.row.Request = mustJSON(t, args)
			case "revoked attempt":
				args.Delegated = true
				repo.row.Request = mustJSON(t, args)
				require.NoError(t, svc.AuthorizeProposalPublish(ctx, args))
				repo.row.Status = "publish_failed"
			case "missing project":
				svc.projects = fakeProjectBackendService{err: context.Canceled}
			case "existence lookup":
				store.existsFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug) (bool, error) { return false, context.Canceled }
			case "missing member":
				args.MemberSlug = ""
			case "retry authority":
				repo.row.Status = "publish_failed"
				args.Delegated = true
				repo.row.Request = mustJSON(t, args)
			}
			before := *repo.row
			before.Request = append([]byte(nil), repo.row.Request...)
			before.Result = append([]byte(nil), repo.row.Result...)
			switch stage {
			case "invalid source", "corrupt result":
				detail, err := svc.Get(ctx, "acme", "project", "", created.Slug)
				require.Error(t, err)
				require.Nil(t, detail)
				if stage == "corrupt result" {
					var syntax *json.SyntaxError
					require.ErrorAs(t, svc.CompleteProposal(ctx, completion), &syntax)
				}
			case "revoked attempt", "missing project":
				require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, args), ErrPipelineProposalAuthorityDenied)
			case "existence lookup":
				require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, args), context.Canceled)
			case "missing member":
				require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, args), ErrPipelineProposalAuthorityDenied)
			case "retry authority":
				producer.publishArgs.CreationSlug = ""
				_, err := svc.Create(ctx, "acme", "project", "alice", model.UserEventActor("alice"), spec)
				require.ErrorIs(t, err, ErrPipelineProposalAuthorityDenied)
				require.Empty(t, producer.publishArgs.CreationSlug)
			case "update":
				require.ErrorIs(t, svc.CompleteProposal(ctx, completion), context.Canceled)
			case "concurrent":
				require.ErrorIs(t, svc.CompleteProposal(ctx, completion), ErrPipelineProposalAuthorityDenied)
			case "plain Git result":
				require.ErrorIs(t, svc.CompleteProposal(ctx, completion), pipelinegit.ErrProposalAuthorityInvalid)
			}
			require.Equal(t, before, *repo.row)
		})
	}
}

func TestCreationPersistenceListRejectsInvalidCursorBeforeRead(t *testing.T) {
	t.Parallel()
	svc, repo, _, _, _ := creationFixture(t, allowAuthorizationService{})
	calls := 0
	repo.list = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, model.ListRequest) ([]*pipelinecreations.Row, error) {
		calls++
		return nil, context.Canceled
	}
	page, err := svc.List(t.Context(), "acme", "project", "", model.ListRequest{Limit: 1, Cursor: "invalid cursor"})
	require.ErrorContains(t, err, "invalid creation cursor")
	require.Nil(t, page)
	require.Zero(t, calls)
	page, err = svc.List(t.Context(), "acme", "project", "", model.ListRequest{Limit: 1})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, page)
	require.Equal(t, 1, calls)
}
