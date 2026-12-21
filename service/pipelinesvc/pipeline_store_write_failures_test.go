package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/pipelinecreations"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func TestPipelineStoreFailures_DraftWriteStopsAtFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		deleting bool
		stages   []string
	}{
		{"save", false, []string{"spec", "draft", "upsert", "flag"}},
		{"discard", true, []string{"delete", "remaining", "flag"}},
	} {
		for i, stage := range tc.stages {
			t.Run(tc.name+"/"+stage, func(t *testing.T) {
				failure := errFakeRepositoryMethodNotUsed
				var calls []string
				record := func(name string) error {
					calls = append(calls, name)
					if stage == name {
						return failure
					}
					return nil
				}
				pipeline := testPipelineSpec()
				version := int64(42)
				store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{
					findSpecFn: func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
						return &repo.PipelineSpec{CurrentVersionID: &version}, record("spec")
					},
					findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
						return &repo.PipelineDraft{}, record("draft")
					},
					upsertDraftFn: func(_ context.Context, _, member slug.Slug, p repo.UpsertDraftParams) (*repo.PipelineDraft, error) {
						require.Equal(t, slug.Slug("editor"), member)
						require.Equal(t, &version, p.BasedOnVersionID)
						require.Equal(t, pipelineDraftStateEditing, p.DraftState)
						return nil, record("upsert")
					},
					deleteDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) error { return record("delete") },
					findAnyDraftFn: func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
						if err := record("remaining"); err != nil {
							return nil, err
						}
						return nil, repo.ErrPipelineReferenceNotFound
					},
					setHasDraftFn: func(_ context.Context, _, id slug.Slug, present bool) error {
						require.Equal(t, pipeline.Metadata.Slug, id)
						require.Equal(t, !tc.deleting, present)
						return record("flag")
					},
				}}
				var err error
				if tc.deleting {
					err = store.DeleteDraft(t.Context(), "org", "project", pipeline.Metadata.Slug, "editor")
				} else {
					err = store.SaveDraft(t.Context(), "org", "project", "editor", pipeline, nil)
				}
				require.ErrorIs(t, err, failure)
				require.Equal(t, tc.stages[:i+1], calls)
			})
		}
	}
}

func TestPipelineStoreFailures_PublishContinuity(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	raw, err := json.Marshal(spec)
	require.NoError(t, err)
	failure := errFakeRepositoryMethodNotUsed
	for _, tc := range []struct {
		name              string
		lockErr, draftErr error
		want              string
	}{
		{"lock", failure, nil, "before queue publish"},
		{"source", nil, nil, "no source path"},
		{"draft", nil, failure, "before queue publish"},
		{"hash", nil, nil, "conflict"},
		{"version", nil, nil, "conflict"},
		{"malformed", nil, nil, "validate pipeline draft"},
		{"identity", nil, nil, "draft slug mismatch"},
		{"base", nil, nil, "no base ref"},
		{"queue", nil, nil, "queue pipeline draft publish state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := spec.Metadata.Slug
			current, old := int64(8), int64(7)
			row := &repo.PipelineSpec{CurrentVersionID: &current, CurrentVersionSpecHash: ptrString("current"), SourcePath: ptrString("users.pipeline.yaml"), SourceRef: ptrString("main")}
			draft := &repo.PipelineDraft{BasedOnVersionID: &current, SpecJSONB: raw}
			var expected *string
			switch tc.name {
			case "source":
				row.SourcePath = nil
			case "hash":
				expected = ptrString("previous")
			case "version":
				draft.BasedOnVersionID = &old
			case "malformed":
				draft.SpecJSONB = []byte("{")
			case "identity":
				id = "other"
			case "base":
				row.SourceRef = nil
			case "queue":
				draft.BasedOnVersionID = &old
				expected = ptrString("current")
			}
			read, queued := false, false
			store := pipelineStore{repo: &fakePipelineReferenceRepo{
				findSpecForUpdateFn: func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) { return row, tc.lockErr },
				findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
					read = true
					return draft, tc.draftErr
				},
				queueDraftPublishFn: func(_ context.Context, _ slug.Slug, p repo.QueueDraftPublishParams) error {
					queued = true
					require.Equal(t, pipelineDraftStatePublishQueued, p.DraftState)
					require.Equal(t, row.SourceRef, p.BaseRef)
					return failure
				},
			}}
			req, err := prepareGitDraftPublish(&store, t.Context(), &fakeDBTX{}, "org", "project", id, "editor", nil, expected, false)
			require.Nil(t, req)
			if tc.want == "conflict" {
				var conflict *PipelineDraftConflictError
				require.ErrorAs(t, err, &conflict)
				require.True(t, conflict.DraftPreserved)
				require.True(t, conflict.CanOverwrite)
				require.Equal(t, draft.BasedOnVersionID, conflict.DraftBasedOnVersionID)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
			require.Equal(t, tc.name != "source" && tc.lockErr == nil, read)
			require.Equal(t, tc.name == "queue", queued)
		})
	}
}

func TestPipelineStoreFailures_LateProposalResults(t *testing.T) {
	t.Parallel()
	failure := errFakeRepositoryMethodNotUsed
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"stale", repo.ErrPipelineDraftAttemptStale}, {"deleted", repo.ErrPipelineReferenceNotFound}, {"storage", failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts []string
			store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{
				failDraftPublishFn: func(_ context.Context, _ slug.Slug, p repo.FailDraftPublishParams) error {
					attempts = append(attempts, p.PublishAttemptID)
					return tc.cause
				},
				failDraftProposalRefreshFn: func(_ context.Context, _ slug.Slug, p repo.FailDraftProposalRefreshParams) error {
					attempts = append(attempts, p.RefreshAttemptID)
					return tc.cause
				},
				refreshDraftProposalFn: func(_ context.Context, _ slug.Slug, p repo.RefreshDraftProposalParams) error {
					attempts = append(attempts, p.RefreshAttemptID)
					return tc.cause
				},
			}}
			for _, err := range []error{
				store.FailProposal(t.Context(), pipelinegit.ProposalFailure{PublishAttemptID: "publish"}),
				store.FailProposalRefresh(t.Context(), pipelinegit.ProposalRefreshFailure{RefreshAttemptID: "refresh"}),
				store.CompleteProposalRefresh(t.Context(), pipelinegit.ProposalRefreshCompletion{RefreshAttemptID: "complete"}),
			} {
				switch tc.name {
				case "stale":
					require.NoError(t, err)
				case "deleted":
					require.True(t, xerror.Is(err, ErrPipelineDraftNotFound))
				default:
					require.ErrorIs(t, err, failure)
				}
			}
			require.Equal(t, []string{"publish", "refresh", "complete"}, attempts)
		})
	}
}

func TestPipelineStoreFailures_RefreshRequiresExistingProposal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		read, write, want error
	}{
		{"missing", repo.ErrPipelineReferenceNotFound, nil, ErrPipelineDraftNotFound},
		{"read", context.Canceled, nil, context.Canceled},
		{"blank", nil, nil, xerror.InvalidInput(xerror.Pipeline)},
		{"removed", nil, repo.ErrPipelineReferenceNotFound, ErrPipelineDraftNotFound},
		{"queue", nil, context.Canceled, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queued := false
			store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{
				findDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDraft, error) {
					id := " 42 "
					if tc.name == "blank" {
						id = " "
					}
					return &repo.PipelineDraft{ProposalID: &id}, tc.read
				},
				queueDraftProposalRefreshFn: func(_ context.Context, _ slug.Slug, p repo.QueueDraftProposalRefreshParams) error {
					queued = true
					require.Equal(t, "42", p.ProposalID)
					require.NotEmpty(t, p.RefreshAttemptID)
					return tc.write
				},
			}}
			req, err := store.PrepareGitProposalRefresh(t.Context(), "org", "project", "users", "editor")
			require.Nil(t, req)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.write != nil, queued)
		})
	}
}

func TestPipelineStoreFailures_MissingRecords(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	refs := &fakePipelineReferenceRepo{
		projectEnvironmentProtectionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
			return nil, xerror.NotFound(xerror.ProjectEnvironment)
		},
		deployFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, repo.DeployParams) (*repo.PipelineDeployment, error) {
			return nil, repo.ErrPipelineDeploymentNotFound
		},
	}
	store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: refs}
	spec := testPipelineSpec()
	id := spec.Metadata.Slug
	exists, err := store.Exists(ctx, "org", "project", id)
	require.NoError(t, err)
	require.False(t, exists)
	require.ErrorIs(t, store.SaveDraft(ctx, "org", "project", "editor", spec, nil), ErrPipelineNotFound)
	_, err = store.PrepareGitDraftPublish(ctx, "org", "project", id, "editor", nil, nil, false)
	require.ErrorIs(t, err, ErrPipelineNotFound)
	_, err = store.FindDraft(ctx, "org", "project", id, "editor")
	require.ErrorIs(t, err, ErrPipelineDraftNotFound)
	_, err = store.ProjectEnvironmentProtection(ctx, "org", "project", "dev")
	require.ErrorIs(t, err, ErrProjectEnvironmentNotFound)
	_, err = store.FindDeployment(ctx, "org", "project", "dev", id)
	require.ErrorIs(t, err, ErrPipelineDeploymentNotFound)
	_, err = store.Deploy(ctx, "org", "project", "dev", repo.DeployParams{PipelineSlug: id})
	require.ErrorIs(t, err, ErrPipelineDeploymentNotFound)
	refs.findSpecFn = func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) { return nil, context.Canceled }
	exists, err = store.Exists(ctx, "org", "project", id)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, exists)
	refs.findSpecFn = func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
		return &repo.PipelineSpec{Slug: id, SourcePath: ptrString("users.pipeline.yaml")}, nil
	}
	exists, err = store.Exists(ctx, "org", "project", id)
	require.NoError(t, err)
	require.True(t, exists)
	_, err = store.PrepareGitDraftPublish(ctx, "org", "project", id, "editor", nil, nil, false)
	require.ErrorIs(t, err, ErrPipelineDraftNotFound)
}

func TestPipelineStoreFailures_CreationPreconditions(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"invalid", "exists", "disconnected", "directory", "authority", "queue"} {
		t.Run(name, func(t *testing.T) {
			svc, rows, store, producer, project := creationFixture(t, allowAuthorizationService{})
			spec := testPipelineSpec()
			want := context.Canceled
			switch name {
			case "invalid":
				spec.Steps = nil
			case "exists":
				store.existsFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug) (bool, error) { return false, context.Canceled }
			case "disconnected":
				project.PipelineBackend = nil
				want = ErrPipelineGitSourceRequired
			case "directory":
				project.PipelineBackend.PipelineDir = "../outside"
				want = ErrPipelineGitSourceRequired
			case "authority":
				store.resolveProposalAuthorityFn = func(context.Context, slug.Slug, slug.Slug) (model.PipelineProposalAuthority, error) {
					return model.PipelineProposalAuthority{}, context.Canceled
				}
			case "queue":
				producer.err = context.Canceled
			}
			receipt, err := svc.QueueCreation(t.Context(), "org", "project", "alice", model.UserEventActor("alice"), spec)
			require.Zero(t, receipt)
			if name == "invalid" {
				require.Error(t, err)
			} else {
				require.ErrorIs(t, err, want)
			}
			if name != "queue" {
				require.Nil(t, rows.row)
				require.Zero(t, producer.publishArgs)
			}
		})
	}
}

func TestPipelineStoreFailures_CreationCannotPublishMissingOrCorruptRequest(t *testing.T) {
	t.Parallel()
	svc, rows, _, producer, _ := creationFixture(t, allowAuthorizationService{})
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	spec := testPipelineSpec()
	receipt, err := svc.QueueCreation(ctx, "org", "project", "alice", actor, spec)
	require.NoError(t, err)
	args := producer.publishArgs
	require.Equal(t, receipt.Slug, args.CreationSlug)
	require.Equal(t, "publish_queued", receipt.Status)
	completion := pipelinegit.ProposalCompletion{CreationSlug: receipt.Slug, MemberSlug: "alice", PipelineSlug: spec.Metadata.Slug, OrganizationSlug: "org", ProjectSlug: "project", PublishAttemptID: args.PublishAttemptID}
	failure := pipelinegit.ProposalFailure{CreationSlug: receipt.Slug, MemberSlug: "alice", PipelineSlug: spec.Metadata.Slug, OrganizationSlug: "org", ProjectSlug: "project", PublishAttemptID: "stale"}
	require.ErrorIs(t, svc.FailProposal(ctx, failure), ErrPipelineProposalAuthorityDenied)
	rows.row.Request = []byte("{")
	require.Error(t, svc.AuthorizeProposalPublish(ctx, args))
	require.Error(t, svc.CompleteProposal(ctx, completion))
	_, err = svc.QueueCreation(ctx, "org", "project", "alice", actor, spec)
	require.Error(t, err)
	require.Equal(t, "publish_queued", rows.row.Status)
	require.Empty(t, rows.row.Result)
	rows.row = nil
	require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, args), ErrPipelineProposalAuthorityDenied)
	require.ErrorIs(t, svc.CompleteProposal(ctx, completion), pipelinecreations.ErrNotFound)
	require.ErrorIs(t, svc.FailProposal(ctx, failure), pipelinecreations.ErrNotFound)
	_, err = svc.Get(ctx, "org", "project", "alice", receipt.Slug)
	require.ErrorIs(t, err, pipelinecreations.ErrNotFound)
}
