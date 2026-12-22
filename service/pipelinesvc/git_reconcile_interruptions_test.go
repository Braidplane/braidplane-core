package pipelinesvc

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func TestGitReconcileRequiresImmutableSourceBeforeListing(t *testing.T) {
	t.Parallel()
	store := pipelineStore{}
	calls := 0
	files := &fakeRepoStore{listFilesFn: func(context.Context, string) ([]repostore.FileEntry, error) { calls++; return nil, context.Canceled }}
	params := ReconcileFromGitParams{SourceRef: ptrString(" ")}
	for range 2 {
		result, err := store.ReconcileFromGit(t.Context(), "org", "project", files, params)
		require.Nil(t, result)
		require.ErrorIs(t, err, ErrPipelineGitSourceRequired)
		params.SourceRef = ptrString("main")
	}
	require.Zero(t, calls)
	params.LastAppliedCommit = ptrString("commit")
	result, err := store.ReconcileFromGit(t.Context(), "org", "project", files, params)
	require.Nil(t, result)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestGitReconcileStopsAtFirstFailedWriteOrLookup(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	data := mustJSON(t, spec)
	stages := []string{"lock", "deleted", "restore", "reference", "hash", "commit", "create", "select", "sync", "list", "remove spec", "remove reference"}
	for i, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			var calls []string
			record := func(name string) error {
				calls = append(calls, name)
				if name == stage {
					return context.Canceled
				}
				return nil
			}
			files := &fakeRepoStore{listFilesFn: func(context.Context, string) ([]repostore.FileEntry, error) {
				return []repostore.FileEntry{{Path: "pipelines/README.md"}, {Path: "pipelines/users.pipeline.json"}}, nil
			}, readFileFn: func(_ context.Context, path string) ([]byte, error) {
				require.Equal(t, "pipelines/users.pipeline.json", path)
				return data, nil
			}}
			lookup := func(name string) func(context.Context, slug.Slug, slug.Slug, string) (*repo.PipelineVersion, error) {
				return func(context.Context, slug.Slug, slug.Slug, string) (*repo.PipelineVersion, error) {
					if err := record(name); err != nil {
						return nil, err
					}
					return nil, repo.ErrPipelineVersionNotFound
				}
			}
			store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{
				findSpecForUpdateFn: func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
					if err := record("lock"); err != nil {
						return nil, err
					}
					return nil, repo.ErrPipelineReferenceNotFound
				},
				findSpecDeletedAtFn: func(context.Context, slug.Slug, slug.Slug) (time.Time, bool, error) {
					return time.Time{}, true, record("deleted")
				},
				restoreSpecFn: func(context.Context, slug.Slug, slug.Slug) error { return record("restore") },
				upsertFn: func(context.Context, slug.Slug, repo.UpsertParams) (*repo.PipelineReference, error) {
					return &repo.PipelineReference{}, record("reference")
				},
				findVersionBySpecHashFn: lookup("hash"), findVersionByCommitSHAFn: lookup("commit"),
				createVersionFn: func(_ context.Context, _ slug.Slug, p repo.CreateVersionParams) (*repo.PipelineVersion, error) {
					require.Equal(t, "commit", *p.GitCommitSHA)
					return &repo.PipelineVersion{ID: 27}, record("create")
				},
				setCurrentVersionFn: func(_ context.Context, _, _ slug.Slug, id int64) error {
					require.Equal(t, int64(27), id)
					return record("select")
				},
				listSpecsFn: func(context.Context, slug.Slug, model.ListRequest) ([]*repo.PipelineSpec, error) {
					return []*repo.PipelineSpec{{Slug: "orphan"}}, record("list")
				},
				deleteSpecFn: func(_ context.Context, _, id, _ slug.Slug) error {
					require.Equal(t, slug.Slug("orphan"), id)
					return record("remove spec")
				},
				deleteFn: func(_ context.Context, _, id slug.Slug) error {
					require.Equal(t, slug.Slug("orphan"), id)
					return record("remove reference")
				},
			}}
			params := ReconcileFromGitParams{SourceRef: ptrString("main"), LastAppliedCommit: ptrString(" commit "), syncRefs: func(context.Context, *pipelinespec.Pipeline) error { return record("sync") }}
			result, err := store.ReconcileFromGit(t.Context(), "org", "project", files, params)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, stages[:i+1], calls)
			require.Equal(t, 1, result.Scanned)
			require.Equal(t, 1, result.Failed)
		})
	}
}

func TestDraftRebaseUsesCanonicalHashesWithoutMatchingJSONBytes(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	hash := fmt.Sprintf("%x", sha256.Sum256(mustJSON(t, spec)))
	id := int64(9)
	for _, tc := range []struct {
		name, stored, current, base string
		version                     *int64
		conflict                    bool
	}{
		{"stored hash", hash, "current", "old", &id, false},
		{"version hash", "stored", hash, "old", &id, false},
		{"unversioned match", hash, "current", "current", nil, false},
		{"unversioned conflict", "stored", "current", "current", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			written := false
			store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{
				findSpecFn: func(context.Context, slug.Slug, slug.Slug) (*repo.PipelineSpec, error) {
					return &repo.PipelineSpec{SpecHash: tc.stored, CurrentVersionSpecHash: &tc.current, CurrentVersionID: tc.version}, nil
				},
				upsertDraftFn: func(_ context.Context, _, _ slug.Slug, p repo.UpsertDraftParams) (*repo.PipelineDraft, error) {
					written = true
					require.Equal(t, tc.version, p.BasedOnVersionID)
					return &repo.PipelineDraft{}, nil
				},
			}}
			err := store.SaveDraft(t.Context(), "org", "project", "editor", spec, &tc.base)
			if tc.conflict {
				var conflict *PipelineDraftConflictError
				require.ErrorAs(t, err, &conflict)
				require.False(t, conflict.CanOverwrite)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, !tc.conflict, written)
		})
	}
}

type unavailableProposalPrincipal struct {
	*fakePipelineReferenceRepo
	authority repo.ProposalAuthority
	failure   error
}

func (r unavailableProposalPrincipal) FindProposalAuthority(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.ProposalAuthority, error) {
	return &r.authority, r.failure
}

func TestGitProposalRejectsIncompletePrincipals(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		authority     repo.ProposalAuthority
		failure, want error
	}{
		{repo.ProposalAuthority{}, context.Canceled, context.Canceled},
		{repo.ProposalAuthority{}, nil, ErrPipelineProposalAuthorityDenied},
		{repo.ProposalAuthority{PublicationMode: model.PipelineProposalModeOrganizationService}, nil, ErrPipelineProposalAuthorityDenied},
	} {
		store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: unavailableProposalPrincipal{authority: tc.authority, failure: tc.failure}}
		principal, err := store.ResolveProposalAuthority(t.Context(), "org", "project")
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, principal)
	}
}

func TestDraftPublicationDistinguishesMissingAndStaleAttempts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ failure, want error }{
		{repo.ErrPipelineDraftAttemptStale, nil}, {repo.ErrPipelineReferenceNotFound, ErrPipelineDraftNotFound}, {context.Canceled, context.Canceled},
	} {
		calls := 0
		store := pipelineStore{txm: testutil.FakeTransactionManager{}, repo: &fakePipelineReferenceRepo{completeDraftPublishFn: func(_ context.Context, _ slug.Slug, p repo.CompleteDraftPublishParams) error {
			calls++
			require.Equal(t, "attempt", p.PublishAttemptID)
			return tc.failure
		}}}
		completion := pipelinegit.ProposalCompletion{OrganizationSlug: "org", ProjectSlug: "project", PipelineSlug: "orders", MemberSlug: "editor", PublishAttemptID: "attempt", Provider: "git"}
		require.ErrorIs(t, store.CompleteProposal(t.Context(), completion), pipelinegit.ErrProposalAuthorityInvalid)
		require.Zero(t, calls)
		completion.Provider = "github"
		require.ErrorIs(t, store.CompleteProposal(t.Context(), completion), tc.want)
		require.Equal(t, 1, calls)
	}
}
