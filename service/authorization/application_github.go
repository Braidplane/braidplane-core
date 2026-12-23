package authorization

import (
	"context"
	"strconv"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// WithGitHub binds an operation-scoped Core provider client. The project,
// source identity and tracked branch are always selected from Core storage.
func (r PublicationAuthority) WithGitHub(client *githubprovider.Client) PublicationAuthority {
	configured := func(ctx context.Context, a ApplicationAccess, g GitSelection) (repository.ApplicationRepository, error) {
		var empty repository.ApplicationRepository
		s, ok := reportingScope(a)
		if !ok || r.Transactions == nil || client == nil || g.Repository != a.Repository.ID {
			return empty, ErrApplicationUnavailable
		}
		var row repository.ApplicationRepository
		err := r.Transactions.RunRead(ctx, func(child context.Context, tx postgres.DBTX) error {
			if a.Operation == "createApplication" {
				if a.Check(child, r.Permissions) != nil {
					return ErrApplicationUnavailable
				}
			} else if !r.allowed(child, a) {
				return ErrApplicationUnavailable
			}
			var err error
			row, err = s.Repository(child, tx, a.Repository.Target.Slug)
			if err != nil || row.Branch == "" || row.Branch != g.Branch || !row.ProviderID.Valid || g.Repository != "datasources:"+strconv.Itoa(row.SourceID) {
				return ErrApplicationUnavailable
			}
			return nil
		})
		return row, err
	}
	guard := func(ctx context.Context, a ApplicationAccess, g GitSelection, expected repository.ApplicationRepository) context.Context {
		check := func(child context.Context) error {
			live, err := configured(child, a, g)
			if err != nil || live != expected {
				return ErrApplicationUnavailable
			}
			return nil
		}
		if providercall.HasCheck(ctx) {
			return providercall.WithAdditionalCheck(ctx, check)
		}
		return providercall.WithCheck(ctx, check)
	}
	r.Review = func(ctx context.Context, a ApplicationAccess, g GitSelection) (ReviewedTree, error) {
		repo, err := configured(ctx, a, g)
		if err != nil {
			return ReviewedTree{}, err
		}
		proof, err := client.ApplicationReview(guard(ctx, a, g, repo), repo.RemoteName, repo.ProviderID.String, repo.Branch, g.Commit)
		if err != nil {
			return ReviewedTree{}, ErrApplicationUnavailable
		}
		excluded := []string{"contracts"}
		if repo.PipelineDir != "" {
			excluded = append(excluded, repo.PipelineDir)
		}
		return ReviewedTree{GitSelection: g, ApprovedCommit: g.Commit, Head: proof.Head, Protected: true, ReviewID: proof.ID, Files: proof.Files, Excluded: excluded, ancestorVerified: true}, nil
	}
	r.Paths = func(ctx context.Context, a ApplicationAccess, prior *PublishedRevision, next PublishedRevision) error {
		repo, err := configured(ctx, a, next.GitSelection)
		if err != nil {
			return ErrApplicationUnavailable
		}
		allowed := func(v *PublishedRevision) bool {
			if v.Repository != next.Repository || v.Branch != repo.Branch || !strings.HasPrefix(v.ReviewID, "github/"+repo.ProviderID.String+"/pull/") {
				return false
			}
			for name := range v.Files {
				if !strings.HasPrefix(name, "applications/") {
					return false
				}
			}
			return true
		}
		if !allowed(&next) || prior != nil && !allowed(prior) {
			return ErrApplicationUnavailable
		}
		if prior == nil || prior.Manifest == next.Manifest {
			return nil
		}
		from, to := prior, &next
		if a.Operation == rollback {
			from, to = to, from
		}
		if client.ApplicationMove(guard(ctx, a, next.GitSelection, repo), from.Commit, to.Commit, from.Manifest, to.Manifest) != nil {
			return ErrApplicationUnavailable
		}
		return nil
	}
	return r
}
