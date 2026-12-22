package github

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	gogithub "github.com/google/go-github/v85/github"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
)

var objectID = regexp.MustCompile("^[0-9a-f]{40}$")

// ApplicationReview contains only provider-verified provenance and regular
// files. A merge result must contain precisely the reviewed tree.
type ApplicationReview struct {
	Head, ID string
	Files    application.Snapshot
}

func (c *Client) ApplicationReview(ctx context.Context, remote, id, branch, sha string) (ApplicationReview, error) {
	var empty ApplicationReview
	denied := gitprovider.ErrChangeUnavailable
	owner, name := c.repo.Owner, c.repo.Name
	if remote != "github.com/"+owner+"/"+name || id == "" || !objectID.MatchString(sha) || branch == "" {
		return empty, denied
	}
	repo, _, err := c.client.Repositories.Get(ctx, owner, name)
	if err != nil || repo.GetID() <= 0 || strconv.FormatInt(repo.GetID(), 10) != id || repo.GetFullName() != owner+"/"+name {
		return empty, denied
	}
	ref, _, err := c.client.Repositories.GetBranch(ctx, owner, name, branch, 0)
	if err != nil || !ref.GetProtected() || ref.GetName() != branch {
		return empty, denied
	}
	head := ref.GetCommit().GetSHA()
	if !objectID.MatchString(head) {
		return empty, denied
	}
	if sha != head {
		cmp, _, err := c.client.Repositories.CompareCommits(ctx, owner, name, sha, head, nil)
		if err != nil || cmp.GetMergeBaseCommit().GetSHA() != sha || cmp.GetStatus() != "ahead" {
			return empty, denied
		}
	}
	commit, _, err := c.client.Git.GetCommit(ctx, owner, name, sha)
	if err != nil || commit.GetSHA() != sha || !objectID.MatchString(commit.GetTree().GetSHA()) {
		return empty, denied
	}
	treeID := commit.GetTree().GetSHA()
	review, err := c.mergedReview(ctx, id, branch, sha, treeID)
	if err != nil {
		return empty, err
	}
	tree, _, err := c.client.Git.GetTree(ctx, owner, name, treeID, true)
	if err != nil || tree.GetSHA() != treeID || tree.GetTruncated() {
		return empty, denied
	}
	files := application.Snapshot{}
	remaining := 8 * application.MaxBytes
	for _, entry := range tree.Entries {
		path := entry.GetPath()
		if !strings.HasPrefix(path, "applications/") || entry.GetType() == "tree" {
			continue
		}
		if _, dup := files[path]; dup || len(files) >= 512 {
			return empty, denied
		}
		if entry.GetType() != "blob" || entry.GetMode() != "100644" && entry.GetMode() != "100755" {
			files[path] = application.File{Link: true}
			continue
		}
		if !objectID.MatchString(entry.GetSHA()) || entry.GetSize() > remaining || entry.GetSize() > application.MaxBytes {
			return empty, denied
		}
		data, _, err := c.client.Git.GetBlobRaw(ctx, owner, name, entry.GetSHA())
		if err != nil || len(data) != entry.GetSize() {
			return empty, denied
		}
		remaining -= len(data)
		files[path] = application.File{Data: data}
	}
	return ApplicationReview{Head: head, ID: review, Files: files}, nil
}

func (c *Client) mergedReview(ctx context.Context, id, branch, sha, tree string) (string, error) {
	owner, name := c.repo.Owner, c.repo.Name
	denied := gitprovider.ErrChangeUnavailable
	opts := &gogithub.ListOptions{PerPage: 100}
	pulls, response, err := c.client.PullRequests.ListPullRequestsWithCommit(ctx, owner, name, sha, opts)
	if err != nil || response.NextPage != 0 {
		return "", denied
	}
	for _, pr := range pulls {
		if pr.GetNumber() < 1 || pr.GetMergedAt().IsZero() || pr.GetBase().GetRef() != branch ||
			strconv.FormatInt(pr.GetBase().GetRepo().GetID(), 10) != id || pr.GetUser().GetID() <= 0 {
			continue
		}
		tip := pr.GetHead().GetSHA()
		if !objectID.MatchString(tip) || (tip != sha && pr.GetMergeCommitSHA() != sha) {
			continue
		}
		if tip != sha {
			reviewed, _, err := c.client.Git.GetCommit(ctx, owner, name, tip)
			if err != nil || reviewed.GetSHA() != tip || reviewed.GetTree().GetSHA() != tree {
				continue
			}
		}
		reviews, res, err := c.client.PullRequests.ListReviews(ctx, owner, name, pr.GetNumber(), opts)
		if err != nil || res.NextPage != 0 {
			return "", denied
		}
		latest := map[int64]string{}
		logins := map[int64]string{}
		for _, review := range reviews {
			actor := review.GetUser().GetID()
			if actor <= 0 || actor == pr.GetUser().GetID() || review.GetSubmittedAt().IsZero() || review.GetSubmittedAt().After(pr.GetMergedAt().Time) {
				continue
			}
			switch review.GetState() {
			case "APPROVED":
				if review.GetCommitID() == tip {
					latest[actor] = "APPROVED"
					logins[actor] = review.GetUser().GetLogin()
				}
			case "CHANGES_REQUESTED", "DISMISSED":
				latest[actor] = review.GetState()
				logins[actor] = review.GetUser().GetLogin()
			}
		}
		approved := false
		for actor, state := range latest {
			if state == "DISMISSED" {
				continue
			}
			if logins[actor] == "" {
				return "", denied
			}
			permission, _, err := c.client.Repositories.GetPermissionLevel(ctx, owner, name, logins[actor])
			if err != nil || permission.GetUser().GetID() != actor {
				return "", denied
			}
			switch permission.GetPermission() {
			case "read", "none":
				continue
			case "write", "admin":
				if state == "CHANGES_REQUESTED" {
					return "", denied
				}
				approved = true
			default:
				return "", denied
			}
		}
		if approved {
			return fmt.Sprintf("github/%s/pull/%d", id, pr.GetNumber()), nil
		}
	}
	return "", denied
}

// ApplicationMove requires provider rename evidence between the exact
// published and selected commits. Reverse the comparison for rollback.
func (c *Client) ApplicationMove(ctx context.Context, from, to, oldPath, newPath string) error {
	if !objectID.MatchString(from) || !objectID.MatchString(to) {
		return gitprovider.ErrChangeUnavailable
	}
	diff, _, err := c.client.Repositories.CompareCommits(ctx, c.repo.Owner, c.repo.Name, from, to, nil)
	if err != nil || diff.GetMergeBaseCommit().GetSHA() != from {
		return gitprovider.ErrChangeUnavailable
	}
	for _, file := range diff.Files {
		if file.GetStatus() == "renamed" && file.GetPreviousFilename() == oldPath && file.GetFilename() == newPath {
			return nil
		}
	}
	return gitprovider.ErrChangeUnavailable
}
