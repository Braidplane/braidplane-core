package credentialssvc

import (
	"context"
	"fmt"
	"strings"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/postgres"
)

type WorkspaceNotice struct {
	Origin, Version, URL, ClientID, Project string
}

type ServiceOption func(*service)

func WithWorkspaceNotice(n WorkspaceNotice) ServiceOption {
	return func(s *service) {
		if n.Version == "" {
			n.Version = "core-1"
		}
		s.notice = n
	}
}

type WorkspaceReviewParams struct {
	Owner            CredentialOwner
	Actor            model.EventActor
	Ticket, Decision string
	Revision         int64
	ReadOnly         bool
}

type WorkspaceReview struct {
	Purpose, NoticeURL, NoticeVersion string
	Scopes                            []string
	Install                           ProviderConnectorInstall
}

type WorkspaceReviewer interface {
	ReviewWorkspace(context.Context, WorkspaceReviewParams) (WorkspaceReview, error)
}

// The non-hex prefix makes a review impossible to use as callback state.
// Changing the deployment notice or Google app invalidates outstanding tickets.
func (n WorkspaceNotice) hash(ticket string) string {
	return "review:" + oauthflow.HashState(strings.Join([]string{"workspace-v1", n.Origin, n.Version, n.URL, n.ClientID, n.Project, ticket}, "\x00"))
}

func (s *service) startWorkspaceReview(ctx context.Context, tx postgres.DBTX, i CredentialInstall, nonce string, picker, moreTime bool) (ProviderConnectorInstall, error) {
	purpose := "create"
	if i.Intent == OAuthInstallIntentRotate {
		purpose = "reconnect"
	}
	if picker {
		purpose = "picker"
		i.RequestedScopes = []string{workspace.FileScope}
	}
	ticket := fmt.Sprintf("%s.%t.%s", purpose, moreTime, nonce)
	i.StateHash = s.notice.hash(ticket)
	i.ExpiresAt = i.CreatedAt.Add(oauthflow.DefaultCallbackWindow)
	stored, err := s.repo.CreateOAuthInstall(ctx, tx, toRepoCredentialInstall(i))
	if err != nil {
		return ProviderConnectorInstall{}, err
	}
	return ProviderConnectorInstall{
		Slug: stored.Slug, Provider: i.Provider, Intent: i.Intent, State: ticket, RequestedScopes: i.RequestedScopes, ExpiresAt: i.ExpiresAt,
		AuthorizationURL: fmt.Sprintf("%s/orgs/%s/data-sources/%s/google_workspace/review?ticket=%s", strings.TrimSuffix(s.notice.Origin, "/"), i.Owner.OrgSlug, i.Owner.DataSourceSlug, ticket),
	}, nil
}

func (s *service) ReviewWorkspace(ctx context.Context, p WorkspaceReviewParams) (WorkspaceReview, error) {
	var result WorkspaceReview
	purpose, rest, _ := strings.Cut(p.Ticket, ".")
	hash := s.notice.hash(p.Ticket)
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		row, err := s.findInstall(ctx, tx, "google_workspace", hash)
		if err != nil {
			return err
		}
		i := fromRepoCredentialInstall(row)
		if i.Owner != p.Owner || i.Actor.UserSlugValue() == "" || !i.AllowsCallbackActor(p.Actor) {
			return ErrOAuthStateInvalid
		}
		state, err := s.repo.LockOAuthGrantIntent(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: p.Owner}))
		if err != nil {
			return err
		}
		if state.SourceType != "google_workspace" || i.ExpectedSourceRevision == nil || *i.ExpectedSourceRevision != p.Revision || state.SourceRevision != p.Revision || state.ReadOnly != p.ReadOnly || i.ExpectedCredentialSlug != state.CredentialSlug {
			return ErrOAuthIntentConflict
		}
		if err = validateOAuthGrantIntentState(i, state); err != nil {
			return err
		}
		result = WorkspaceReview{Purpose: purpose, NoticeURL: s.notice.URL, NoticeVersion: s.notice.Version, Scopes: i.RequestedScopes}
		switch p.Decision {
		case "preview":
			return nil
		case "accept", "decline":
		default:
			return ErrInvalidInput
		}
		if _, err = s.repo.ConsumeOAuthInstall(ctx, tx, i.Provider, hash, s.now()); err != nil {
			return err
		}
		if p.Decision == "accept" && purpose != "picker" {
			result.Install, err = s.startOAuthInstall(ctx, tx, StartOAuthInstallParams{Owner: i.Owner, Provider: i.Provider, Actor: i.Actor, Intent: i.Intent, AccessMode: workspace.SelectedFiles, RequestedScopes: i.RequestedScopes, IncludeWriteScopes: !p.ReadOnly, MoreTime: strings.HasPrefix(rest, "true."), workspaceReview: &i})
			if err != nil {
				return err
			}
		}
		return s.recordWorkspaceDecision(ctx, i, p, purpose)
	})
	if err != nil {
		return WorkspaceReview{}, err
	}
	return result, nil
}

func (s *service) recordWorkspaceDecision(ctx context.Context, i CredentialInstall, p WorkspaceReviewParams, purpose string) error {
	event := credentialAuditEvent{
		owner: i.Owner, action: model.EventActionCreate, version: AuditCredentialVersion(i.Slug, i.CreatedAt), outcome: "workspace_" + purpose + "_" + p.Decision,
		review: map[string]any{"notice_version": s.notice.Version, "notice_digest": s.notice.hash(""), "source_revision": p.Revision, "read_only": p.ReadOnly, "requested_scopes": i.RequestedScopes},
	}
	switch purpose {
	case "picker":
		event.action = model.EventActionRead
	case "reconnect":
		event.action = model.EventActionRotate
	}
	_, err := s.audit.Record(ctx, i.Owner.OrgSlug, p.Actor, event)
	return err
}

// callbackHash rejects Workspace callbacks issued before review was required
// or under a different notice or Google app. Keep review tickets separate.
func (s *service) callbackHash(provider, state string) string {
	if provider == "google_workspace" {
		return oauthflow.HashState(s.notice.hash("callback:" + state))
	}
	return oauthflow.HashState(state)
}
