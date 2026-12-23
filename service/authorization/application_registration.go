package authorization

import (
	"context"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// Register derives the grant target from reviewed Git content. It never
// grants the creator publication rights or changes an active revision.
func (r PublicationAuthority) Register(ctx context.Context, a ApplicationAccess, name slug.Slug, g GitSelection) (ApplicationTarget, error) {
	var target ApplicationTarget
	s, ok := reportingScope(a)
	id, err := strconv.ParseInt(a.EnvironmentID, 10, 64)
	if !ok || err != nil || id < 1 || name == "" || r.Transactions == nil || a.Operation != "createApplication" || a.Source != SourceSession && a.Source != SourcePAT && a.Source != SourceDelegatedUser {
		return target, ErrApplicationUnavailable
	}
	a.Application = ApplicationTarget{Target: model.AuthorizationTarget{Kind: "applications", Slug: name, ProjectSlug: a.Project.Target.Slug, EnvironmentSlug: a.Environment.Target.EnvironmentSlug}}
	scope := repository.PublicationScope{ReportingScope: s, Name: name}
	err = postgres.RunReadCommitted(ctx, r.Transactions, func(ctx context.Context, tx postgres.DBTX) error {
		if a.Check(ctx, r.Permissions) != nil || scope.Lock(ctx, tx) != nil || !currentIdentity(ctx, tx, a, a.Environment, "") {
			return ErrApplicationUnavailable
		}
		if _, err := r.compile(ctx, a, g, nil); err != nil {
			return err
		}
		family, err := scope.Family(ctx, tx)
		if err != nil {
			return err
		}
		for _, t := range family {
			if t.ProjectEnvironmentID == s.Attachment {
				return ErrApplicationUnavailable
			}
		}
		if a.Check(ctx, r.Permissions) != nil {
			return ErrApplicationUnavailable
		}
		key, err := scope.Register(ctx, tx, a.Environment.Target.EnvironmentSlug, id)
		if err != nil {
			return ErrApplicationUnavailable
		}
		target = a.Application
		target.ID = "applications:" + strconv.Itoa(key)
		return nil
	})
	if err != nil {
		return ApplicationTarget{}, ErrApplicationUnavailable
	}
	return target, nil
}

// ResolveTarget reconstructs the server-side identity from the stable URL
// selectors. Callers never need to supply a database ID after a restart.
func (r PublicationAuthority) ResolveTarget(ctx context.Context, a ApplicationAccess, name slug.Slug) (ApplicationTarget, error) {
	if r.Transactions == nil || name == "" {
		return ApplicationTarget{}, ErrApplicationUnavailable
	}
	return postgres.InRead(ctx, r.Transactions, func(child context.Context, tx postgres.DBTX) (ApplicationTarget, error) {
		t := model.AuthorizationTarget{Kind: "applications", Slug: name, ProjectSlug: a.Project.Target.Slug, EnvironmentSlug: a.Environment.Target.EnvironmentSlug}
		facts, err := repository.Resolve(child, tx, a.Organization, a.User, "", t)
		if err != nil || !facts.Valid || facts.EnvironmentID != a.EnvironmentID || "projects:"+facts.ProjectID != a.Project.ID || !currentIdentity(child, tx, a, a.Environment, "") {
			return ApplicationTarget{}, ErrApplicationUnavailable
		}
		a.Application = ApplicationTarget{Target: t, ID: facts.TargetID}
		if a.Operation == "openApplication" {
			if a.Check(child, r.Permissions) != nil {
				return ApplicationTarget{}, ErrApplicationUnavailable
			}
		} else if !r.allowed(child, a) {
			return ApplicationTarget{}, ErrApplicationUnavailable
		}
		return a.Application, nil
	})
}
