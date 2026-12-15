// Package workflowapproval binds the workflow decision to current Core
// membership and resource permissions. It never uses connector credentials.
package workflowapproval

import (
	"context"
	"crypto/sha256"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	facts "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/service/authorization"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

// Resolver loads the current workflow and all upstream bindings from trusted storage.
type Resolver interface {
	Resolve(context.Context, slug.Slug, slug.Slug) (use.Scope, error)
}

type Authority struct {
	resolver Resolver
	txm      postgres.TransactionManager
	org      slug.Slug
	caller   use.Principal
}

func forbidden() error { return xerror.Forbidden(xerror.Pipeline) }

// New binds a single authenticated session or API key. A delegated token
// cannot inherit the session privileges of its subject.
func New(ctx context.Context, txm postgres.TransactionManager, resolver Resolver, input authorization.Input) (*Authority, error) {
	if txm == nil || resolver == nil || input.OrgSlug == nil || *input.OrgSlug == "" {
		return nil, forbidden()
	}
	a := &Authority{resolver: resolver, txm: txm, org: *input.OrgSlug}
	switch {
	case input.Source == authorization.SourceSession && input.UserSlug != "" && input.APIKeySlug == "":
		a.caller = use.Principal{Kind: "member", Name: input.UserSlug}
	case input.Source == authorization.SourceAPIKey && input.APIKeySlug != "" && input.UserSlug == "":
		a.caller = use.Principal{Kind: "api-key", Name: input.APIKeySlug}
	default:
		return nil, forbidden()
	}
	p, err := a.Recipient(ctx, a.caller.Kind, a.caller.Name)
	if err != nil {
		return nil, err
	}
	a.caller = p
	return a, nil
}

func (a *Authority) Caller() use.Principal { return a.caller }

func (a *Authority) lookup(ctx context.Context, p use.Principal, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
	var user, key slug.Slug
	switch p.Kind {
	case "member":
		user = p.Name
	case "api-key":
		key = p.Name
	default:
		return model.AuthorizationFacts{}, forbidden()
	}
	return postgres.InRead(ctx, a.txm, func(ctx context.Context, tx postgres.DBTX) (model.AuthorizationFacts, error) {
		return facts.Resolve(ctx, tx, a.org, user, key, target)
	})
}

func identity(f model.AuthorizationFacts) [32]byte {
	return sha256.Sum256([]byte(f.OrganizationID + "\x00" + f.PrincipalID))
}

// Recipient resolves a fixed membership or key incarnation for the review.
func (a *Authority) Recipient(ctx context.Context, kind string, name slug.Slug) (use.Principal, error) {
	p := use.Principal{Kind: kind, Name: name}
	f, err := a.lookup(ctx, p, model.AuthorizationTarget{})
	if err != nil {
		return use.Principal{}, err
	}
	if !f.Valid || f.OrganizationID == "" || f.PrincipalID == "" {
		return use.Principal{}, forbidden()
	}
	p.Incarnation = identity(f)
	return p, nil
}

func (a *Authority) check(ctx context.Context, p use.Principal, op string, resource model.Resource, action model.Action, target model.AuthorizationTarget) error {
	f, err := a.lookup(ctx, p, target)
	if err != nil {
		return err
	}
	if !f.Valid || f.TargetID == "" || p.Incarnation != identity(f) {
		return forbidden()
	}
	in := authorization.Input{OrgSlug: &a.org, Target: target, Operation: op, Resource: resource, Action: action}
	if p.Kind == "member" {
		in.Source, in.UserSlug = authorization.SourceSession, p.Name
	} else {
		in.Source, in.APIKeySlug = authorization.SourceAPIKey, p.Name
	}
	ok, err := authorization.CanWithResolvedOperationFacts(ctx, in, f)
	if err != nil {
		return err
	}
	if !ok {
		return forbidden()
	}
	return nil
}

func (a *Authority) manage(ctx context.Context, s use.Scope, p use.Principal) error {
	if s.Organization != a.org || p.Kind != "member" || s.Project == "" || s.Pipeline == "" || len(s.Sources) == 0 {
		return forbidden()
	}
	if err := a.check(ctx, p, "updatePipeline", model.ResourcePipelines, model.Update, model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: s.Project, Slug: s.Pipeline}); err != nil {
		return err
	}
	if s.Trigger != "" {
		if err := a.check(ctx, p, "getPipelineTrigger", model.ResourcePipelineTriggers, model.Read, model.AuthorizationTarget{Kind: "pipeline_triggers", Slug: s.Trigger, ProjectSlug: s.Project, EnvironmentSlug: s.Environment}); err != nil {
			return err
		}
	}
	for _, src := range s.Sources {
		if src.Operation == "" || src.Connection == "" {
			return forbidden()
		}
		if err := a.check(ctx, p, "getDataSource", model.ResourceDataSources, model.Read, model.AuthorizationTarget{Kind: "datasources", Slug: src.Connection}); err != nil {
			return err
		}
		if err := a.check(ctx, p, "executeQuery", model.ResourceQueries, model.Execute, model.AuthorizationTarget{Kind: "queries", DataSourceSlug: src.Connection, Slug: src.Operation}); err != nil {
			return err
		}
	}
	return nil
}

func (a *Authority) Authorizer(ctx context.Context, s use.Scope) (use.Principal, error) {
	if err := a.manage(ctx, s, a.caller); err != nil {
		return use.Principal{}, err
	}
	for _, g := range s.Grants {
		if g.Action == use.Deliver {
			if err := a.destination(ctx, a.caller, g.Destination); err != nil {
				return use.Principal{}, err
			}
		}
	}
	return a.caller, nil
}

func (a *Authority) destination(ctx context.Context, p use.Principal, d use.Destination) error {
	if d.Operation == "" {
		return forbidden()
	}
	if err := a.check(ctx, p, "getDataSource", model.ResourceDataSources, model.Read, model.AuthorizationTarget{Kind: "datasources", Slug: d.Target}); err != nil {
		return err
	}
	return a.check(ctx, p, "executeQuery", model.ResourceQueries, model.Execute, model.AuthorizationTarget{Kind: "queries", Slug: d.Operation, DataSourceSlug: d.Target})
}

func (a *Authority) Withdrawer(ctx context.Context, org slug.Slug, original use.Principal) (use.Principal, error) {
	if org != a.org || a.caller.Kind != "member" {
		return use.Principal{}, forbidden()
	}
	current, err := a.Recipient(ctx, "member", a.caller.Name)
	if err != nil {
		return use.Principal{}, err
	}
	if current != a.caller {
		return use.Principal{}, forbidden()
	}
	if current != original {
		member, err := postgres.InRead(ctx, a.txm, func(ctx context.Context, tx postgres.DBTX) (*members.Member, error) {
			return members.NewRepository().Find(ctx, tx, org, current.Name)
		})
		if err != nil {
			return use.Principal{}, err
		}
		if member.RoleSlug != "admin" {
			return use.Principal{}, forbidden()
		}
	}
	return current, nil
}

// CheckUse rechecks the exact operation on both ends before dispatch.
func (a *Authority) CheckUse(ctx context.Context, s use.Scope, actor use.Principal, g use.Grant) error {
	if g.Recipient != a.caller || len(s.Sources) != 1 {
		return forbidden()
	}
	if err := a.manage(ctx, s, actor); err != nil {
		return err
	}
	src := s.Sources[0]
	target := model.AuthorizationTarget{Kind: "queries", DataSourceSlug: src.Connection, Slug: src.Operation}
	switch g.Action {
	case use.Read:
		return a.check(ctx, a.caller, "listQueryExecutions", model.ResourceQueries, model.Read, target)
	case use.Deliver:
		return a.destination(ctx, a.caller, g.Destination)
	case use.Save, use.Replay:
		return a.check(ctx, a.caller, "executeQuery", model.ResourceQueries, model.Execute, target)
	default:
		return forbidden()
	}
}
