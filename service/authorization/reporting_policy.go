package authorization

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// ReportingPolicy pins a single reviewed producer output. Definition is the
// server's business-definition digest, including resolved operation identities.
// Presentation and application revision are deliberately outside this contract.
type ReportingPolicy struct {
	Name       slug.Slug
	Producer   ApplicationTarget
	Bindings   []ApplicationBinding
	Sources    []ApplicationTarget
	Definition string
	Set        application.ResultSet
	Projection ReportingProjection
}

var outputActions = map[string][]model.Action{
	"previewApplication":       {model.ActionSummary},
	"previewApplicationDetail": {model.ActionDetail},
	"readApplicationSummary":   {model.ActionSummary},
	"readApplicationDetail":    {model.ActionDetail},
	"listApplicationAttempts":  {model.ActionStatus},
	"exportApplication":        {model.ActionSummary, model.ActionDetail, model.ActionExport},
}

// ReportingAuthority uses the same member and scoped grant resolver as Core.
// A policy is never an assignment. The normal role-grant operations own those.
type ReportingAuthority struct {
	Transactions postgres.TransactionManager
	Permissions  Service
}

func targetNumber(t ApplicationTarget, kind string) int64 {
	prefix := kind + ":"
	if t.Target.Kind != kind || !strings.HasPrefix(t.ID, prefix) {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(t.ID, prefix), 10, 64)
	if err != nil || n < 1 || t.ID != prefix+strconv.FormatInt(n, 10) {
		return 0
	}
	return n
}

func reportingScope(a ApplicationAccess) (repository.ReportingScope, bool) {
	org, err := strconv.ParseInt(a.OrganizationID, 10, 32)
	scope := repository.ReportingScope{Organization: int32(org), Project: targetNumber(a.Project, "projects"), Attachment: targetNumber(a.Environment, "project_environments")}
	return scope, err == nil && org > 0 && scope.Project > 0 && scope.Attachment > 0 && a.Project.Target.Slug != "" &&
		a.Environment.Target.ProjectSlug == a.Project.Target.Slug && a.Environment.Target.EnvironmentSlug != "" && a.EnvironmentID != "" &&
		strings.HasPrefix(a.PrincipalID, "member:") && a.User != "" && a.Organization != ""
}

func (r ReportingAuthority) owner(ctx context.Context, a ApplicationAccess, action model.Action, p ReportingPolicy) bool {
	if a.Source != SourceSession && a.Source != SourcePAT {
		return false
	}
	op := "approveReportingOutput"
	if action == model.ActionWithdraw {
		op = "withdrawReportingOutput"
	}
	can := func(t ApplicationTarget, kind string, res model.Resource, act model.Action) bool {
		if targetNumber(t, kind) == 0 {
			return false
		}
		in := Input{
			OrgSlug: &a.Organization, UserSlug: a.User, Source: a.Source, Operation: op, Resource: res, Action: act, Target: t.Target,
			ExpectedTargetID: t.ID, ExpectedOrganizationID: a.OrganizationID, ExpectedPrincipalID: a.PrincipalID,
		}
		if kind == "pipelines" || kind == "project_environments" {
			in.ExpectedProjectID = strings.TrimPrefix(a.Project.ID, "projects:")
		}
		if kind == "project_environments" {
			in.ExpectedEnvironmentID = a.EnvironmentID
		}
		ok, err := r.Permissions.Can(ctx, in)
		return ok && err == nil
	}
	if !can(a.Environment, "project_environments", model.ResourceReportingOutputs, action) {
		return false
	}
	if action == model.ActionWithdraw {
		return true
	}
	if p.Producer.ID != "" && !can(p.Producer, "pipelines", model.ResourcePipelines, model.Read) {
		return false
	}
	for _, b := range p.Bindings {
		if b.Query.Target.DataSourceSlug != b.Source.Target.Slug || !can(b.Source, "datasources", model.ResourceDataSources, model.Read) ||
			!can(b.Query, "queries", model.ResourceQueries, model.Execute) {
			return false
		}
	}
	for _, s := range p.Sources {
		if !can(s, "datasources", model.ResourceDataSources, model.Read) {
			return false
		}
	}
	return true
}

// Approve records the owner and the complete fixed policy in one insert.
// Resolve the producer and its complete lineage on the server before calling.
func (r ReportingAuthority) Approve(ctx context.Context, a ApplicationAccess, p ReportingPolicy) (ApplicationTarget, error) {
	scope, ok := reportingScope(a)
	data, err := json.Marshal(p)
	if !ok || r.Transactions == nil || r.Permissions == nil || err != nil || targetNumber(p.Producer, "pipelines") == 0 || !p.valid(a) {
		return ApplicationTarget{}, ErrApplicationUnavailable
	}
	id, err := postgres.InTx(postgres.WithConsistentSnapshot(ctx), r.Transactions, func(ctx context.Context, tx postgres.DBTX) (int, error) {
		if !r.owner(ctx, a, model.ActionApprove, p) || !p.active(ctx, tx, scope) {
			return 0, ErrApplicationUnavailable
		}
		return scope.Approve(ctx, tx, targetNumber(p.Producer, "pipelines"), p.Name, data, a.PrincipalID)
	})
	if err != nil {
		return ApplicationTarget{}, ErrApplicationUnavailable
	}
	return ApplicationTarget{ID: "reporting_outputs:" + strconv.Itoa(id), Target: model.AuthorizationTarget{Kind: "reporting_outputs", Slug: p.Name, ProjectSlug: a.Project.Target.Slug, EnvironmentSlug: a.Environment.Target.EnvironmentSlug}}, nil
}

// Withdraw remains available if a source has gone away.
func (r ReportingAuthority) Withdraw(ctx context.Context, a ApplicationAccess, t ApplicationTarget) error {
	scope, ok := reportingScope(a)
	id := targetNumber(t, "reporting_outputs")
	if !ok || id == 0 || r.Transactions == nil || r.Permissions == nil || t.Target.ProjectSlug != a.Project.Target.Slug || t.Target.EnvironmentSlug != a.Environment.Target.EnvironmentSlug {
		return ErrApplicationUnavailable
	}
	err := r.Transactions.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		if !r.owner(ctx, a, model.ActionWithdraw, ReportingPolicy{}) {
			return ErrApplicationUnavailable
		}
		return scope.Withdraw(ctx, tx, int(id), t.Target.Slug, a.PrincipalID)
	})
	if err != nil {
		return ErrApplicationUnavailable
	}
	return nil
}

func (p ReportingPolicy) active(ctx context.Context, tx postgres.DBTX, scope repository.ReportingScope) bool {
	for _, b := range p.Bindings {
		query := targetNumber(b.Query, "queries")
		ok, err := scope.BindingActive(ctx, tx, targetNumber(b.Source, "datasources"), query)
		if query == 0 || err != nil || !ok {
			return false
		}
	}
	for _, s := range p.Sources {
		ok, err := scope.BindingActive(ctx, tx, targetNumber(s, "datasources"), 0)
		if err != nil || !ok {
			return false
		}
	}
	return true
}
