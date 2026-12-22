package authorization

import (
	"context"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

// Each entry describes one decision. Registration and target checks use
// the same actions, including when rebuilding a queued proposal.
type applicationRule struct {
	actions      []model.Action
	attemptsOnly bool
	evidence     bool
}

var applicationRules = map[string]applicationRule{
	"createApplication":            {actions: []model.Action{model.Create}},
	"editApplication":              {actions: []model.Action{model.Update}},
	"getApplicationProposalStatus": {actions: []model.Action{model.Update, model.ActionMetadata, model.ActionPropose}},
	"inspectApplicationBindings":   {actions: []model.Action{model.Update, model.ActionMetadata}},
	"previewApplication":           {actions: []model.Action{model.Update, model.ActionMetadata, model.ActionPreview}},
	"previewApplicationDetail":     {actions: []model.Action{model.Update, model.ActionMetadata, model.ActionPreview}},
	"proposeApplication":           {actions: []model.Action{model.Update, model.ActionMetadata, model.ActionPropose}},
	"publishApplication":           {actions: []model.Action{model.ActionMetadata, model.ActionPublish}},
	"rollbackApplication":          {actions: []model.Action{model.ActionMetadata, model.ActionPublish}},
	"unpublishApplication":         {actions: []model.Action{model.ActionPublish}},
	"retireApplication":            {actions: []model.Action{model.ActionRetire}},
	"listApplications":             {actions: []model.Action{model.ActionView}},
	"openApplication":              {actions: []model.Action{model.ActionView}},
	"listApplicationAttempts":      {actions: []model.Action{model.ActionView, model.ActionUse}, attemptsOnly: true},
	"readApplicationSummary":       {actions: []model.Action{model.ActionView, model.ActionUse}},
	"readApplicationDetail":        {actions: []model.Action{model.ActionView, model.ActionUse}},
	"inspectApplicationEvidence":   {actions: []model.Action{model.ActionView, model.ActionUse}, attemptsOnly: true, evidence: true},
	"inspectApplicationDefinition": {actions: []model.Action{model.Update, model.ActionMetadata}},
	"exportApplication":            {actions: []model.Action{model.ActionView, model.ActionUse, model.ActionExport}},
}

func (r applicationRule) needs(action model.Action) bool { return slices.Contains(r.actions, action) }
func (r applicationRule) project() bool {
	return r.needs(model.Create) || r.needs(model.Update) || r.needs(model.ActionPublish)
}

func (r applicationRule) repository() bool {
	return r.needs(model.Create) || r.needs(model.Update) || r.needs(model.ActionPublish) && r.needs(model.ActionMetadata)
}
func (r applicationRule) data() bool { return r.needs(model.ActionUse) || r.needs(model.ActionPreview) }

// AllowsLiveRead excludes discovery, metadata and historical evidence.
func (a ApplicationAccess) AllowsLiveRead() bool {
	r := applicationRules[a.Operation]
	return r.data() && !r.attemptsOnly
}

func registerApplications(rules map[string]operation) {
	for id, selectors := range map[string]string{
		"approveReportingOutput":  "reporting_outputs:approve=project_environments pipelines:read=pipelines datasources:read=datasources queries:execute=queries",
		"withdrawReportingOutput": "reporting_outputs:withdraw=project_environments",
	} {
		rules[id] = operation{class: "tenant", sources: []string{string(SourceSession), string(SourcePAT)}, selectors: parseSelectors(selectors)}
	}
	for id, r := range applicationRules {
		if _, ok := rules[id]; ok {
			panic("duplicate application operation " + id)
		}
		selectors := make(map[string][]string)
		for _, action := range r.actions {
			kind := "applications"
			if action == model.Create {
				kind = "projects"
			}
			selectors["applications:"+action.String()] = []string{kind}
		}
		for _, action := range outputActions[id] {
			selectors["reporting_outputs:"+action.String()] = []string{"reporting_outputs"}
		}
		if r.project() {
			selectors["projects:read"] = []string{"projects"}
		}
		if r.needs(model.ActionPublish) {
			selectors["environments:read"] = []string{"project_environments"}
		}
		if r.repository() || r.data() {
			selectors["datasources:read"] = []string{"datasources"}
		}
		if r.needs(model.ActionPropose) {
			selectors["datasources:update"] = []string{"datasources"}
		}
		if r.needs(model.ActionMetadata) {
			selectors["queries:read"] = []string{"queries"}
		}
		if r.data() {
			selectors["queries:execute"] = []string{"queries"}
		}
		if r.needs(model.ActionMetadata) || r.data() {
			selectors["pipelines:read"] = []string{"pipelines", "runs"}
		}
		if r.evidence {
			selectors["pipeline_triggers:read"] = []string{"pipeline_triggers"}
			selectors["pipeline_triggers:read@trigger_history"] = []string{"pipeline_triggers"}
		}
		rules[id] = operation{class: "tenant", sources: []string{string(SourceSession), string(SourcePAT), string(SourceDelegatedUser)}, selectors: selectors}
	}
}

var ErrApplicationUnavailable = xerror.New(xerror.KindForbidden, "APPLICATION_UNAVAILABLE", "Application or selection unavailable")

// ApplicationTarget is a server-resolved reference pinned at publication or capture.
type ApplicationTarget struct {
	Target model.AuthorizationTarget
	ID     string
}

type ApplicationBinding struct {
	Source, Query ApplicationTarget
}

type ApplicationAttempt struct {
	Mode          string
	Producer, Run ApplicationTarget
	Bindings      []ApplicationBinding
	Sources       []ApplicationTarget // Sources without a saved query.
	Triggers      []ApplicationTarget
}

// ApplicationAccess comes from the authenticated request and the server's
// immutable selection. Never decode this plan from tool or HTTP arguments.
type ApplicationAccess struct {
	Organization, User                              slug.Slug
	OrganizationID, PrincipalID, CredentialRevision string
	EnvironmentID                                   string
	Source                                          Source
	Operation                                       string
	Project, Environment, Application, Repository   ApplicationTarget
	Live                                            []ApplicationBinding
	Attempts                                        []ApplicationAttempt
}

// Check evaluates the whole selection, including both sides of a comparison.
// Independent output approval has no fallback to ordinary capture.
func (a ApplicationAccess) Check(ctx context.Context, policy Service) error {
	if policy == nil || ctx.Err() != nil {
		return ErrApplicationUnavailable
	}
	if a.Source == SourceDelegatedUser {
		revision, err := QueuedCredentialRevision(ctx)
		if err != nil || revision != a.CredentialRevision {
			return ErrApplicationUnavailable
		}
	}
	return a.walk(func(input Input) bool {
		allowed, err := policy.Can(ctx, input)
		return allowed && err == nil
	})
}

func (a ApplicationAccess) walk(visit func(Input) bool) error {
	return a.walkSelection(visit, nil)
}

type applicationCheck func(ApplicationTarget, string, model.Resource, model.Action) bool

func (a ApplicationAccess) walkSelection(visit func(Input) bool, approved func(int, applicationCheck) bool) error {
	return a.walkResources(visit, approved, false)
}

func (a ApplicationAccess) walkResources(visit func(Input) bool, approved func(int, applicationCheck) bool, targetOnly bool) error {
	rule, ok := applicationRules[a.Operation]
	if !ok || a.Organization == "" || a.User == "" || a.OrganizationID == "" || !strings.HasPrefix(a.PrincipalID, "member:") ||
		!strings.HasPrefix(a.Project.ID, "projects:") || (!rule.needs(model.Create) && a.EnvironmentID == "") {
		return ErrApplicationUnavailable
	}
	project, env := a.Project.Target.Slug, a.Environment.Target.EnvironmentSlug
	if project == "" || a.Project.Target.Kind != "projects" {
		return ErrApplicationUnavailable
	}
	var producerID string
	check := func(ref ApplicationTarget, kind string, resource model.Resource, action model.Action) bool {
		t := ref.Target
		if t.Kind != kind || !strings.HasPrefix(ref.ID, kind+":") {
			return false
		}
		switch kind {
		case "reporting_outputs", "applications", "runs", "pipeline_triggers", "project_environments":
			if env == "" || t.ProjectSlug != project || t.EnvironmentSlug != env {
				return false
			}
		case "pipelines":
			if t.ProjectSlug != project {
				return false
			}
		}
		input := Input{
			OrgSlug: &a.Organization, UserSlug: a.User, Source: a.Source, Operation: a.Operation,
			Action: action, Resource: resource, Target: t, ExpectedTargetID: ref.ID,
			ExpectedOrganizationID: a.OrganizationID, ExpectedPrincipalID: a.PrincipalID,
		}
		switch kind {
		case "reporting_outputs", "applications", "runs", "pipeline_triggers", "project_environments":
			input.ExpectedEnvironmentID = a.EnvironmentID
			fallthrough
		case "projects", "pipelines":
			input.ExpectedProjectID = strings.TrimPrefix(a.Project.ID, "projects:")
		}
		if kind == "pipeline_triggers" {
			input.CheckPurpose = "trigger_history"
		}
		if kind == "runs" {
			input.ExpectedAncestorID = producerID
		}
		return visit(input)
	}
	for _, action := range rule.actions {
		target, kind := a.Application, "applications"
		if action == model.Create {
			target, kind = a.Project, "projects"
		}
		if !check(target, kind, model.ResourceApplications, action) {
			return ErrApplicationUnavailable
		}
	}
	if rule.project() && !check(a.Project, "projects", model.ResourceProjects, model.Read) {
		return ErrApplicationUnavailable
	}
	if rule.needs(model.ActionPublish) && !check(a.Environment, "project_environments", model.ResourceEnvironments, model.Read) {
		return ErrApplicationUnavailable
	}
	if rule.repository() {
		if !check(a.Repository, "datasources", model.ResourceDataSources, model.Read) {
			return ErrApplicationUnavailable
		}
		if rule.needs(model.ActionPropose) && !check(a.Repository, "datasources", model.ResourceDataSources, model.Update) {
			return ErrApplicationUnavailable
		}
	}
	metadata := rule.needs(model.ActionMetadata)
	data := rule.data()
	if targetOnly || !metadata && !data {
		return nil
	}
	if len(a.Live)+len(a.Attempts) == 0 {
		return ErrApplicationUnavailable
	}
	binding := func(b ApplicationBinding) bool {
		if !check(b.Source, "datasources", model.ResourceDataSources, model.Read) {
			return false
		}
		if b.Query.Target.DataSourceSlug != b.Source.Target.Slug {
			return false
		}
		return (!metadata || check(b.Query, "queries", model.ResourceQueries, model.Read)) &&
			(!data || check(b.Query, "queries", model.ResourceQueries, model.Execute))
	}
	for _, b := range a.Live {
		if !binding(b) {
			return ErrApplicationUnavailable
		}
	}
	if rule.attemptsOnly && len(a.Attempts) == 0 {
		return ErrApplicationUnavailable
	}
	for i, side := range a.Attempts {
		if side.Mode == "approved" && approved != nil {
			if !approved(i, check) {
				return ErrApplicationUnavailable
			}
			continue
		}
		producerID = side.Producer.ID
		if side.Mode != "ordinary" || len(side.Bindings)+len(side.Sources) == 0 || !check(side.Producer, "pipelines", model.ResourcePipelines, model.Read) ||
			!check(side.Run, "runs", model.ResourcePipelines, model.Read) {
			return ErrApplicationUnavailable
		}
		for _, b := range side.Bindings {
			if !binding(b) {
				return ErrApplicationUnavailable
			}
		}
		for _, source := range side.Sources {
			if !check(source, "datasources", model.ResourceDataSources, model.Read) {
				return ErrApplicationUnavailable
			}
		}
		if rule.evidence {
			for _, trigger := range side.Triggers {
				if !check(trigger, "pipeline_triggers", model.ResourcePipelineTriggers, model.Read) {
					return ErrApplicationUnavailable
				}
			}
		}
	}
	return nil
}

// Proposal checks are identical at admission, each claim and result release.
// The owning Git service must also verify the repository and every affected path.
func (a ApplicationAccess) proposalInputs() ([]Input, error) {
	if a.Operation != "proposeApplication" || a.Source != SourceDelegatedUser || a.CredentialRevision == "" {
		return nil, ErrApplicationUnavailable
	}
	var inputs []Input
	err := a.walk(func(in Input) bool { inputs = append(inputs, in); return true })
	if err != nil || len(inputs) == 0 {
		return nil, ErrApplicationUnavailable
	}
	return inputs, nil
}

func (a ApplicationAccess) SaveProposalDelegation(ctx context.Context, tx postgres.DBTX, jobID int64, request any) error {
	inputs, err := a.proposalInputs()
	revision, credErr := QueuedCredentialRevision(ctx)
	if err != nil || credErr != nil || revision != a.CredentialRevision || request == nil {
		return ErrApplicationUnavailable
	}
	return SaveQueuedDelegation(ctx, tx, jobID, inputs[0], request, inputs[1:]...)
}

func (a ApplicationAccess) RunProposalStep(ctx context.Context, txm postgres.TransactionManager, jobID int64, request any, step func(context.Context) error) error {
	inputs, err := a.proposalInputs()
	if err != nil || request == nil || step == nil || txm == nil {
		return ErrApplicationUnavailable
	}
	return RunQueuedOperation(ctx, txm, jobID, true, inputs[0], request, step, inputs[1:]...)
}
