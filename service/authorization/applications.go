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

// Application operations are internal until the rollout gate exposes routes.
// Each distinct disclosure gets a separate, revisioned OAuth scope.
type applicationRule struct {
	description, actions, secondary string
}

const (
	authorChecks      = "projects:read=projects datasources:read=datasources"
	bindingChecks     = authorChecks + " queries:read=queries pipelines:read=pipelines|runs"
	dataChecks        = "datasources:read=datasources queries:execute=queries pipelines:read=pipelines|runs"
	publicationChecks = bindingChecks + " environments:read=project_environments"
)

var applicationRules = map[string]applicationRule{
	"createApplication":            {"Create an application", "create", "projects:read=projects"},
	"editApplication":              {"Edit the application definition", "update", authorChecks},
	"getApplicationProposalStatus": {"Inspect an application proposal", "update metadata propose", bindingChecks + " datasources:update=datasources"},
	"inspectApplicationBindings":   {"Inspect binding fields and dependencies", "update metadata", bindingChecks},
	"previewApplication":           {"Preview draft data", "update metadata preview", bindingChecks + " queries:execute=queries"},
	"proposeApplication":           {"Propose reviewed application files", "update metadata propose", bindingChecks + " datasources:update=datasources"},
	"publishApplication":           {"Publish a reviewed application", "metadata publish", publicationChecks},
	"rollbackApplication":          {"Restore a reviewed application revision", "metadata publish", publicationChecks},
	"unpublishApplication":         {"Remove the active publication", "publish", "projects:read=projects environments:read=project_environments"},
	"retireApplication":            {"Retire an unpublished application", "retire", ""},
	"listApplications":             {"Find permitted applications", "view", ""},
	"openApplication":              {"Open a published presentation", "view", ""},
	"listApplicationAttempts":      {"List permitted attempt summaries", "view use", dataChecks},
	"readApplicationSummary":       {"Read approved totals", "view use", dataChecks},
	"readApplicationDetail":        {"Read approved detail rows", "view use", dataChecks},
	"previewApplicationDetail":     {"Disclose draft detail rows", "update metadata preview", bindingChecks + " queries:execute=queries"},
	"inspectApplicationEvidence":   {"Inspect run evidence", "view use", dataChecks + " pipeline_triggers:read=pipeline_triggers pipeline_triggers:read@trigger_history=pipeline_triggers"},
	"inspectApplicationDefinition": {"Inspect the Git definition and prior bindings", "update metadata", bindingChecks},
	"exportApplication":            {"Export approved table columns", "view use export", dataChecks},
}

func registerApplications(rules map[string]operation) {
	for id, r := range applicationRules {
		if _, ok := rules[id]; ok {
			panic("duplicate application operation " + id)
		}
		selectors := r.secondary
		for _, action := range strings.Fields(r.actions) {
			kind := "applications"
			if action == "create" {
				kind = "projects"
			}
			selectors += " applications:" + action + "=" + kind
		}
		rules[id] = operation{
			class: "tenant", route: "POST /organizations/:slug/applications/" + id,
			sources: []string{string(SourceSession), string(SourcePAT), string(SourceDelegatedUser)}, selectors: parseSelectors(selectors),
		}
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
	Sources       []ApplicationBinding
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
	rule, ok := applicationRules[a.Operation]
	if !ok || a.Organization == "" || a.User == "" || a.OrganizationID == "" || !strings.HasPrefix(a.PrincipalID, "member:") ||
		!strings.HasPrefix(a.Project.ID, "projects:") || (a.Operation != "createApplication" && a.EnvironmentID == "") {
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
		case "applications", "runs", "pipeline_triggers", "project_environments":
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
		case "applications", "runs", "pipeline_triggers", "project_environments":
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
	actions := strings.Fields(rule.actions)
	for _, name := range actions {
		action, err := model.ActionString(name)
		target, kind := a.Application, "applications"
		if name == "create" {
			target, kind = a.Project, "projects"
		}
		if err != nil || !check(target, kind, model.ResourceApplications, action) {
			return ErrApplicationUnavailable
		}
	}
	if strings.Contains(rule.secondary, "projects:read") && !check(a.Project, "projects", model.ResourceProjects, model.Read) {
		return ErrApplicationUnavailable
	}
	if strings.Contains(rule.secondary, "environments:read") && !check(a.Environment, "project_environments", model.ResourceEnvironments, model.Read) {
		return ErrApplicationUnavailable
	}
	if strings.Contains(rule.secondary, authorChecks) {
		if !check(a.Repository, "datasources", model.ResourceDataSources, model.Read) {
			return ErrApplicationUnavailable
		}
		if (a.Operation == "proposeApplication" || a.Operation == "getApplicationProposalStatus") && !check(a.Repository, "datasources", model.ResourceDataSources, model.Update) {
			return ErrApplicationUnavailable
		}
	}
	metadata := slices.Contains(actions, "metadata")
	data := slices.Contains(actions, "use") || slices.Contains(actions, "preview")
	if !metadata && !data {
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
	evidence := a.Operation == "inspectApplicationEvidence"
	if (evidence || a.Operation == "listApplicationAttempts") && len(a.Attempts) == 0 {
		return ErrApplicationUnavailable
	}
	for _, side := range a.Attempts {
		producerID = side.Producer.ID
		if side.Mode != "ordinary" || len(side.Sources) == 0 || !check(side.Producer, "pipelines", model.ResourcePipelines, model.Read) ||
			!check(side.Run, "runs", model.ResourcePipelines, model.Read) {
			return ErrApplicationUnavailable
		}
		for _, b := range side.Sources {
			if b.Query == (ApplicationTarget{}) {
				if !check(b.Source, "datasources", model.ResourceDataSources, model.Read) {
					return ErrApplicationUnavailable
				}
			} else if !binding(b) {
				return ErrApplicationUnavailable
			}
		}
		if evidence {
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
