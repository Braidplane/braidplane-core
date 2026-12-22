package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

// ResultManager is assembled by the authenticated adapter from resolved targets.
// Never accept identity, protection decisions or target IDs from tool arguments.
type ResultManager struct {
	Access   ApplicationAccess
	Pipeline ApplicationTarget
}

func (m ResultManager) Check(ctx context.Context, policy Service) error {
	a := m.Access
	a.Operation = "managePipelineResult"
	if policy == nil || a.Organization == "" || a.User == "" || a.OrganizationID == "" || a.PrincipalID == "" || a.EnvironmentID == "" || a.Project.Target.Slug == "" || a.Environment.Target.EnvironmentSlug == "" || m.Pipeline.Target.Slug == "" {
		return ErrApplicationUnavailable
	}
	if a.Source == SourceDelegatedUser {
		revision, err := QueuedCredentialRevision(ctx)
		if err != nil || revision == "" || revision != a.CredentialRevision {
			return ErrApplicationUnavailable
		}
	}
	for _, item := range []struct {
		ref      ApplicationTarget
		kind     string
		resource model.Resource
	}{
		{a.Project, "projects", model.ResourceProjects}, {a.Environment, "project_environments", model.ResourceEnvironments}, {m.Pipeline, "pipelines", model.ResourcePipelines},
	} {
		t := item.ref.Target
		if t.Kind != item.kind || item.ref.ID == "" || item.kind != "projects" && t.ProjectSlug != a.Project.Target.Slug {
			return ErrApplicationUnavailable
		}
		input := Input{OrgSlug: &a.Organization, UserSlug: a.User, Source: a.Source, Operation: a.Operation, Resource: item.resource, Action: model.Update, Target: t, ExpectedTargetID: item.ref.ID, ExpectedOrganizationID: a.OrganizationID, ExpectedPrincipalID: a.PrincipalID}
		if item.kind == "project_environments" {
			input.ExpectedEnvironmentID = a.EnvironmentID
		}
		if ok, err := policy.Can(ctx, input); err != nil || !ok {
			return ErrApplicationUnavailable
		}
	}
	return nil
}

func (m ResultManager) Scope() (slug.Slug, slug.Slug, slug.Slug, slug.Slug) {
	return m.Access.Organization, m.Access.Project.Target.Slug, m.Access.Environment.Target.EnvironmentSlug, m.Pipeline.Target.Slug
}
