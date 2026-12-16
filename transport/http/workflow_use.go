package http

import (
	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func (s *server) DecideQueryWorkflowUse(c fiber.Ctx, o api.SlugParam, d api.DataSourceSlugParam, q api.QuerySlugParam) error {
	org, err := slug.New(o)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization")
	}
	source, err := slug.New(d)
	if err != nil {
		return apierror.ValidationFailed("Invalid source")
	}
	query, err := slug.New(q)
	if err != nil {
		return apierror.ValidationFailed("Invalid query")
	}
	if err = s.canOrgUserSession(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err = s.canOrgUserSession(c, org, model.Execute, model.ResourceQueries); err != nil {
		return err
	}
	var req api.WorkflowUseRequest
	if err = c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	reviewer, ok := s.queriesService.(queriessvc.WorkflowReviewer)
	if !ok {
		return apierror.InternalServerError()
	}
	review, err := reviewer.ReviewWorkflow(c.Context(), org, source, query, s.eventActor(c), string(req.Action), ptr.Value(req.Fingerprint))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}

func (s *server) DecidePipelineWorkflowUse(c fiber.Ctx, o api.SlugParam, p api.ProjectSlugParam, e api.EnvironmentSlugParam, name api.PipelineSlugParam) error {
	org, project, env, pipeline, err := parseDeploymentSlugs(o, p, e, name)
	if err != nil {
		return err
	}
	if err = s.canOrgUserSession(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err = s.canOrgUserSession(c, org, model.Execute, model.ResourcePipelines); err != nil {
		return err
	}
	var req api.WorkflowUseRequest
	if err = c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	reviewer, ok := s.pipelinesService.(pipelinesvc.WorkflowReviewer)
	if !ok {
		return apierror.InternalServerError()
	}
	review, err := reviewer.ReviewWorkflow(c.Context(), pipelinesvc.WorkflowRequest{Org: org, Project: project, Environment: env, Pipeline: pipeline, Actor: s.eventActor(c), Action: string(req.Action), Fingerprint: ptr.Value(req.Fingerprint), Access: s.deploymentPreviewAccess(c, org)})
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}
