package http

import (
	"context"
	"encoding/json"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) PreparePipelineRunRecovery(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, envParam api.EnvironmentSlugParam, runParam api.RunSlugParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	org, path, err := parseRunRecoveryPath(orgParam, projectParam, envParam, runParam)
	if err != nil {
		return err
	}
	if err := s.canTarget(c, org, model.Execute, model.ResourcePipelines, path.recoveryTarget()); err != nil {
		return err
	}
	review, err := s.pipelineRunRecoveryReview(c.Context(), org, path)
	if err != nil {
		return err
	}
	return c.JSON(review)
}

type runRecoveryPath struct {
	Project     slug.Slug
	Environment slug.Slug
	Run         slug.Slug
}

func parseRunRecoveryPath(orgParam api.SlugParam, projectParam api.ProjectSlugParam, envParam api.EnvironmentSlugParam, runParam api.RunSlugParam) (slug.Slug, runRecoveryPath, error) {
	org, project, env, err := parseOrgProjectEnvironmentSlugs(orgParam, projectParam, envParam)
	if err != nil {
		return "", runRecoveryPath{}, err
	}
	run, err := slug.New(runParam)
	if err != nil {
		return "", runRecoveryPath{}, apierror.ValidationFailed("Invalid run slug")
	}
	return org, runRecoveryPath{Project: project, Environment: env, Run: run}, nil
}

func (p runRecoveryPath) recoveryTarget() model.AuthorizationTarget {
	return model.AuthorizationTarget{Kind: "runs", ProjectSlug: p.Project, EnvironmentSlug: p.Environment, Slug: p.Run}
}

func (s *server) pipelineRunRecoveryReviewOrigin() (string, bool) {
	authority, trusted := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	return authority, trusted && s.pipelinesService != nil
}

func (s *server) pipelineRunRecoveryReview(ctx context.Context, org slug.Slug, path runRecoveryPath) (api.PipelineRunRecoveryReview, error) {
	authority, available := s.pipelineRunRecoveryReviewOrigin()
	if !available {
		return api.PipelineRunRecoveryReview{}, apierror.New(fiber.StatusServiceUnavailable, "PIPELINE_RECOVERY_REVIEW_UNAVAILABLE", "The first-party recovery review is unavailable")
	}
	run, err := s.pipelinesService.GetRun(ctx, org, path.Project, path.Environment, path.Run.String())
	if err != nil {
		return api.PipelineRunRecoveryReview{}, mapServiceErrorContext(ctx, err)
	}
	workerLoss, err := pipelinesvc.VerifyRunRecoveryCandidate(run)
	if err != nil {
		return api.PipelineRunRecoveryReview{}, mapServiceErrorContext(ctx, err)
	}
	return api.PipelineRunRecoveryReview{
		RunSlug:    path.Run.String(),
		WorkerLoss: workerLoss,
		ReviewUrl:  fmt.Sprintf("https://%s/orgs/%s/projects/%s/runs/%s?environment_slug=%s&section=attempts", authority, org, path.Project, path.Run, path.Environment),
	}, nil
}

func (s *server) prepareMCPPipelineRunRecovery(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := runRecoveryPath{Project: args.Path.Project, Environment: args.Path.Environment, Run: args.Path.Run}
	return MCPInvocation{
		Action: model.Execute, Resource: model.ResourcePipelines, Target: path.recoveryTarget(),
		skipWriteAdmission: true,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.pipelineRunRecoveryReview(ctx, org, path)
		},
	}, nil
}
