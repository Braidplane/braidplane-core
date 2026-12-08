package http

import (
	"context"
	"encoding/json"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofevidencesvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	"github.com/gofiber/fiber/v3"
)

type proofObservationReviewPreparation struct {
	api.ProofObservationPreviewMetadata
	ReviewURL string `json:"review_url"`
}

func (s *server) proofObservationReviewOrigin() (string, bool) {
	authority, trusted := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	return authority, trusted && s.proofObservationService != nil && s.admissionService != nil
}

func (s *server) mcpProofObservationReviewAvailable() bool {
	_, available := s.proofObservationReviewOrigin()
	return available
}

func (s *server) prepareProofObservationReview(ctx context.Context, scope proofreceiptsvc.ObservationScope, actor slug.Slug, body api.ProofObservationPreviewInput) (proofObservationReviewPreparation, error) {
	authority, available := s.proofObservationReviewOrigin()
	if !available {
		return proofObservationReviewPreparation{}, apierror.New(fiber.StatusServiceUnavailable, "PROOF_OBSERVATION_REVIEW_UNAVAILABLE", "The first-party Proof observation review is unavailable")
	}
	candidate, step, target, err := parseProofObservationPreview(body)
	if err != nil {
		return proofObservationReviewPreparation{}, err
	}
	selector, err := json.Marshal(body.Target)
	if err != nil {
		return proofObservationReviewPreparation{}, apierror.InvalidRequestBody()
	}
	preview, err := s.proofObservationService.PrepareObservationReview(ctx, scope, actor, candidate, step, target, selector)
	if err != nil {
		return proofObservationReviewPreparation{}, mapProofObservationErrorContext(ctx, err)
	}
	return proofObservationReviewPreparation{
		ProofObservationPreviewMetadata: proofObservationMetadata(preview, body.Target),
		ReviewURL:                       fmt.Sprintf("https://%s/orgs/%s/projects/%s/environments/%s/proof-observation-reviews/%s", authority, scope.Organization, scope.Project, scope.Environment, preview.Request.JobID),
	}, nil
}

func (s *server) GetProofObservationReview(c fiber.Ctx, org api.SlugParam, project api.ProjectSlugParam, env api.EnvironmentSlugParam, reviewSlug api.Slug) error {
	_, review, err := s.authorizedProofObservationReview(c, org, project, env, reviewSlug)
	if err != nil {
		return err
	}
	var target api.ProofObservationTarget
	if err := json.Unmarshal(review.Selector, &target); err != nil {
		return apierror.InternalServerError()
	}
	digest, err := review.Request.Digest()
	if err != nil {
		return apierror.InternalServerError()
	}
	return c.JSON(proofObservationMetadata(&proofreceiptsvc.ObservationPreview{Request: review.Request, RequestDigest: digest, ExpiresAt: review.ExpiresAt}, target))
}

func (s *server) ConfirmProofObservationReview(c fiber.Ctx, org api.SlugParam, project api.ProjectSlugParam, env api.EnvironmentSlugParam, reviewSlug api.Slug) error {
	scope, review, err := s.authorizedProofObservationReview(c, org, project, env, reviewSlug)
	if err != nil {
		return err
	}
	ctx := authorization.WithSessionPipelineInputAuthorization(c.Context(), s.authorizationService, "confirmProofObservationReview", review.Actor)
	job, err := s.proofObservationService.ConfirmObservationReview(ctx, scope, review.Actor, review.Request.JobID)
	if err != nil {
		return mapProofObservationErrorContext(ctx, err)
	}
	return writeObservationJob(c, job, fiber.StatusOK)
}

func (s *server) authorizedProofObservationReview(c fiber.Ctx, org, project, env, reviewSlug string) (proofreceiptsvc.ObservationScope, *proofevidencesvc.Review, error) {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if s.proofObservationService == nil {
		return proofreceiptsvc.ObservationScope{}, nil, fiber.ErrNotFound
	}
	o, p, e, err := parseOrgProjectEnvironmentSlugs(org, project, env)
	if err != nil {
		return proofreceiptsvc.ObservationScope{}, nil, err
	}
	scope := proofreceiptsvc.ObservationScope{Organization: o, Project: p, Environment: e}
	locator, err := slug.New(reviewSlug)
	if err != nil {
		return scope, nil, apierror.ValidationFailed("invalid Proof observation review slug")
	}
	if err := s.canOrgUserSession(c, o, model.Execute, model.ResourcePipelines); err != nil {
		s.recordObservationAccessRejection(c, scope, model.Execute, model.ResourcePipelines)
		return scope, nil, err
	}
	if err := s.canObservationResource(c, scope, model.Read, model.ResourcePipelines); err != nil {
		return scope, nil, err
	}
	if err := s.canObservationResource(c, scope, model.Read, model.ResourceEnvironments); err != nil {
		return scope, nil, err
	}
	actor := reqctx.GetUserSlug(c, s.sessionStore)
	review, err := s.proofObservationService.GetObservationReview(c.Context(), scope, actor, locator)
	if err != nil {
		return scope, nil, mapProofObservationErrorContext(c.Context(), err)
	}
	target := model.AuthorizationTarget{Kind: "datasources", Slug: review.Request.DataSourceSlug}
	if err := s.authorizeOrgTarget(c, o, model.Read, model.ResourceDataSources, target, false); err != nil {
		s.recordObservationAccessRejection(c, scope, model.Read, model.ResourceDataSources)
		return scope, nil, err
	}
	return scope, review, nil
}
