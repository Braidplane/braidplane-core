package http

import (
	"context"
	"fmt"
	"time"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
)

func (s *server) ListOrganizations(c fiber.Ctx, params api.ListOrganizationsParams) error {
	if err := s.can(c, model.Read, model.ResourceOrganizations); err != nil {
		return err
	}

	userSlug := reqctx.GetUserSlug(c, s.sessionStore)
	response, err := s.listOrganizations(c.Context(), userSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listOrganizations(ctx context.Context, user slug.Slug, params api.ListOrganizationsParams) (api.OrganizationListResponse, error) {
	orgs, err := s.orgService.ListOrganizations(ctx, user, toOrganizationListRequest(params))
	if err != nil {
		return api.OrganizationListResponse{}, err
	}

	apiOrgs := make([]api.OrganizationWithRole, 0, len(orgs.Items))
	for _, org := range orgs.Items {
		apiOrgs = append(apiOrgs, orgWithRoleToHTTP(org))
	}

	return api.OrganizationListResponse{
		Organizations: apiOrgs,
		HasMore:       orgs.HasMore,
		NextCursor:    orgs.NextCursor,
		PrevCursor:    orgs.PrevCursor,
	}, nil
}

func (s *server) DeleteOrganization(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed("invalid organization slug")
	}
	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceOrganizations); err != nil {
		return err
	}
	var request api.DeleteOrganizationJSONBody
	if err := c.Bind().Body(&request); err != nil {
		return apierror.InvalidRequestBody()
	}
	if err := validateOrganizationDeletionConfirmation(orgSlug, request); err != nil {
		return err
	}
	if err := s.orgService.DeleteOrganization(c.Context(), orgSlug); err != nil {
		return mapServiceError(err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

func validateOrganizationDeletionConfirmation(org slug.Slug, request api.DeleteOrganizationJSONBody) error {
	if request.Confirmation != org.String() {
		return apierror.ValidationFailed("type the organization slug to confirm deletion")
	}
	return nil
}

func (s *server) CreateOrganization(c fiber.Ctx) error {
	if err := s.can(c, model.Create, model.ResourceOrganizations); err != nil {
		return err
	}

	var req api.NewOrganization
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	input, err := newOrganizationFromRequest(req)
	if err != nil {
		return err
	}
	userSlug := reqctx.GetUserSlug(c, s.sessionStore)
	org, err := s.createOrganization(c.Context(), userSlug, s.eventActor(c), input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusCreated).JSON(org)
}

func newOrganizationFromRequest(req api.NewOrganization) (model.NewOrganization, error) {
	input := model.NewOrganization{Name: req.Name}
	if req.Slug != nil {
		var err error
		input.Slug, err = slug.New(*req.Slug)
		if err != nil {
			return model.NewOrganization{}, apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
		}
	}
	return input, nil
}

func (s *server) createOrganization(ctx context.Context, user slug.Slug, actor model.EventActor, input model.NewOrganization) (api.Organization, error) {
	org, err := s.orgService.CreateOrganization(ctx, user, actor, input)
	if err != nil {
		return api.Organization{}, err
	}
	return orgToHTTP(org), nil
}

func (s *server) GetOrganization(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(
		c,
		orgSlug,
		model.Read,
		model.ResourceOrganizations,
	); err != nil {
		return err
	}

	org, err := s.getOrganization(c.Context(), orgSlug)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(org)
}

func (s *server) getOrganization(ctx context.Context, org slug.Slug) (api.Organization, error) {
	record, err := s.orgService.GetOrganization(ctx, org)
	if err != nil {
		return api.Organization{}, err
	}
	return orgToHTTP(record), nil
}

func (s *server) UpdateOrganization(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(
		c,
		orgSlug,
		model.Update,
		model.ResourceOrganizations,
	); err != nil {
		return err
	}

	var req api.UpdateOrganization
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	if err := s.updateOrganization(c.Context(), orgSlug, req); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) updateOrganization(ctx context.Context, org slug.Slug, request api.UpdateOrganization) error {
	_, err := s.orgService.UpdateOrganization(ctx, org, reqctx.AuditActor(ctx), model.UpdateOrganization{Name: request.Name})
	return err
}

func (s *server) GetOrganizationRetentionPolicy(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceOrganizations); err != nil {
		return err
	}
	policy, err := s.getOrganizationRetentionPolicy(c.Context(), orgSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(policy)
}

func (s *server) getOrganizationRetentionPolicy(ctx context.Context, org slug.Slug) (api.OrganizationRetentionPolicy, error) {
	policy, err := s.orgService.GetRetentionPolicy(ctx, org)
	if err != nil {
		return api.OrganizationRetentionPolicy{}, err
	}
	return retentionPolicyToHTTP(policy), nil
}

func (s *server) UpdateOrganizationRetentionPolicy(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}
	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	var req api.OrganizationRetentionPolicy
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	policy, err := s.updateOrganizationRetentionPolicy(c.Context(), orgSlug, req)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(policy)
}

func (s *server) updateOrganizationRetentionPolicy(ctx context.Context, org slug.Slug, req api.OrganizationRetentionPolicy) (api.OrganizationRetentionPolicy, error) {
	policy, err := s.orgService.UpdateRetentionPolicy(ctx, org, reqctx.AuditActor(ctx), retentionPolicyFromHTTP(req))
	if err != nil {
		return api.OrganizationRetentionPolicy{}, err
	}
	return retentionPolicyToHTTP(policy), nil
}

func (s *server) ListOrganizationRetentionRuns(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceOrganizations); err != nil {
		return err
	}
	result, err := s.listOrganizationRetentionRuns(c.Context(), orgSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) listOrganizationRetentionRuns(ctx context.Context, org slug.Slug) (api.OrganizationRetentionRunList, error) {
	if _, err := s.orgService.GetOrganization(ctx, org); err != nil {
		return api.OrganizationRetentionRunList{}, err
	}
	runs, err := s.retentionService.ListMaintenanceRuns(ctx, org)
	if err != nil {
		return api.OrganizationRetentionRunList{}, err
	}

	apiRuns := make([]api.OrganizationRetentionRun, 0, len(runs))
	for _, run := range runs {
		apiRuns = append(apiRuns, retentionRunToHTTP(run))
	}
	return api.OrganizationRetentionRunList{
		Schedule: api.OrganizationRetentionSchedule{
			Cadence:   api.OrganizationRetentionScheduleCadenceDaily,
			Timezone:  api.OrganizationRetentionScheduleTimezoneUTC,
			NextRunAt: retentionsvc.NextRunAt(time.Now()),
		},
		Runs: apiRuns,
	}, nil
}

func retentionPolicyToHTTP(policy model.OrganizationRetentionPolicy) api.OrganizationRetentionPolicy {
	return api.OrganizationRetentionPolicy{
		QueryExecutionRetentionDays:   policy.QueryExecutionRetentionDays,
		ReplayCheckpointRetentionDays: policy.ReplayCheckpointRetentionDays,
		RunHistoryRetentionDays:       policy.RunHistoryRetentionDays,
		EventLogRetentionDays:         policy.EventLogRetentionDays,
	}
}

func retentionRunToHTTP(run model.OrganizationRetentionRun) api.OrganizationRetentionRun {
	status := api.OrganizationRetentionRunStatusFailed
	if run.Status == model.OrganizationRetentionRunStatusSucceeded {
		status = api.OrganizationRetentionRunStatusSucceeded
	}

	var policy *api.OrganizationRetentionPolicy
	if run.PolicySnapshot != nil {
		mapped := retentionPolicyToHTTP(*run.PolicySnapshot)
		policy = &mapped
	}

	var failureCode *api.OrganizationRetentionRunFailureCode
	if run.FailureCode != "" {
		code := api.OrganizationRetentionRunFailureCodeMaintenanceFailed
		if run.FailureCode == model.OrganizationRetentionRunFailureCodeInvalidPolicy {
			code = api.OrganizationRetentionRunFailureCodeInvalidPolicy
		}
		failureCode = &code
	}

	return api.OrganizationRetentionRun{
		Slug:           run.Slug.String(),
		Status:         status,
		Attempt:        run.Attempt,
		PolicySnapshot: policy,
		Outcome: api.OrganizationRetentionOutcome{
			QueryExecutionsDeleted:   run.QueryExecutionsDeleted,
			ReplayCheckpointsDeleted: run.ReplayCheckpointsDeleted,
			PipelineRunsDeleted:      run.PipelineRunsDeleted,
			EventLogsDeleted:         run.EventsDeleted,
		},
		FailureCode: failureCode,
		StartedAt:   run.StartedAt,
		CompletedAt: run.CompletedAt,
	}
}

func retentionPolicyFromHTTP(policy api.OrganizationRetentionPolicy) model.OrganizationRetentionPolicy {
	return model.OrganizationRetentionPolicy{
		QueryExecutionRetentionDays:   policy.QueryExecutionRetentionDays,
		ReplayCheckpointRetentionDays: policy.ReplayCheckpointRetentionDays,
		RunHistoryRetentionDays:       policy.RunHistoryRetentionDays,
		EventLogRetentionDays:         policy.EventLogRetentionDays,
	}
}

func orgToHTTP(org *model.Organization) api.Organization {
	return api.Organization{
		Name:      org.Name,
		Slug:      org.Slug.String(),
		CreatedAt: org.CreatedAt,
		UpdatedAt: org.UpdatedAt,
	}
}

func orgWithRoleToHTTP(org model.OrganizationWithRole) api.OrganizationWithRole {
	return api.OrganizationWithRole{
		Name:       org.Name,
		Slug:       org.Slug.String(),
		MemberRole: org.MemberRole,
		CreatedAt:  org.CreatedAt,
		UpdatedAt:  org.UpdatedAt,
	}
}
