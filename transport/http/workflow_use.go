package http

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	wa "github.com/Braidplane/braidplane-core/service/workflowapproval"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

func (s *server) WithWorkflowUse(plans wa.Factory) *Server { s.workflowPlans = plans; return s }

func (s *server) workflowPlan(c fiber.Ctx, org, project, pipeline, environment string) (*wa.Plan, error) {
	if s.authenticatedSource(c) == "" {
		return nil, apierror.Unauthorized()
	}
	var t wa.Target
	for _, pair := range []struct {
		raw  string
		dest *slug.Slug
	}{{org, &t.Org}, {project, &t.Project}, {pipeline, &t.Pipeline}, {environment, &t.Environment}} {
		v, err := slug.New(pair.raw)
		if err != nil {
			return nil, apierror.ValidationFailed("Invalid workflow location.")
		}
		*pair.dest = v
	}
	in := authorization.Input{OrgSlug: &t.Org, Source: s.authenticatedSource(c)}
	if key, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		if key.OrgSlug != t.Org {
			return nil, apierror.Unauthorized()
		}
		in.APIKeySlug = key.Slug
	} else {
		in.UserSlug = reqctx.GetUserSlug(c, s.sessionStore)
	}
	if s.workflowPlans == nil {
		return nil, apierror.InternalServerError()
	}
	plan, err := s.workflowPlans(c.Context(), t, in)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return plan, nil
}

func workflowSummary(r use.Review, expires time.Time) string {
	var b strings.Builder
	v := r.Scope
	fmt.Fprintf(&b, "%s / %s / %s\nApprover %s · purpose %s · %s runs\nExpires %s\n", v.Project, v.Environment, v.Pipeline, r.Authorizer.Name, v.Purpose, v.ScheduleUTC, expires.UTC().Format(time.RFC3339))
	if v.Trigger != "" {
		fmt.Fprintf(&b, "Schedule %s · revision %d · UTC\n", v.Trigger, v.TriggerRevision)
	}
	for _, src := range v.Sources {
		fmt.Fprintf(&b, "Source %s · %s / %s · reference %s\n", src.Provider, src.Connection, src.Operation, src.Resource)
		if src.SharedDrive != "" {
			fmt.Fprintf(&b, "Shared drive %s\n", src.SharedDrive)
		}
	}
	for _, g := range v.Grants {
		fmt.Fprintf(&b, "%s · %s/%s", g.Action, g.Recipient.Kind, g.Recipient.Name)
		if g.Action == use.Deliver {
			fmt.Fprintf(&b, " to %s / %s via %s · operator %s", g.Destination.Target, g.Destination.Operation, g.Destination.Provider, g.Destination.Operator)
		}
		b.WriteByte('\n')
	}
	days := v.Retention
	fmt.Fprintf(&b, "Retention in days · saved results %d · replay %d · run history %d · events %d\n\n%s", days.QueryExecutionRetentionDays, days.ReplayCheckpointRetentionDays, days.RunHistoryRetentionDays, days.EventLogRetentionDays, use.NoticeText)
	return b.String()
}

func (s *server) DecideWorkflowUse(c fiber.Ctx, org api.SlugParam, project api.ProjectSlugParam, pipeline api.PipelineSlugParam) error {
	if s.authenticatedSource(c) == "" {
		return apierror.Unauthorized()
	}
	if s.authenticatedSource(c) != authorization.SourceSession {
		return apierror.UserPrincipalRequired()
	}
	var body api.WorkflowUseRequest
	if err := c.Bind().Body(&body); err != nil {
		return apierror.InvalidRequestBody()
	}
	p, err := s.workflowPlan(c, org, project, pipeline, body.Environment)
	if err != nil {
		return err
	}
	action := string(body.Decision)
	var review use.Review
	var expires time.Time
	withdrawal := action == "withdraw" || action == "review_withdrawal"
	if withdrawal {
		if err = s.canOrgUserSession(c, p.Org, model.Read, model.ResourceOrganizations); err != nil {
			return err
		}
		rev, d, e := p.Current(c.Context())
		if e != nil || d.Outcome != use.Approve {
			return apierror.Forbidden("pipelines", "withdraw")
		}
		_, e = p.Authority.Withdrawer(c.Context(), p.Org, d.Actor)
		if e != nil {
			return mapServiceError(e)
		}
		review = use.Review{Scope: d.Scope, Revision: rev, Notice: use.NoticeVersion, Authorizer: d.Actor}
		expires = d.Expires
	} else {
		if err = s.canOrgUserSession(c, p.Org, model.Update, model.ResourcePipelines); err != nil {
			return err
		}
		if body.Purpose == nil || body.ExpiresAt == nil || !body.ExpiresAt.After(time.Now()) {
			return apierror.ValidationFailed("Choose a purpose and a future expiry.")
		}
		purpose, e := slug.New(*body.Purpose)
		if e != nil {
			return apierror.ValidationFailed("Use a short lowercase purpose with hyphens.")
		}
		expires = *body.ExpiresAt
		var readers []string
		if body.Readers != nil {
			readers = *body.Readers
		}
		var trigger slug.Slug
		if body.Trigger != nil {
			trigger, e = slug.New(*body.Trigger)
			if e != nil {
				return apierror.ValidationFailed("Choose a schedule slug.")
			}
		}
		var operator slug.Slug
		if body.DestinationOperator != nil {
			operator, e = slug.New(*body.DestinationOperator)
			if e != nil {
				return apierror.ValidationFailed("Enter the destination operator as a slug.")
			}
		}
		review, err = p.Review(c.Context(), purpose, trigger, operator, readers)
		if err != nil {
			return mapServiceError(err)
		}
		for _, g := range review.Scope.Grants {
			if g.Action != use.Deliver {
				continue
			}
			d := g.Destination
			if err = s.canTarget(c, p.Org, model.Read, model.ResourceDataSources, model.AuthorizationTarget{Kind: "datasources", Slug: d.Target}); err != nil {
				return err
			}
			if err = s.canTarget(c, p.Org, model.Execute, model.ResourceQueries, queryAuthorizationTarget(d.Target, d.Operation, "")); err != nil {
				return err
			}
		}
		for _, src := range review.Scope.Sources {
			if err = s.canTarget(c, p.Org, model.Read, model.ResourceDataSources, model.AuthorizationTarget{Kind: "datasources", Slug: src.Connection}); err != nil {
				return err
			}
			if err = s.canTarget(c, p.Org, model.Execute, model.ResourceQueries, queryAuthorizationTarget(src.Connection, src.Operation, "")); err != nil {
				return err
			}
		}
	}
	token := wa.ReviewToken(review, expires)
	summary := workflowSummary(review, expires)
	if withdrawal {
		token = "withdraw-" + token
		summary = "Withdraw this approval?\n" + summary
	}
	if action == "review" || action == "review_withdrawal" {
		return c.JSON(api.WorkflowUseReview{Status: action, Summary: summary, ReviewToken: token})
	}
	if token == "" || body.ReviewToken == nil || *body.ReviewToken != token {
		return apierror.ValidationFailed("Review the current workflow before deciding.")
	}
	if withdrawal {
		_, err = p.Service.WithdrawApproval(c.Context(), p.Org, p.Key(), review.Revision)
	} else {
		_, err = p.Service.Decide(c.Context(), review, action, expires)
	}
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(api.WorkflowUseReview{Status: action, Summary: summary})
}

func (s *server) ListWorkflowResults(c fiber.Ctx, org api.SlugParam, project api.ProjectSlugParam, pipeline api.PipelineSlugParam, params api.ListWorkflowResultsParams) error {
	p, err := s.workflowPlan(c, org, project, pipeline, params.Environment)
	if err != nil {
		return err
	}
	_, d, err := p.Current(c.Context())
	if err != nil || len(d.Scope.Sources) != 1 {
		return apierror.Forbidden("queries", "read")
	}
	src := d.Scope.Sources[0]
	if err = s.canTarget(c, p.Org, model.Read, model.ResourceQueries, queryAuthorizationTarget(src.Connection, src.Operation, "")); err != nil {
		return err
	}
	var response api.QueryExecutionListResponse
	var readErr error
	err = p.Service.QueryHistory(c.Context(), p.Org, p.Key(), p.Authority.Caller(), func(ctx context.Context) error {
		response, readErr = s.listQueryExecutions(ctx, p.Org, src.Connection, src.Operation, api.ListQueryExecutionsParams{Limit: params.Limit, Cursor: params.Cursor})
		return readErr
	})
	if readErr != nil {
		return readErr
	}
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}
