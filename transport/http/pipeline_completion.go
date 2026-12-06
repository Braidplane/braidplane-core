package http

import (
	"context"
	"fmt"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/gofiber/fiber/v3"
	openapi_types "github.com/oapi-codegen/runtime/types"
)

type relatedReadAccess struct {
	server *server
	input  authorization.Input
}

func (s *server) restRelatedReadAccess(c fiber.Ctx, org slug.Slug) relatedReadAccess {
	input := s.routeAuthorizationInput(c, authorization.Input{OrgSlug: &org, Action: model.Read})
	if key, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		input.APIKeySlug, input.APIKeyRoleSlug = key.Slug, key.Role
	} else {
		input.UserSlug = reqctx.GetUserSlug(c, s.sessionStore)
	}
	return relatedReadAccess{server: s, input: input}
}

func (a relatedReadAccess) check(ctx context.Context, resource model.Resource, target model.AuthorizationTarget, purpose, expectedID string) error {
	input := a.input
	input.Resource, input.Target, input.CheckPurpose, input.ExpectedTargetID = resource, target, purpose, expectedID
	_, err := a.server.authorizeRequest(ctx, input, false)
	return err
}

func (a relatedReadAccess) checkRetained(ctx context.Context, resource model.Resource, target model.AuthorizationTarget, purpose string, id int64) error {
	expected, err := retainedTargetID(ctx, resource, target, id)
	if err != nil {
		return err
	}
	return a.check(ctx, resource, target, purpose, expected)
}

func (s *server) GetPipelineRunCompletion(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, environmentParam api.EnvironmentSlugParam, runParam api.RunSlugParam) error {
	org, project, environment, err := parseOrgProjectEnvironmentSlugs(orgParam, projectParam, environmentParam)
	if err != nil {
		return err
	}
	run, err := slug.New(runParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid run slug: %v", err))
	}
	if err = s.canOrg(c, org, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	response, err := s.getRunCompletion(c.Context(), s.restRelatedReadAccess(c, org), org, project, environment, run)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) getRunCompletion(ctx context.Context, access relatedReadAccess, org, project, environment, run slug.Slug) (*api.PipelineRunCompletion, error) {
	if _, err := s.pipelinesService.GetRun(ctx, org, project, environment, run.String()); err != nil {
		return nil, mapServiceErrorContext(ctx, err)
	}
	evidence, err := s.pipelinesService.GetRunCompletion(ctx, org, project, environment, run)
	if err != nil {
		return nil, mapServiceErrorContext(ctx, err)
	}
	if err := s.canReadCompletionAttempts(ctx, access, project, environment, run, evidence); err != nil {
		return nil, err
	}
	return s.authorizedCompletion(ctx, access, org, project, environment, evidence)
}

func (s *server) authorizedCompletion(ctx context.Context, access relatedReadAccess, org, project, environment slug.Slug, evidence *model.PipelineRunCompletion) (*api.PipelineRunCompletion, error) {
	filtered := *evidence
	filtered.Parent = nil
	filtered.Children = []model.PipelineCompletionDecision{}
	if err := s.filterArtifactDelivery(ctx, access, project, environment, &filtered); err != nil {
		return nil, err
	}
	if evidence.Parent != nil {
		readable, err := s.completionDecisionReadable(ctx, access, org, project, environment, *evidence.Parent)
		if err != nil {
			return nil, err
		}
		if !readable {
			if evidence.Parent.ArtifactBound {
				if filtered.DecisionReason != nil && strings.HasPrefix(*filtered.DecisionReason, "artifact_") {
					filtered.DecisionReason = nil
				}
			} else {
				filtered.ContextUnavailable = true
			}
		}
		if readable {
			filtered.Parent = evidence.Parent
		}
	}
	for _, decision := range evidence.Children {
		readable, err := s.completionDecisionReadable(ctx, access, org, project, environment, decision)
		if err != nil {
			return nil, err
		}
		if !readable && !decision.ArtifactBound {
			filtered.ContextUnavailable = true
		}
		if readable {
			filtered.Children = append(filtered.Children, decision)
		}
	}
	return toAPICompletion(&filtered), nil
}

func toAPICompletion(evidence *model.PipelineRunCompletion) *api.PipelineRunCompletion {
	result := api.PipelineRunCompletion{PipelineSlug: new(evidence.PipelineSlug.String()), Truncated: new(evidence.Truncated), ContextUnavailable: new(evidence.ContextUnavailable), RootRunSlug: evidence.RootRunSlug.String(), Closed: evidence.Closed, WaitingForRetry: evidence.WaitingForRetry, Outcome: evidence.Outcome, FinalAttemptRunSlug: nullableSlugValue(evidence.FinalAttemptRunSlug), DecisionReason: evidence.DecisionReason, Attempts: []api.PipelineCompletionAttempt{}, Children: []api.PipelineCompletionDecision{}}
	result.ArtifactDelivery = toAPIArtifactDelivery(evidence.ArtifactDelivery, true)
	for _, attempt := range evidence.Attempts {
		result.Attempts = append(result.Attempts, api.PipelineCompletionAttempt{RunSlug: attempt.RunSlug.String(), AttemptNumber: attempt.AttemptNumber, Status: attempt.Status, VersionHash: attempt.VersionHash, DeploymentRevision: attempt.DeploymentRevision})
	}
	if evidence.Parent != nil {
		parent := toAPICompletionDecision(*evidence.Parent)
		result.Parent = &parent
	}
	for _, decision := range evidence.Children {
		result.Children = append(result.Children, toAPICompletionDecision(decision))
	}
	return &result
}

func (s *server) completionDecisionReadable(ctx context.Context, access relatedReadAccess, org, project, environment slug.Slug, decision model.PipelineCompletionDecision) (bool, error) {
	if authorization.DelegatedSource(ctx) != "" && !decision.RetainedRunIdentitiesMatch {
		return false, nil
	}
	if readable, err := s.retainedTriggerReadable(ctx, access, org, project, environment, decision.TriggerSlug, decision.TriggerID, decision.TriggerRevision); err != nil || !readable {
		return readable, err
	}
	for _, run := range []struct {
		slug slug.Slug
		id   int64
	}{{decision.RootRunSlug, decision.RootRunID}, {decision.FinalAttemptRunSlug, decision.FinalAttemptRunID}} {
		target := model.AuthorizationTarget{Kind: "runs", Slug: run.slug, ProjectSlug: project, EnvironmentSlug: environment}
		if err := access.checkRetained(ctx, model.ResourcePipelines, target, "", run.id); err != nil {
			return optionalAuthorizationResult(ctx, err)
		}
		if _, err := s.pipelinesService.GetRun(ctx, org, project, environment, run.slug.String()); err != nil {
			return optionalAuthorizationResult(ctx, err)
		}
	}
	if decision.ArtifactBound {
		var sourceID int64
		if decision.ArtifactDelivery != nil {
			sourceID = decision.ArtifactDelivery.SourceID
		}
		if ok, err := artifactSourceReadable(ctx, access, decision.ArtifactSourceSlug, sourceID); !ok || err != nil {
			return ok, err
		}
	}
	if decision.ChildRunSlug != nil {
		for _, run := range []struct {
			slug *slug.Slug
			id   int64
		}{{decision.ChildRunSlug, decision.ChildRunID}, {decision.ChildFinalAttemptSlug, decision.ChildFinalAttemptID}} {
			if run.slug == nil {
				continue
			}
			target := model.AuthorizationTarget{Kind: "runs", Slug: *run.slug, ProjectSlug: project, EnvironmentSlug: environment}
			if err := access.checkRetained(ctx, model.ResourcePipelines, target, "", run.id); err != nil {
				return optionalAuthorizationResult(ctx, err)
			}
			if _, err := s.pipelinesService.GetRun(ctx, org, project, environment, run.slug.String()); err != nil {
				return optionalAuthorizationResult(ctx, err)
			}
		}
		return true, nil
	}
	downstream := model.AuthorizationTarget{Kind: "pipelines", Slug: decision.DownstreamPipelineSlug, ProjectSlug: project}
	if err := access.checkRetained(ctx, model.ResourcePipelines, downstream, "related_pipeline", decision.DownstreamPipelineID); err != nil {
		return optionalAuthorizationResult(ctx, err)
	}
	_, err := s.pipelinesService.Get(ctx, org, project, decision.DownstreamPipelineSlug, access.input.UserSlug)
	return optionalAuthorizationResult(ctx, err)
}

func (s *server) retainedTriggerReadable(ctx context.Context, access relatedReadAccess, org, project, environment, triggerSlug slug.Slug, triggerID, revision int64) (bool, error) {
	target := model.AuthorizationTarget{Kind: "pipeline_triggers", Slug: triggerSlug, ProjectSlug: project, EnvironmentSlug: environment}
	if authorization.DelegatedSource(ctx) == "" {
		return optionalAuthorizationResult(ctx, access.checkRetained(ctx, model.ResourcePipelineTriggers, target, "", triggerID))
	}
	// Authority on the trigger itself covers its retained revisions without a revision lookup.
	readable, err := optionalAuthorizationResult(ctx, access.checkRetained(ctx, model.ResourcePipelineTriggers, target, "trigger_history", triggerID))
	if err != nil || readable {
		return readable, err
	}
	if err := access.checkRetained(ctx, model.ResourcePipelineTriggers, target, "", triggerID); err != nil {
		return optionalAuthorizationResult(ctx, err)
	}
	trigger, err := s.pipelineTriggersService.GetPipelineTrigger(ctx, org, project, environment, triggerSlug)
	if err != nil {
		return optionalAuthorizationResult(ctx, err)
	}
	return trigger != nil && trigger.Revision == revision, nil
}

func (s *server) authorizeRetainedTarget(c fiber.Ctx, org slug.Slug, resource model.Resource, target model.AuthorizationTarget, purpose string, id int64) error {
	expected, err := retainedTargetID(c.Context(), resource, target, id)
	if err != nil {
		return err
	}
	return s.authorizeOrgTargetInput(c, authorization.Input{OrgSlug: &org, Resource: resource, Action: model.Read, Target: target, CheckPurpose: purpose, ExpectedTargetID: expected}, true)
}

func retainedTargetID(ctx context.Context, resource model.Resource, target model.AuthorizationTarget, id int64) (string, error) {
	if authorization.DelegatedSource(ctx) != "" {
		if id <= 0 {
			return "", apierror.Forbidden(resource.String(), model.Read.String())
		}
		return fmt.Sprintf("%s:%d", target.Kind, id), nil
	}
	return "", nil
}

func optionalAuthorizationResult(ctx context.Context, err error) (bool, error) {
	if err == nil {
		return true, nil
	}
	var apiErr *apierror.Error
	if xerror.As(err, &apiErr) && (apiErr.HTTPStatus == fiber.StatusForbidden || apiErr.HTTPStatus == fiber.StatusNotFound) {
		return false, nil
	}
	var typed *xerror.Error
	if xerror.As(err, &typed) && (typed.Kind() == xerror.KindNotFound || typed.Kind() == xerror.KindForbidden) {
		return false, nil
	}
	return false, mapServiceErrorContext(ctx, err)
}

func toAPICompletionDecision(d model.PipelineCompletionDecision) api.PipelineCompletionDecision {
	var condition *api.PipelineCompletionCondition
	if d.Condition != nil {
		value := api.PipelineCompletionCondition(d.Condition.String())
		condition = &value
	}
	result := api.PipelineCompletionDecision{TriggerSlug: d.TriggerSlug.String(), TriggerRevision: d.TriggerRevision, UpstreamPipelineSlug: d.UpstreamPipelineSlug.String(), RootRunSlug: d.RootRunSlug.String(), FinalAttemptRunSlug: d.FinalAttemptRunSlug.String(), DownstreamPipelineSlug: d.DownstreamPipelineSlug.String(), Condition: condition, State: d.State, DecisionReason: d.DecisionReason, ChildRunSlug: nullableSlugValue(d.ChildRunSlug), ChildStatus: d.ChildStatus, ChildOutcome: d.ChildOutcome, SelectedVersionHash: d.SelectedVersionHash, SelectedDeploymentRevision: d.SelectedDeploymentRevision, SelectedResolutionDigest: d.SelectedResolutionDigest}
	if d.ArtifactBound {
		result.ArtifactDelivery = toAPIArtifactDelivery(d.ArtifactDelivery, false)
		result.ChildFinalAttemptSlug = nullableSlugValue(d.ChildFinalAttemptSlug)
		result.ChildArtifactFailureReason = optionalString(d.ChildArtifactFailureReason)
	}
	return result
}

func artifactSourceReadable(ctx context.Context, access relatedReadAccess, source slug.Slug, sourceID int64) (bool, error) {
	if source == "" {
		return false, nil
	}
	return optionalAuthorizationResult(ctx, access.checkRetained(ctx, model.ResourceDataSources,
		model.AuthorizationTarget{Kind: "datasources", Slug: source}, "", sourceID))
}

func (s *server) filterArtifactDelivery(ctx context.Context, access relatedReadAccess, project, environment slug.Slug, evidence *model.PipelineRunCompletion) error {
	if evidence.ArtifactDelivery == nil {
		return nil
	}
	if err := access.check(ctx, model.ResourcePipelines, model.AuthorizationTarget{
		Kind: "runs", Slug: evidence.ArtifactDelivery.ProducerAttemptSlug, ProjectSlug: project, EnvironmentSlug: environment,
	}, "", ""); err != nil {
		evidence.ArtifactDelivery = nil
		_, failure := optionalAuthorizationResult(ctx, err)
		return failure
	}
	allowed, err := artifactSourceReadable(ctx, access, evidence.ArtifactDelivery.SourceSlug, evidence.ArtifactDelivery.SourceID)
	if !allowed {
		evidence.ArtifactDelivery = nil
	}
	return err
}

func toAPIArtifactDelivery(delivery *model.PipelineArtifactDeliveryEvidence, producerView bool) *api.PipelineArtifactDeliveryEvidence {
	if delivery == nil {
		return nil
	}
	result := &api.PipelineArtifactDeliveryEvidence{
		ReceiptId: openapi_types.UUID(delivery.ReceiptID.UUID), ProducerAttemptSlug: delivery.ProducerAttemptSlug.String(), SinkStepSlug: delivery.SinkStepSlug.String(),
		ProducerVersionHash: delivery.ProducerVersionHash, ProducerDeploymentRevision: delivery.ProducerDeploymentRevision,
		ProducerResolutionDigest: delivery.ProducerResolutionDigest, Basename: optionalString(delivery.Basename), Reason: optionalString(delivery.Reason),
		Status: api.PipelineArtifactDeliveryEvidenceStatus(delivery.Status), SizeBytes: delivery.SizeBytes, Sha256: delivery.SHA256, ConfirmedAt: delivery.ConfirmedAt, ExpiresAt: delivery.ExpiresAt,
	}
	if producerView {
		result.HistoricalSourceSlug = optionalString(delivery.SourceSlug.String())
		result.SourceConfigDigest = optionalString(delivery.SourceConfigDigest)
	}
	return result
}

func (s *server) GetPipelineRunConnected(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, environmentParam api.EnvironmentSlugParam, runParam api.RunSlugParam) error {
	org, project, environment, err := parseOrgProjectEnvironmentSlugs(orgParam, projectParam, environmentParam)
	if err != nil {
		return err
	}
	run, err := slug.New(runParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid run slug: %v", err))
	}
	if err := s.canOrg(c, org, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	response, err := s.getRunConnected(c.Context(), s.restRelatedReadAccess(c, org), org, project, environment, run)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) getRunConnected(ctx context.Context, access relatedReadAccess, org, project, environment, run slug.Slug) (api.PipelineRunConnected, error) {
	if _, err := s.pipelinesService.GetRun(ctx, org, project, environment, run.String()); err != nil {
		return api.PipelineRunConnected{}, mapServiceErrorContext(ctx, err)
	}
	graph, err := pipelinesvc.InspectConnectedRuns(ctx, run, func(candidate slug.Slug) (*model.PipelineRunCompletion, error) {
		if err := access.check(ctx, model.ResourcePipelines, model.AuthorizationTarget{Kind: "runs", Slug: candidate, ProjectSlug: project, EnvironmentSlug: environment}, "", ""); err != nil {
			_, e := optionalAuthorizationResult(ctx, err)
			if e == nil {
				e = pipelinesvc.ErrPipelineRunNotFound
			}
			return nil, e
		}
		if _, err := s.pipelinesService.GetRun(ctx, org, project, environment, candidate.String()); err != nil {
			_, e := optionalAuthorizationResult(ctx, err)
			if e == nil {
				e = pipelinesvc.ErrPipelineRunNotFound
			}
			return nil, e
		}
		evidence, err := s.pipelinesService.GetRunCompletion(ctx, org, project, environment, candidate)
		if err != nil {
			_, e := optionalAuthorizationResult(ctx, err)
			if e == nil {
				e = pipelinesvc.ErrPipelineRunNotFound
			}
			return nil, e
		}
		if err := s.canReadCompletionAttempts(ctx, access, project, environment, candidate, evidence); err != nil {
			if _, failure := optionalAuthorizationResult(ctx, err); failure != nil {
				return nil, failure
			}
			return nil, pipelinesvc.ErrPipelineRunNotFound
		}
		filtered := *evidence
		if err := s.filterArtifactDelivery(ctx, access, project, environment, &filtered); err != nil {
			return nil, err
		}
		return &filtered, nil
	}, func(decision model.PipelineCompletionDecision) (bool, error) {
		return s.completionDecisionReadable(ctx, access, org, project, environment, decision)
	})
	if err != nil {
		return api.PipelineRunConnected{}, err
	}
	result := api.PipelineRunConnected{SelectedRunSlug: run.String(), Nodes: []api.PipelineConnectedRun{}, Truncated: graph.Truncated, ContextUnavailable: graph.ContextUnavailable}
	for _, node := range graph.Nodes {
		result.Nodes = append(result.Nodes, api.PipelineConnectedRun{PipelineSlug: node.PipelineSlug.String(), Completion: *toAPICompletion(node)})
	}
	return result, nil
}

// Completion outcomes and retry state describe the group as a whole.
func (s *server) canReadCompletionAttempts(ctx context.Context, access relatedReadAccess, project, env, selected slug.Slug, evidence *model.PipelineRunCompletion) error {
	runs := make([]slug.Slug, 0, len(evidence.Attempts)+2)
	runs = append(runs, evidence.RootRunSlug)
	if evidence.FinalAttemptRunSlug != nil {
		runs = append(runs, *evidence.FinalAttemptRunSlug)
	}
	for _, attempt := range evidence.Attempts {
		runs = append(runs, attempt.RunSlug)
	}
	if authorization.DelegatedSource(ctx) != "" {
		ids := make(map[slug.Slug]int64, len(evidence.Attempts))
		for _, attempt := range evidence.Attempts {
			ids[attempt.RunSlug] = attempt.RunID
		}
		checked := map[slug.Slug]bool{selected: true, "": true}
		for _, run := range runs {
			if checked[run] {
				continue
			}
			target := model.AuthorizationTarget{Kind: "runs", Slug: run, ProjectSlug: project, EnvironmentSlug: env}
			if err := access.checkRetained(ctx, model.ResourcePipelines, target, "", ids[run]); err != nil {
				return err
			}
			checked[run] = true
		}
		return nil
	}
	return canReadRelatedRuns(ctx, access, project, env, selected, runs)
}

func canReadRelatedRuns(ctx context.Context, access relatedReadAccess, project, env, selected slug.Slug, runs []slug.Slug) error {
	checked := map[slug.Slug]bool{selected: true, "": true}
	for _, run := range runs {
		if checked[run] {
			continue
		}
		if err := access.check(ctx, model.ResourcePipelines, model.AuthorizationTarget{Kind: "runs", Slug: run, ProjectSlug: project, EnvironmentSlug: env}, "", ""); err != nil {
			return err
		}
		checked[run] = true
	}
	return nil
}
