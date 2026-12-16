package pipelinesvc

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	spec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

const pipelineNotice = "Google workflow v1. A signed-in organization administrator with pipeline execution and source access may authorize this deployment for 30 days. Confirm permission from the data owner or shared drive manager. Organization administrators control current and future membership and machine access. The destination operator controls access and deletion after delivery. Withdrawal cannot recall copies."

type (
	workflowAcceptedKey struct{}
	WorkflowRequest     struct {
		Org, Project, Environment, Pipeline slug.Slug
		Actor                               model.EventActor
		Action, Fingerprint                 string
		Access                              DeploymentPreviewAccess
	}
)

type WorkflowReviewer interface {
	ReviewWorkflow(context.Context, WorkflowRequest) (workflowuse.WorkflowReview, error)
}

func (d ServiceWithLogging) ReviewWorkflow(ctx context.Context, r WorkflowRequest) (workflowuse.WorkflowReview, error) {
	svc, ok := d._base.(WorkflowReviewer)
	if !ok {
		return workflowuse.WorkflowReview{}, workflowuse.ErrDenied
	}
	return svc.ReviewWorkflow(ctx, r)
}

func (s *service) ReviewWorkflow(ctx context.Context, r WorkflowRequest) (workflowuse.WorkflowReview, error) {
	var review workflowuse.WorkflowReview
	if r.Access == nil {
		return review, workflowuse.ErrDenied
	}
	dep, err := s.pipelineStore.FindDeployment(ctx, r.Org, r.Project, r.Environment, r.Pipeline)
	if err != nil {
		return review, err
	}
	if dep.CurrentResolutionDigest == nil {
		return review, workflowuse.ErrDenied
	}
	version, err := s.pipelineStore.FindVersionBySpecHash(ctx, r.Org, r.Project, r.Pipeline, dep.CurrentVersionSpecHash)
	if err != nil {
		return review, err
	}
	p, _, err := s.executionPipeline(ctx, r.Org, r.Project, r.Environment, version, dep.CurrentResolutionDigest, r.Access)
	if err != nil {
		return review, err
	}
	target := repo.WorkflowTarget{Org: r.Org, Project: r.Project, Environment: r.Environment, Pipeline: r.Pipeline, Resolution: *dep.CurrentResolutionDigest}
	err = s.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		state, err := target.Load(ctx, db)
		if err != nil {
			return xerror.Wrapf("load pipeline workflow: %w", err)
		}
		scope, err := pipelineScope(target, state, p)
		if err != nil {
			return err
		}
		var raw []byte
		var digest string
		review, raw, digest, err = workflowuse.Decide(scope, state.Decision, state.Digest, true, r.Actor, r.Action, r.Fingerprint, pipelineNotice, s.executionClock.Now().UTC())
		if err != nil || raw == nil {
			return err
		}
		n, err := target.Save(ctx, db, state, raw, digest)
		if err != nil {
			return xerror.Wrapf("record pipeline workflow: %w", err)
		}
		if n != 1 {
			return workflowuse.ErrDenied
		}
		return nil
	})
	return review, err
}

func googlePipeline(p *spec.Pipeline) bool {
	for _, step := range p.Steps {
		if q := step.Query; q != nil && (q.OperationType == spec.OperationTypeGoogleWorkspace || q.OperationType == spec.OperationTypeBigQuery) {
			return true
		}
	}
	return false
}

func pipelineScope(t repo.WorkflowTarget, state repo.WorkflowState, p *spec.Pipeline) (workflowuse.Scope, error) {
	var scope workflowuse.Scope
	policy, err := retentionsvc.PolicyFromSettings(state.Settings)
	if err != nil {
		return scope, err
	}
	scope = workflowuse.Scope{
		Organization: t.Org, Project: t.Project, Environment: t.Environment, Operation: t.Pipeline,
		Revision: fmt.Sprintf("%s/%d", t.Resolution, state.Revision), RetentionDays: policy.RunHistoryRetentionDays, ReplayDays: policy.ReplayCheckpointRetentionDays,
		Recipients: "Current and future pipeline users and machine clients with run read permission, and users of the destination",
		Schedule:   "On demand and enabled schedules " + string(state.Schedules), Purpose: "Deliver the listed pipeline outputs to the configured destination",
		Destination: "Run history and replay checkpoints", Operator: "This Braidplane instance operator",
	}
	for _, step := range p.Steps {
		if q := step.Query; q != nil {
			if scope.Source != "" || (q.OperationType != spec.OperationTypeGoogleWorkspace && q.OperationType != spec.OperationTypeBigQuery) || q.ArtifactInput {
				return scope, workflowuse.ErrDenied
			}
			scope.SourceOperation = q.OperationRef.String()
			if q.OperationRef == "" {
				scope.SourceOperation = "Inline operation at step " + step.Slug.String()
			}
			scope.Source = q.DataSourceSlug
			scope.Provider = q.OperationType
		}
		if sink := step.Sink; sink != nil {
			if sink.OperationRef == "" || sink.DataSourceSlug == "" || sink.OperationType != spec.OperationTypeSQL || sink.ArtifactDelivery {
				return scope, workflowuse.ErrDenied
			}
			scope.Sinks = append(scope.Sinks, sink.DataSourceSlug)
			scope.Destination += fmt.Sprintf("; SQL source %s via saved operation %s", sink.DataSourceSlug, sink.OperationRef)
			scope.Operator += "; database administrator for " + sink.DataSourceSlug.String()
		}
		scope.Outputs = append(scope.Outputs, step.Kind+" "+step.Slug.String())
	}
	if scope.Source == "" {
		return scope, workflowuse.ErrDenied
	}
	return scope, nil
}

type workflowSchedule struct {
	Trigger  slug.Slug `json:"trigger"`
	Revision int64     `json:"revision"`
	Cron     string    `json:"cron"`
	Timezone string    `json:"timezone"`
}

func scheduleMatches(source pipelinerun.RunSourceSummary, raw []byte) bool {
	switch source.Type {
	case model.PipelineRunSourceTypeUnknown, model.PipelineRunSourceTypeCompletion, model.PipelineRunSourceTypeWebhook:
		return false
	case model.PipelineRunSourceTypeManual, model.PipelineRunSourceTypeAPI:
		return source.Schedule == nil
	case model.PipelineRunSourceTypeSchedule:
		var enabled []workflowSchedule
		if source.Schedule == nil || json.Unmarshal(raw, &enabled) != nil {
			return false
		}
		for _, t := range enabled {
			a := source.Schedule
			if t.Trigger == a.TriggerSlug && t.Revision == a.TriggerRevision && t.Cron == a.Cron && t.Timezone == a.Timezone {
				return true
			}
		}
	}
	return false
}

func (s *service) guardPipeline(ctx context.Context, t repo.WorkflowTarget, p *spec.Pipeline, source pipelinerun.RunSourceSummary, stamp string, accepted time.Time) (context.Context, error) {
	if !googlePipeline(p) && stamp == "" {
		return ctx, nil
	}
	if t.Resolution == "" {
		return ctx, workflowuse.ErrDenied
	}
	var bound slug.Slug
	var historyDays, replayDays int
	check := func(ctx context.Context) error {
		return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
			state, err := t.Load(ctx, db)
			if err != nil {
				return xerror.Wrapf("check pipeline workflow: %w", err)
			}
			scope, err := pipelineScope(t, state, p)
			if err != nil {
				return err
			}
			var decision workflowuse.Decision
			if json.Unmarshal(state.Decision, &decision) != nil || !scheduleMatches(source, state.Schedules) || (!accepted.IsZero() && accepted.Before(decision.ApprovedAt)) {
				return workflowuse.ErrDenied
			}
			if err = decision.Current(scope, s.executionClock.Now().UTC(), state.Digest); err != nil {
				return err
			}
			if err = authorization.CheckWorkflowPermission(ctx, db, t.Org, model.UserEventActor(decision.Author), model.Update, model.ResourceOrganizations, model.AuthorizationTarget{}); err != nil {
				return err
			}
			if stamp != "" && stamp != state.Digest {
				return workflowuse.ErrDenied
			}
			if stamp == "" {
				stamp = state.Digest
			}
			if bound == "" {
				bound = scope.Source
				historyDays, replayDays = scope.RetentionDays, scope.ReplayDays
			}
			return nil
		})
	}
	if err := check(ctx); err != nil {
		return ctx, err
	}
	return workflowuse.WithGuard(ctx, workflowuse.Guard{HistoryDays: historyDays, ReplayDays: replayDays, Pin: &workflowuse.Pin{Actor: model.EventActor{Type: source.ActorType, Slug: source.ActorSlug}, Scheduled: source.Schedule != nil, Organization: t.Org, Project: t.Project, Environment: t.Environment, Operation: t.Pipeline, Source: bound, Resolution: t.Resolution, Digest: stamp}, Organization: t.Org, Source: bound, Digest: stamp, Recheck: check}), nil
}

// retainedWorkflow revalidates the original resolution before returning detail
// or resuming a sink from a checkpoint. A later approval never adopts old rows.
func (s *service) retainedWorkflow(ctx context.Context, org, project, env slug.Slug, detail *PipelineRunDetail) (context.Context, error) {
	stamp := detail.Timeline.WorkflowDigest
	resolution := detail.Timeline.DeploymentResolutionDigest
	if stamp == "" || resolution == "" {
		return ctx, workflowuse.ErrDenied
	}
	name, err := slug.New(detail.Metadata.PipelineSlug)
	if err != nil {
		return ctx, workflowuse.ErrDenied
	}
	version, err := s.pipelineStore.FindVersionBySpecHash(ctx, org, project, name, detail.Metadata.PipelineVersionSpecHash)
	if err != nil {
		return ctx, err
	}
	p, _, err := s.executionPipeline(ctx, org, project, env, version, &resolution, nil)
	if err != nil {
		return ctx, err
	}
	target := repo.WorkflowTarget{Org: org, Project: project, Environment: env, Pipeline: name, Resolution: resolution}
	guarded, err := s.guardPipeline(ctx, target, p, detail.Metadata.Source, stamp, detail.Metadata.StartedAt)
	if err != nil {
		return ctx, err
	}
	g, ok := workflowuse.FromContext(guarded)
	if !ok || detail.Metadata.EndedAt != nil && !workflowuse.Retained(*detail.Metadata.EndedAt, s.executionClock.Now(), g.HistoryDays) {
		return ctx, workflowuse.ErrDenied
	}
	return guarded, nil
}
