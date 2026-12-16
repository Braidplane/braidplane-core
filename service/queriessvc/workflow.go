package queriessvc

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	repoq "github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

const workflowNotice = "Google workflow v1. A signed-in organization administrator with query execution permission may approve for 30 days. Confirm you have authority from the data owner or shared drive manager. Current and future users and machine clients with query execution permission receive live results. Those with query read permission can retrieve saved results. Organization administrators manage membership and roles. Exported copies are controlled by their recipients. Withdrawal stops future access in Core. It cannot recall copies."

type (
	WorkflowReview   = workflowuse.WorkflowReview
	WorkflowReviewer interface {
		ReviewWorkflow(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, string, string) (WorkflowReview, error)
	}
)

func (d ServiceWithLogging) ReviewWorkflow(ctx context.Context, org, source, query slug.Slug, actor model.EventActor, action, fingerprint string) (WorkflowReview, error) {
	r, ok := d._base.(WorkflowReviewer)
	if !ok {
		return WorkflowReview{}, workflowuse.ErrDenied
	}
	return r.ReviewWorkflow(ctx, org, source, query, actor, action, fingerprint)
}

func SavedWorkflowScope(t repoq.WorkflowTarget, state repoq.WorkflowState) (workflowuse.Scope, error) {
	if state.Provider != "google_workspace" && state.Provider != "bigquery" {
		return workflowuse.Scope{}, workflowuse.ErrDenied
	}
	policy, err := retentionsvc.PolicyFromSettings(state.Settings)
	if err != nil {
		return workflowuse.Scope{}, err
	}
	return workflowuse.Scope{
		Organization: t.Org, Source: t.Source, Operation: t.Operation, SourceOperation: t.Operation.String(), Provider: state.Provider, Revision: state.Revision,
		Recipients: "Current and future users and machine clients with queries:execute or queries:read", Outputs: []string{"Query response including computed columns", "Saved execution result"}, Destination: "Requesting client and organization query history", Operator: "Client owner and this Braidplane instance operator", Schedule: "On demand, including automated requests", RetentionDays: policy.QueryExecutionRetentionDays, Purpose: "Run this saved query and share its result through organization query history",
	}, nil
}

func (s *service) ReviewWorkflow(ctx context.Context, org, source, query slug.Slug, actor model.EventActor, action, fingerprint string) (WorkflowReview, error) {
	var review WorkflowReview
	if actor.Type != model.EventActorTypeUser || actor.Slug == nil || *actor.Slug == "" {
		return review, workflowuse.ErrDenied
	}
	target := repoq.WorkflowTarget{Org: org, Source: source, Operation: query}
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		state, err := target.Load(ctx, tx)
		if err != nil {
			return xerror.Wrapf("load workflow use: %w", err)
		}
		scope, err := SavedWorkflowScope(target, state)
		if err != nil {
			return err
		}
		var raw []byte
		var digest string
		review, raw, digest, err = workflowuse.Decide(scope, state.Decision, state.Digest, state.Active, actor, action, fingerprint, workflowNotice, s.clock.Now().UTC())
		if err != nil || raw == nil {
			return err
		}
		count, err := target.Save(ctx, tx, raw, digest, state.Digest)
		if err != nil {
			return xerror.Wrapf("record workflow use: %w", err)
		}
		if count != 1 {
			return workflowuse.ErrDenied
		}
		return nil
	})
	return review, err
}

func checkQueryUse(ctx context.Context, db postgres.DBTX, target repoq.WorkflowTarget, actor *model.EventActor, now, updated time.Time, original string) (string, error) {
	state, err := target.Load(ctx, db)
	if err != nil {
		return "", xerror.Wrapf("check workflow use: %w", err)
	}
	if !state.Active || (!updated.IsZero() && !state.UpdatedAt.Equal(updated)) || (original != "" && original != state.Digest) {
		return "", workflowuse.ErrDenied
	}
	scope, err := SavedWorkflowScope(target, state)
	if err != nil {
		return "", err
	}
	var d workflowuse.Decision
	if json.Unmarshal(state.Decision, &d) != nil {
		return "", workflowuse.ErrDenied
	}
	if err = authorization.CheckWorkflowPermission(ctx, db, target.Org, model.UserEventActor(d.Author), model.Update, model.ResourceOrganizations, model.AuthorizationTarget{}); err != nil {
		return "", err
	}
	if actor == nil {
		return state.Digest, d.Current(scope, now, original)
	}
	if err = authorization.CheckWorkflowPermission(ctx, db, target.Org, *actor, model.Execute, model.ResourceQueries, model.AuthorizationTarget{Kind: "queries", DataSourceSlug: target.Source, Slug: target.Operation}); err != nil {
		return "", err
	}
	return state.Digest, d.Check(scope, now, *actor, state.Digest)
}

// CheckWorkflowDispatch runs in the connector worker on the encrypted request.
// The worker resolves current authority from storage, never from a client flag.
func CheckWorkflowDispatch(ctx context.Context, txm postgres.TransactionManager, req ConnectorExecutionRequest, now time.Time) error {
	pin := req.Workflow
	if pin == nil {
		if !req.SinkExecution && (req.DataSourceType == model.DataSourceTypeBigQuery || req.DataSourceType == model.DataSourceTypeGoogleWorkspace) {
			return workflowuse.ErrDenied
		}
		return nil
	}
	if pin.Digest == "" || pin.Organization != req.OrganizationSlug {
		return workflowuse.ErrDenied
	}
	return txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if pin.Resolution == "" {
			if pin.Source != req.DataSourceSlug || pin.Operation == "" || req.SinkExecution {
				return workflowuse.ErrDenied
			}
			_, err := checkQueryUse(ctx, db, repoq.WorkflowTarget{Org: pin.Organization, Source: pin.Source, Operation: pin.Operation}, &pin.Actor, now, time.Time{}, pin.Digest)
			return err
		}
		target := pipelines.WorkflowTarget{Org: pin.Organization, Project: pin.Project, Environment: pin.Environment, Pipeline: pin.Operation, Resolution: pin.Resolution}
		state, err := target.Load(ctx, db)
		if err != nil {
			return xerror.Wrapf("check pipeline dispatch: %w", err)
		}
		var d workflowuse.Decision
		if state.Digest != pin.Digest || json.Unmarshal(state.Decision, &d) != nil {
			return workflowuse.ErrDenied
		}
		policy, err := retentionsvc.PolicyFromSettings(state.Settings)
		if err != nil {
			return err
		}
		if req.SinkExecution {
			if !slices.Contains(d.Scope.Sinks, req.DataSourceSlug) {
				return workflowuse.ErrDenied
			}
		} else if req.DataSourceSlug != pin.Source {
			return workflowuse.ErrDenied
		}
		scope := d.Scope
		scope.Organization = pin.Organization
		scope.Project = pin.Project
		scope.Environment = pin.Environment
		scope.Operation = pin.Operation
		scope.Source = pin.Source
		scope.Revision = fmt.Sprintf("%s/%d", pin.Resolution, state.Revision)
		scope.Schedule = "On demand and enabled schedules " + string(state.Schedules)
		scope.RetentionDays = policy.RunHistoryRetentionDays
		scope.ReplayDays = policy.ReplayCheckpointRetentionDays
		if err = d.Current(scope, now, pin.Digest); err != nil {
			return err
		}
		if err = authorization.CheckWorkflowPermission(ctx, db, pin.Organization, model.UserEventActor(d.Author), model.Update, model.ResourceOrganizations, model.AuthorizationTarget{}); err != nil {
			return err
		}
		actor := pin.Actor
		if pin.Scheduled {
			actor = model.UserEventActor(d.Author)
		}
		return authorization.CheckWorkflowPermission(ctx, db, pin.Organization, actor, model.Execute, model.ResourcePipelines, model.AuthorizationTarget{Kind: "deployed_pipelines", Slug: pin.Operation, ProjectSlug: pin.Project, EnvironmentSlug: pin.Environment})
	})
}
