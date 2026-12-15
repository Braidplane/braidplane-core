package workflowapproval

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/postgres/workflowuse"
	"github.com/Braidplane/braidplane-core/service/authorization"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

type Target struct{ Org, Project, Environment, Pipeline slug.Slug }

func (t Target) Key() slug.Slug {
	d, _ := digest(t)
	return slug.Slug(fmt.Sprintf("workflow-%x", d))
}

type Plan struct {
	Target
	txm       postgres.TransactionManager
	Authority *Authority
	Service   *use.Service
	intent    *use.Scope
	operator  slug.Slug
}

type Factory func(context.Context, Target, authorization.Input) (*Plan, error)

func NewFactory(txm postgres.TransactionManager) Factory {
	return func(ctx context.Context, t Target, in authorization.Input) (*Plan, error) {
		return Open(ctx, txm, t, in)
	}
}

func Open(ctx context.Context, txm postgres.TransactionManager, target Target, input authorization.Input) (*Plan, error) {
	if input.OrgSlug == nil || *input.OrgSlug != target.Org {
		return nil, forbidden()
	}
	p := &Plan{Target: target, txm: txm}
	a, err := New(ctx, txm, p, input)
	if err != nil {
		return nil, err
	}
	p.Authority = a
	p.Service, err = use.New(txm, clock.New(), a)
	return p, err
}

func (p *Plan) Current(ctx context.Context) (int64, use.Decision, error) {
	var d use.Decision
	rev, err := postgres.InRead(ctx, p.txm, func(ctx context.Context, tx postgres.DBTX) (int64, error) {
		rev, raw, err := workflowuse.Latest(ctx, tx, p.Org, p.Key())
		if err != nil {
			return 0, err
		}
		if rev == 0 || json.Unmarshal(raw, &d) != nil || d.Scope.Organization != p.Org || d.Scope.Workflow != p.Key() || d.Scope.Project != p.Project || d.Scope.Environment != p.Environment || d.Scope.Pipeline != p.Pipeline {
			return 0, forbidden()
		}
		return rev, nil
	})
	return rev, d, err
}

// Review derives all data locations from the deployed workflow. Callers may
// propose a purpose and fixed readers, never arbitrary sources or destinations.
func (p *Plan) Review(ctx context.Context, purpose, trigger, operator slug.Slug, readers []string) (use.Review, error) {
	if len(readers) > 50 {
		return use.Review{}, forbidden()
	}
	owner := p.Authority.Caller()
	scope := use.Scope{Organization: p.Org, Project: p.Project, Pipeline: p.Pipeline, Environment: p.Environment, Workflow: p.Key(), Purpose: purpose, Trigger: trigger, ScheduleUTC: "manual", Grants: []use.Grant{{Action: use.Save, Recipient: owner}, {Action: use.Replay, Recipient: owner}}}
	for _, entry := range readers {
		kind, name, ok := strings.Cut(entry, "/")
		id, err := slug.New(name)
		if !ok || err != nil {
			return use.Review{}, forbidden()
		}
		recipient, err := p.Authority.Recipient(ctx, kind, id)
		if err != nil {
			return use.Review{}, err
		}
		scope.Grants = append(scope.Grants, use.Grant{Action: use.Read, Recipient: recipient})
	}
	p.operator = operator
	p.intent = &scope
	return p.Service.Review(ctx, p.Org, p.Key())
}

func (p *Plan) Resolve(ctx context.Context, org, key slug.Slug) (use.Scope, error) {
	if org != p.Org || key != p.Key() {
		return use.Scope{}, forbidden()
	}
	var s use.Scope
	if p.intent != nil {
		s = *p.intent
	} else {
		_, decision, err := p.Current(ctx)
		if err != nil {
			return s, err
		}
		s = decision.Scope
	}
	// Rebuild every mutable binding, including the sink, for each use.
	s.Sources = nil
	operator := p.operator
	var grants []use.Grant
	for _, g := range s.Grants {
		if g.Action != use.Deliver {
			grants = append(grants, g)
		} else {
			operator = g.Destination.Operator
		}
	}
	s.Grants = grants
	if len(grants) == 0 {
		return use.Scope{}, forbidden()
	}
	return postgres.InRead(ctx, p.txm, func(ctx context.Context, tx postgres.DBTX) (use.Scope, error) {
		repo := pipelines.New()
		stored, err := repo.FindSpec(ctx, tx, org, p.Project, p.Pipeline)
		if err != nil {
			return use.Scope{}, err
		}
		deployment, err := repo.FindDeployment(ctx, tx, org, p.Project, p.Environment, p.Pipeline)
		if err != nil {
			return use.Scope{}, err
		}
		if deployment.CurrentResolutionDigest == nil || stored.CurrentVersionID == nil || deployment.CurrentVersionID != *stored.CurrentVersionID {
			return use.Scope{}, forbidden()
		}
		pipe, err := spec.DecodeJSON(stored.SpecJSONB)
		if err != nil {
			return use.Scope{}, forbidden()
		}
		s.Definition, err = digest(p.Target, deployment.ID, deployment.Revision, deployment.CurrentVersionSpecHash, deployment.CurrentResolutionDigest)
		if err != nil {
			return use.Scope{}, err
		}
		if s.Trigger != "" {
			tr, err := pipelinetriggers.NewRepository().FindPipelineTriggerBySlug(ctx, tx, org, p.Project, p.Environment, s.Trigger)
			if err != nil {
				return use.Scope{}, err
			}
			if tr.PipelineSlug != p.Pipeline || !tr.Enabled || tr.Type != model.PipelineTriggerTypeSchedule || tr.ScheduleConfig == nil || tr.ScheduleConfig.Timezone != "UTC" || len(tr.RuntimeInputKeys) > 0 || tr.VersionPolicy.Mode != model.PipelineTriggerVersionPolicyModeLatestDeployed {
				return use.Scope{}, forbidden()
			}
			s.ScheduleUTC, s.TriggerRevision = tr.ScheduleConfig.Cron, tr.Revision
			s.Definition, err = digest(s.Definition, tr.CreatedAt, tr.Revision, tr.ScheduleConfig, tr.RetryPolicy)
			if err != nil {
				return use.Scope{}, err
			}
		}
		for _, step := range pipe.Steps {
			var ref, op slug.Slug
			switch {
			case step.Query != nil:
				q := step.Query
				if q.Incremental != nil || len(q.Parameters) > 0 || q.OperationInline != nil || q.ArtifactInput {
					return use.Scope{}, forbidden()
				}
				ref, op = q.DataSourceSlug, q.OperationRef
			case step.Sink != nil:
				sink := step.Sink
				if sink.ArtifactDelivery || sink.OperationInline != nil || len(s.Grants) > len(grants) {
					return use.Scope{}, forbidden()
				}
				ref, op = sink.DataSourceSlug, sink.OperationRef
			case step.Transform != nil:
				continue
			default:
				return use.Scope{}, forbidden()
			}
			if op == "" || ref == "" {
				return use.Scope{}, forbidden()
			}
			b, err := datasourcerefs.NewRepository().FindEnvironmentBinding(ctx, tx, org, p.Project, p.Pipeline, p.Environment, ref)
			if err != nil {
				return use.Scope{}, err
			}
			if !b.DataSourceActive {
				return use.Scope{}, forbidden()
			}
			snapshot, err := queries.New().FindSnapshot(ctx, tx, org, b.DataSourceSlug, op)
			if err != nil {
				return use.Scope{}, err
			}
			var wrapper struct {
				Statement string `json:"statement"`
			}
			if json.Unmarshal(snapshot.Data, &wrapper) != nil || wrapper.Statement == "" {
				return use.Scope{}, forbidden()
			}
			statement := sha256.Sum256([]byte(wrapper.Statement))
			if step.Query != nil {
				identity, err := digest(ref, op, b.CreatedAt)
				if err != nil {
					return use.Scope{}, err
				}
				var drive slug.Slug
				if b.DataSourceType == model.DataSourceTypeGoogleWorkspace {
					info, err := googleworkspace.DecodeStatement([]byte(wrapper.Statement))
					if err != nil || !info.IsRead() {
						return use.Scope{}, forbidden()
					}
					if info.DriveID != "" {
						h, err := digest(info.DriveID)
						if err != nil {
							return use.Scope{}, err
						}
						drive = slug.Slug(fmt.Sprintf("drive-%x", h[:8]))
					}
				}
				s.Sources = append(s.Sources, use.Source{Statement: statement, SharedDrive: drive, Provider: b.DataSourceType, Connection: b.DataSourceSlug, Resource: ref, Operation: op, Binding: identity})
				continue
			}
			ds, err := datasources.New().FindBySlug(ctx, tx, org, b.DataSourceSlug)
			if err != nil {
				return use.Scope{}, err
			}
			if ds.ReadOnly || ds.Credential == nil || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil {
				return use.Scope{}, forbidden()
			}
			if operator == "" {
				operator = p.Org
			}
			binding, err := digest(b.CreatedAt, b.UpdatedAt, ds.ID, ds.Type, ds.Config, ds.Credential.Slug, ds.Credential.Provider, ds.Credential.Account.ID, ds.Credential.Scopes, snapshot, step.Sink)
			if err != nil {
				return use.Scope{}, err
			}
			s.Grants = append(s.Grants, use.Grant{Action: use.Deliver, Recipient: grants[0].Recipient, Destination: use.Destination{Statement: statement, Target: b.DataSourceSlug, Operator: operator, Provider: ds.Type, Operation: op, Binding: binding}})
		}
		if len(s.Sources) != 1 || operator != "" && len(s.Grants) == len(grants) {
			return use.Scope{}, forbidden()
		}
		return s, nil
	})
}

func ReviewToken(r use.Review, expires time.Time) string {
	hash, err := digest(r, expires.UTC())
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", hash)
}

func (p *Plan) CheckRunner(ctx context.Context) error {
	return p.Authority.check(ctx, p.Authority.caller, "executePipeline", model.ResourcePipelines, model.Execute, model.AuthorizationTarget{Kind: "deployed_pipelines", Slug: p.Pipeline, ProjectSlug: p.Project, EnvironmentSlug: p.Environment})
}
