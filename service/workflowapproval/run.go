package workflowapproval

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/workflowuse"
	"github.com/Braidplane/braidplane-core/service/authorization"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

type (
	executionKey struct{}
	execution    struct {
		dispatch Dispatch
		plan     *Plan
		pin      run.WorkflowUse
		source   use.Source
		delivery use.Grant
		replay   bool
	}
)

// Dispatch travels inside the encrypted connector request. Workers rebuild
// the execution context against live authority instead of trusting the sender.
type Dispatch struct {
	Target     Target
	Member     slug.Slug
	Version    int64
	Resolution string
	Pin        run.WorkflowUse
	Replay     bool
	Fire       *run.RunSourceScheduleSummary
}

func Capture(ctx context.Context) *Dispatch {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok {
		return nil
	}
	d := e.dispatch
	return &d
}

func (d Dispatch) Check(ctx context.Context, txm postgres.TransactionManager, org, source slug.Slug, sink bool, statement []byte) error {
	if d.Target.Org != org || d.Pin.Revision <= 0 {
		return forbidden()
	}
	bound, _, err := bind(ctx, txm, d.Target, model.UserEventActor(d.Member), d.Version, d.Resolution, &d.Pin, d.Replay, d.Fire)
	if err != nil {
		return err
	}
	return CheckDispatch(bound, org, source, sink, statement)
}

func Google(t model.DataSourceType) bool {
	return t == model.DataSourceTypeBigQuery || t == model.DataSourceTypeGoogleWorkspace
}

// BindRun captures a decision only at admission. Workers and recovery must
// present the original revision, even if a newer approval looks identical.
func BindRun(ctx context.Context, txm postgres.TransactionManager, t Target, actor model.EventActor, version int64, resolution string, prior *run.WorkflowUse, replay bool) (context.Context, *run.WorkflowUse, error) {
	return bind(ctx, txm, t, actor, version, resolution, prior, replay, nil)
}

// BindSchedule keeps the system actor for execution. Use the approving member
// only to evaluate current permissions. A new approval cannot adopt an old fire.
func BindSchedule(ctx context.Context, txm postgres.TransactionManager, t Target, actor model.EventActor, version int64, resolution string, fire *run.RunSourceScheduleSummary) (context.Context, *run.WorkflowUse, error) {
	if fire == nil || actor.Type != model.EventActorTypeSystem || fire.Timezone != "UTC" || fire.TriggerSlug == "" {
		return ctx, nil, forbidden()
	}
	var d use.Decision
	rev, err := postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (int64, error) {
		rev, raw, err := workflowuse.Latest(ctx, tx, t.Org, t.Key())
		if err != nil {
			return 0, err
		}
		return rev, json.Unmarshal(raw, &d)
	})
	if err != nil || rev == 0 || !d.At.Before(fire.ActualFireAt) || fire.ScheduledFireAt.Before(d.At) {
		return ctx, nil, forbidden()
	}
	return bind(ctx, txm, t, model.UserEventActor(d.Actor.Name), version, resolution, &run.WorkflowUse{Revision: rev, Created: fire.ActualFireAt}, false, fire)
}

func bind(ctx context.Context, txm postgres.TransactionManager, t Target, actor model.EventActor, version int64, resolution string, prior *run.WorkflowUse, replay bool, fire *run.RunSourceScheduleSummary) (context.Context, *run.WorkflowUse, error) {
	if actor.Type != model.EventActorTypeUser || actor.Slug == nil || actor.MCPClientFingerprint != "" || authorization.DelegatedSource(ctx) != "" {
		return ctx, nil, forbidden()
	}
	p, err := Open(ctx, txm, t, authorization.Input{OrgSlug: &t.Org, Source: authorization.SourceSession, UserSlug: *actor.Slug})
	if err != nil {
		return ctx, nil, err
	}
	rev, d, err := p.Current(ctx)
	if err != nil || len(d.Scope.Sources) != 1 || d.Actor != p.Authority.Caller() {
		return ctx, nil, forbidden()
	}
	if fire != nil {
		if d.Scope.Trigger != fire.TriggerSlug || d.Scope.TriggerRevision != fire.TriggerRevision || d.Scope.ScheduleUTC != fire.Cron {
			return ctx, nil, forbidden()
		}
	} else if !replay && d.Scope.Trigger != "" {
		return ctx, nil, forbidden()
	}
	deployment, err := postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (*pipelines.PipelineDeployment, error) {
		return pipelines.New().FindDeployment(ctx, tx, t.Org, t.Project, t.Environment, t.Pipeline)
	})
	if err != nil {
		return ctx, nil, err
	}
	if version != deployment.CurrentVersionID || deployment.CurrentResolutionDigest == nil || *deployment.CurrentResolutionDigest != resolution {
		return ctx, nil, forbidden()
	}
	pin := run.WorkflowUse{Revision: rev, Created: time.Now().UTC()}
	if prior != nil {
		if prior.Revision != rev || prior.Created.IsZero() {
			return ctx, nil, forbidden()
		}
		pin = *prior
	} else if replay {
		return ctx, nil, forbidden()
	}
	e := &execution{dispatch: Dispatch{Target: t, Member: d.Actor.Name, Version: version, Resolution: resolution, Pin: pin, Replay: replay, Fire: fire}, plan: p, pin: pin, source: d.Scope.Sources[0], replay: replay}
	for _, g := range d.Scope.Grants {
		if g.Action == use.Deliver {
			e.delivery = g
		}
	}
	if err = e.check(ctx); err != nil {
		return ctx, nil, err
	}
	return context.WithValue(ctx, executionKey{}, e), &pin, nil
}

func (e *execution) copy(kind string) use.Copy {
	return use.Copy{Kind: kind, Revision: e.pin.Revision, Created: e.pin.Created}
}

func (e *execution) check(ctx context.Context) error {
	action, kind := use.Save, "run"
	if e.replay {
		action, kind = use.Replay, "checkpoint"
	}
	return e.plan.Service.Use(ctx, e.plan.Org, e.plan.Key(), use.Grant{Recipient: e.plan.Authority.Caller(), Action: action}, e.copy(kind), e.plan.CheckRunner)
}

// VerifyPin rejects detached approvals before reading retained inputs.
func VerifyPin(ctx context.Context, pin *run.WorkflowUse) error {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok && pin == nil {
		return nil
	}
	if !ok || pin == nil || *pin != e.pin {
		return forbidden()
	}
	return e.check(ctx)
}

func Bound(ctx context.Context) bool {
	_, ok := ctx.Value(executionKey{}).(*execution)
	return ok
}

func Checkpoint(ctx context.Context) error {
	if e, ok := ctx.Value(executionKey{}).(*execution); ok {
		return e.check(ctx)
	}
	return nil
}

// CheckDelivery returns before provider I/O so the approval transaction
// never holds an organization lock during an external call.
func CheckDelivery(ctx context.Context, source, operation slug.Slug) error {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok {
		return nil
	}
	g := e.delivery
	if g.Action != use.Deliver || g.Destination.Target != source || g.Destination.Operation != operation {
		return forbidden()
	}
	if err := e.check(ctx); err != nil {
		return err
	}
	return e.plan.Service.Use(ctx, e.plan.Org, e.plan.Key(), g, e.copy("run"), e.plan.CheckRunner)
}

// CheckDispatch runs again after credential resolution and on guarded retries.
func CheckDispatch(ctx context.Context, org, source slug.Slug, sink bool, statement []byte) error {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok || org != e.plan.Org {
		return forbidden()
	}
	hash := sha256.Sum256(statement)
	if sink {
		if hash != e.delivery.Destination.Statement {
			return forbidden()
		}
		return CheckDelivery(ctx, source, e.delivery.Destination.Operation)
	}
	if hash != e.source.Statement {
		return forbidden()
	}
	_, err := SourceOperation(ctx, org, source)
	return err
}

func SourceOperation(ctx context.Context, org, source slug.Slug) (slug.Slug, error) {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok {
		return "", nil
	}
	if e.plan.Org != org || e.source.Connection != source || e.replay {
		return "", forbidden()
	}
	return e.source.Operation, e.check(ctx)
}

func SaveResult(ctx context.Context, perform func(context.Context) error) error {
	e, ok := ctx.Value(executionKey{}).(*execution)
	if !ok {
		return forbidden()
	}
	return e.plan.Service.Use(ctx, e.plan.Org, e.plan.Key(), use.Grant{Recipient: e.plan.Authority.Caller(), Action: use.Save}, e.copy("query"), perform)
}
