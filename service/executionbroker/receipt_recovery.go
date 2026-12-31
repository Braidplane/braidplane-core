package executionbroker

import (
	"context"
	"time"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	ledger "github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

// ReceiptPolicy resolves independently approved installation and destination facts.
// Check must enforce current permissions, ownership, binding, credential and source
// limits for the exact operation. Record must enqueue required audit in the same
// transaction. Neither may perform provider I/O.
type ReceiptPolicy interface {
	Bind(context.Context, *run.ReplayCheckpoint) (postgresreceipt.Origin, map[slug.Slug]ReceiptBinding, error)
	Check(context.Context, postgres.DBTX, ReceiptClaim, bool) error
	Record(context.Context, postgres.DBTX, ReceiptClaim, string) error
	ResolveWriter(context.Context, ReceiptClaim) (pg.Config, ReceiptTarget, ReceiptWrite, error)
	ResolveVerifier(context.Context, ReceiptClaim) (pg.Config, ReceiptTarget, error)
}

type ReceiptBinding struct {
	Destination                     postgresreceipt.Destination
	ConcurrencyLimit, QueueCapacity int
	QueueTimeout                    time.Duration
}

// ReceiptRecovery is installed explicitly on both the runner and trusted
// executor. No distribution enables the receipt policy by default.
type ReceiptRecovery struct {
	ReceiptPolicy
	Broker *Broker
}

type receiptAttempt struct {
	recovery      *ReceiptRecovery
	claims        map[slug.Slug]ReceiptClaim
	states        map[slug.Slug]string
	attempt, root string
}

func (r *ReceiptRecovery) Pin(ctx context.Context, c *run.ReplayCheckpoint) error {
	if r == nil || r.ReceiptPolicy == nil || c == nil || !providercall.HasCheck(ctx) {
		return xerror.ReplayUnsafe()
	}
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	origin, bindings, err := r.Bind(ctx, c)
	if err != nil {
		return err
	}
	return c.PinPostgresReceipts(origin, destinationsFor(bindings))
}

func destinationsFor(bindings map[slug.Slug]ReceiptBinding) map[slug.Slug]postgresreceipt.Destination {
	destinations := make(map[slug.Slug]postgresreceipt.Destination, len(bindings))
	for step, b := range bindings {
		destinations[step] = b.Destination
	}
	return destinations
}

// Start reserves the complete initial plan in one transaction. Recovery never
// creates missing reservations, even for apparently unvisited steps.
func (r *ReceiptRecovery) Start(ctx context.Context, c *run.ReplayCheckpoint, report []run.ReceiptStep) (pipelineruntime.SinkRuntime, error) {
	if c == nil {
		return nil, xerror.ReplayUnsafe()
	}
	return r.plan(ctx, c, c.RunSlug, true, report)
}

func (r *ReceiptRecovery) Prepare(ctx context.Context, c *run.ReplayCheckpoint, attempt string, report []run.ReceiptStep) (pipelineruntime.SinkRuntime, error) {
	return r.plan(ctx, c, attempt, false, report)
}

func (r *ReceiptRecovery) plan(ctx context.Context, c *run.ReplayCheckpoint, attempt string, initial bool, report []run.ReceiptStep) (pipelineruntime.SinkRuntime, error) {
	if r == nil || r.Broker == nil || r.ReceiptPolicy == nil || c == nil || c.Pipeline == nil || c.PostgresReceipts == nil ||
		c.RunSlug != c.PostgresReceipts.Origin.Root || attempt == "" || (attempt == c.RunSlug) != initial ||
		!providercall.HasCheck(ctx) {
		return nil, xerror.ReplayUnsafe()
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	origin, bindings, err := r.Bind(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := c.CheckPostgresReceipts(origin, destinationsFor(bindings)); err != nil {
		for i := range report {
			report[i].Refusal = "plan"
		}
		return nil, err
	}
	a := &receiptAttempt{recovery: r, attempt: attempt, root: c.RunSlug, claims: map[slug.Slug]ReceiptClaim{}, states: map[slug.Slug]string{}}
	for _, step := range c.Pipeline.Steps {
		if step.Sink == nil {
			continue
		}
		b := bindings[step.Slug]
		a.claims[step.Slug] = ReceiptClaim{
			Organization: c.OrgSlug, Step: step.Slug, Source: step.Sink.DataSourceSlug, Pin: c.PostgresReceipts.Pins[step.Slug],
			ConcurrencyLimit: b.ConcurrencyLimit, QueueCapacity: b.QueueCapacity, QueueTimeout: b.QueueTimeout,
		}
	}
	err = r.Broker.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		root, err := ledger.LockRoot(ctx, db, c, attempt)
		if err != nil {
			return err
		}
		if initial {
			for step, p := range a.claims {
				if err := root.Reserve(ctx, db, step, p.Pin); err != nil {
					return err
				}
			}
		}
		rows, err := root.Steps(ctx, db)
		if err != nil {
			return err
		}
		if len(rows) == 0 || len(rows) != len(a.claims) {
			return xerror.ReplayUnsafe()
		}
		first := rows[0]
		for _, row := range rows {
			p, ok := a.claims[row.Step]
			if !ok || p.Pin != row.Pin || row.Generation < 1 || row.Generation != first.Generation || row.Owner != first.Owner ||
				(initial && (row.Owner != attempt || row.State != "pending")) || (!initial && row.OwnerStatus != "failed") ||
				(row.State != "pending" && row.State != "in_progress" && row.State != "succeeded") || row.State == "pending" && row.Spent {
				return xerror.ReplayUnsafe()
			}
			p.ClaimID = row.ID
			p.Generation = row.Generation
			if !initial {
				p.Generation++
			}
			if !p.valid() {
				return xerror.ReplayUnsafe()
			}
			a.claims[row.Step] = p
			a.states[row.Step] = row.State
		}
		if !initial {
			if err := root.Take(ctx, db, first, attempt, len(rows)); err != nil {
				return err
			}
		}
		for _, row := range rows {
			p := a.claims[row.Step]
			if err := r.ReceiptPolicy.Check(ctx, db, p, row.State == "pending"); err != nil {
				return err
			}
			if err := r.Record(ctx, db, p, "preflight"); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Persist each positive verification independently. Any unresolved sibling
	// prevents the caller from receiving a dispatcher.
	var blocked error
	byStep := make(map[slug.Slug]*run.ReceiptStep, len(report))
	for i := range report {
		byStep[report[i].Step] = &report[i]
	}
	for _, planned := range c.Pipeline.Steps {
		if planned.Sink == nil {
			continue
		}
		step := byStep[planned.Slug]
		if step == nil {
			return nil, xerror.ReplayUnsafe()
		}
		state := a.states[planned.Slug]
		if state == "pending" {
			step.State = "unvisited"
			continue
		}
		p := a.claims[planned.Slug]
		err = r.Broker.VerifyPostgresReceipt(ctx, p)
		if err == nil {
			err = a.transition(ctx, p, "succeeded", "verified")
		}
		if err == nil {
			step.State = "confirmed"
		} else {
			step.State = "blocked"
			step.Refusal = "unconfirmed"
			if xerror.Is(err, pg.ErrReceiptConflict) {
				step.Refusal = "drift"
			}
			if blocked == nil {
				blocked = err
			}
		}
	}
	if blocked != nil {
		return nil, xerror.ReplayUnsafe().With(blocked)
	}
	return a, nil
}

func receiptStep(p ReceiptClaim, state string) ledger.ReceiptStep {
	return ledger.ReceiptStep{ID: p.ClaimID, Step: p.Step, Generation: p.Generation, Pin: p.Pin, State: state}
}

func (a *receiptAttempt) transition(ctx context.Context, p ReceiptClaim, next, decision string) error {
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	s := receiptStep(p, a.states[p.Step])
	r := a.recovery
	err := r.Broker.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		id, spent, err := s.Guard(ctx, db, p.Organization)
		if err != nil {
			return err
		}
		if next == "in_progress" && spent {
			return xerror.ReplayUnsafe()
		}
		if err := r.ReceiptPolicy.Check(ctx, db, p, decision != "verified"); err != nil {
			return err
		}
		if err := s.Transition(ctx, db, p.Organization, id, next, decision, false); err != nil {
			return err
		}
		return r.Record(ctx, db, p, decision)
	})
	if err == nil {
		a.states[p.Step] = next
	}
	return err
}

func (a *receiptAttempt) Execute(ctx context.Context, in *pipelineruntime.SinkRuntimeInput) error {
	p, ok := a.claims[in.SinkStepSlug]
	if !ok || in.OrgSlug != p.Organization || in.SinkDataSourceSlug != p.Source || in.SinkDataSourceReadOnly ||
		in.RunSlug != a.attempt || in.ReplayIdentity != a.root || !in.ResultPostgres || !providercall.HasCheck(ctx) {
		return xerror.ReplayUnsafe()
	}
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	switch a.states[p.Step] {
	case "succeeded":
		if err := a.recovery.Broker.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
			_, _, err := receiptStep(p, "succeeded").Guard(ctx, db, p.Organization)
			return err
		}); err != nil {
			return err
		}
		in.ReplayDecision = "skip_ledger_succeeded"
	case "pending":
		input, ok := in.SourceResult.Payload()
		if !ok {
			return xerror.ReplayUnsafe()
		}
		if input.RowCount == 0 {
			if in.EmptyInputPolicy == "reject" {
				return xerror.ReplayUnsafe()
			}
			in.DeliveryOutcome = "no_op"
			in.ReplayDecision = "skip_empty_input"
			return nil
		}
		if err := a.transition(ctx, p, "in_progress", "execute_first_attempt"); err != nil {
			return err
		}
		in.ReplayDecision = "execute_first_attempt"
		in.EffectState = run.SinkEffectStateInProgress
		in.DeliveryOutcome = "unknown"
		outcome, err := a.recovery.Broker.WritePostgresReceipt(ctx, p)
		if err != nil {
			return err
		}
		if outcome.Empty {
			return xerror.ReplayUnsafe()
		}
		if err := a.transition(ctx, p, "succeeded", "confirmed"); err != nil {
			return err
		}
	default:
		return xerror.ReplayUnsafe()
	}
	in.EffectState = run.SinkEffectStateSucceeded
	in.DeliveryOutcome = "confirmed"
	return nil
}

func (r *ReceiptRecovery) Check(ctx context.Context, db postgres.DBTX, p ReceiptClaim, write bool) error {
	s := receiptStep(p, "in_progress")
	if _, _, err := s.Guard(ctx, db, p.Organization); err != nil {
		if write {
			return err
		}
		s.State = "succeeded"
		if _, _, err := s.Guard(ctx, db, p.Organization); err != nil {
			return err
		}
	}
	return r.ReceiptPolicy.Check(ctx, db, p, write)
}

func (r *ReceiptRecovery) Consume(ctx context.Context, db postgres.DBTX, p ReceiptClaim) error {
	s := receiptStep(p, "in_progress")
	id, spent, err := s.Guard(ctx, db, p.Organization)
	if err != nil {
		return err
	}
	if spent {
		return xerror.ReplayUnsafe()
	}
	if err := s.Transition(ctx, db, p.Organization, id, "in_progress", "dispatched", true); err != nil {
		return err
	}
	return r.Record(ctx, db, p, "dispatched")
}
