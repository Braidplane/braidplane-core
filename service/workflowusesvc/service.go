package workflowusesvc

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/postgres/workflowuse"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
)

// Authority is supplied by the owning authorization boundary. Resolve must
// reject missing/disconnected sources and return the live definition. For
// delivery, CheckUse must recheck both dispatcher and recipient permissions,
// as well as the author's continuing authority, even for queued work.
type Authority interface {
	Resolve(context.Context, slug.Slug, slug.Slug) (Scope, error)
	Authorizer(context.Context, Scope) (Principal, error)
	Withdrawer(context.Context, slug.Slug, Principal) (Principal, error)
	CheckUse(context.Context, Scope, Principal, Grant) error
}

type Service struct {
	txm       postgres.TransactionManager
	clock     clock.Clock
	authority Authority
}

func New(txm postgres.TransactionManager, clk clock.Clock, authority Authority) (*Service, error) {
	if txm == nil || clk == nil || authority == nil {
		return nil, xerror.Unexpected().Detail("workflow approval dependencies required")
	}
	return &Service{txm, clk, authority}, nil
}

type Review struct {
	Scope      Scope
	Authorizer Principal
	Notice     int
	Revision   int64
}

func (s *Service) resolve(ctx context.Context, org, workflow slug.Slug, settings []byte) (Scope, error) {
	scope, err := s.authority.Resolve(ctx, org, workflow)
	if err != nil {
		return Scope{}, err
	}
	scope.Retention, err = retentionsvc.PolicyFromSettings(settings)
	if err != nil {
		return Scope{}, err
	}
	if scope.Organization != org || scope.Workflow != workflow || !scope.valid() {
		return Scope{}, denied()
	}
	scope.Grants = slices.Clone(scope.Grants)
	scope.Sources = slices.Clone(scope.Sources)
	return scope, nil
}

func (s *Service) Review(ctx context.Context, org, workflow slug.Slug) (Review, error) {
	return postgres.InRead(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (Review, error) {
		organization, err := organizations.NewRepository().FindBySlug(ctx, tx, org)
		if err != nil {
			return Review{}, err
		}
		scope, err := s.resolve(ctx, org, workflow, organization.Settings)
		if err != nil {
			return Review{}, err
		}
		actor, err := s.authority.Authorizer(ctx, scope)
		if err != nil {
			return Review{}, err
		}
		if !actor.valid() || actor.Kind != "member" {
			return Review{}, denied()
		}
		rev, _, err := workflowuse.Latest(ctx, tx, org, workflow)
		return Review{scope, actor, NoticeVersion, rev}, err
	})
}

// WithdrawApproval needs only the reviewed revision. An administrator can
// withdraw a decision even after the workflow or source has been removed.
func (s *Service) WithdrawApproval(ctx context.Context, org, workflow slug.Slug, revision int64) (int64, error) {
	if revision <= 0 || !valid(org, workflow) {
		return 0, denied()
	}
	return s.decide(ctx, Review{Scope: Scope{Organization: org, Workflow: workflow}, Notice: NoticeVersion, Revision: revision}, Withdraw, time.Time{})
}

// Decide serializes changes with retention updates and rejects stale reviews.
func (s *Service) Decide(ctx context.Context, review Review, outcome string, expires time.Time) (int64, error) {
	if outcome != Approve && outcome != Decline {
		return 0, denied()
	}
	return s.decide(ctx, review, outcome, expires)
}

func (s *Service) decide(ctx context.Context, review Review, outcome string, expires time.Time) (int64, error) {
	org, workflow := review.Scope.Organization, review.Scope.Workflow
	var revision int64
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		organization, err := organizations.NewRepository().FindBySlugForUpdate(ctx, tx, org)
		if err != nil {
			return err
		}
		rev, raw, err := workflowuse.Latest(ctx, tx, org, workflow)
		if err != nil {
			return err
		}
		if rev != review.Revision || review.Notice != NoticeVersion {
			return denied()
		}
		now := s.clock.Now().UTC().Truncate(time.Microsecond)
		d := Decision{Outcome: outcome, Notice: NoticeVersion, At: now}
		switch outcome {
		case Withdraw:
			var previous Decision
			if json.Unmarshal(raw, &previous) != nil || previous.Outcome != Approve || previous.Scope.Organization != org || previous.Scope.Workflow != workflow {
				return denied()
			}
			d.Scope = previous.Scope
			d.Actor, err = s.authority.Withdrawer(ctx, org, previous.Actor)
			if err != nil {
				return err
			}
		case Approve, Decline:
			d.Scope, err = s.resolve(ctx, org, workflow, organization.Settings)
			if err != nil {
				return err
			}
			d.Actor, err = s.authority.Authorizer(ctx, d.Scope)
			if err != nil {
				return err
			}
			if d.Actor != review.Authorizer || !reflect.DeepEqual(review.Scope, d.Scope) {
				return denied()
			}
			if outcome == Approve {
				if !expires.IsZero() && !expires.After(now) {
					return denied()
				}
				d.Expires = expires.UTC()
			}
		default:
			return denied()
		}
		if !d.Actor.valid() || d.Actor.Kind != "member" {
			return denied()
		}
		encoded, err := json.Marshal(d)
		if err != nil {
			return xerror.Unexpected().With(err)
		}
		revision, err = workflowuse.Append(ctx, tx, org, workflow, encoded)
		return err
	})
	if err != nil {
		return 0, err
	}
	return revision, nil
}

// Use runs the protected operation only after a fresh check. Pass persisted
// provenance for reads, replays and queued work, never a request-supplied
// revision. Keep the callback limited to the actual read or dispatch.
func (s *Service) Use(ctx context.Context, org, workflow slug.Slug, grant Grant, provenance Copy, perform func(context.Context) error) error {
	if provenance.Revision <= 0 {
		return denied()
	}
	return s.use(ctx, org, workflow, grant, &provenance, "", "", perform)
}

// QueryHistory opens a fresh saved-query read. The query itself filters by
// the current decision and the database creation time. Queued work must use
// Use with its original provenance instead.
func (s *Service) QueryHistory(ctx context.Context, org, workflow, source, operation slug.Slug, recipient Principal, perform func(context.Context) error) error {
	return s.use(ctx, org, workflow, Grant{Action: Read, Recipient: recipient}, nil, source, operation, perform)
}

func (s *Service) use(ctx context.Context, org, workflow slug.Slug, grant Grant, origin *Copy, source, operation slug.Slug, perform func(context.Context) error) error {
	if perform == nil || !grant.valid() {
		return denied()
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		organization, err := organizations.NewRepository().FindBySlugForUpdate(ctx, tx, org)
		if err != nil {
			return err
		}
		rev, raw, err := workflowuse.Latest(ctx, tx, org, workflow)
		if err != nil {
			return err
		}
		var d Decision
		if rev <= 0 || (origin != nil && rev != origin.Revision) || json.Unmarshal(raw, &d) != nil {
			return denied()
		}
		current, err := s.resolve(ctx, org, workflow, organization.Settings)
		if err != nil {
			return err
		}
		if err = s.authority.CheckUse(ctx, current, d.Actor, grant); err != nil {
			return err
		}
		now := s.clock.Now().UTC()
		provenance := Copy{Kind: "query", Created: now, Revision: rev}
		if origin != nil {
			provenance = *origin
		} else if len(current.Sources) != 1 || operation == "" || current.Sources[0].Connection != source || current.Sources[0].Operation != operation {
			return denied()
		}
		if !d.permits(now, current, grant, provenance, rev) {
			return denied()
		}
		// Only a single, named saved operation can use query history.
		if provenance.Kind == "query" && len(current.Sources) == 1 && (grant.Action == Read || grant.Action == Save) {
			src := current.Sources[0]
			if src.Operation != "" {
				ctx = queries.WithHistoryFilter(ctx, tx, org, src.Connection, src.Operation, rev, grant.Action == Save, now.AddDate(0, 0, -current.Retention.QueryExecutionRetentionDays))
			}
		}
		return perform(ctx)
	})
}
