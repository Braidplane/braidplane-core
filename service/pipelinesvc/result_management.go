package pipelinesvc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// ResultManagement is the row-free adapter contract. Protection must check
// the exact action and digest against the current protected environment.
type ResultManagement struct {
	Transactions postgres.TransactionManager
	Permissions  authorization.Service
	Protection   func(context.Context, postgres.DBTX, authorization.ResultManager, string, string) error
	MaxDays      int
}

type ResultStatus struct {
	State                 string
	CapturedAt, ExpiresAt time.Time
	Policy                resultcapture.Policy
}

func (s ResultManagement) run(ctx context.Context, m authorization.ResultManager, action string, value any, fn func(context.Context, *dbgen.Queries) error) error {
	ctx = postgres.ForkTransactionChecks(postgres.WithoutTransaction(ctx))
	if s.Transactions == nil || s.Protection == nil || m.Check(ctx, s.Permissions) != nil {
		return authorization.ErrApplicationUnavailable
	}
	return s.Transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if s.Protection(ctx, tx, m, action, resultcapture.Digest(value)) != nil {
			return authorization.ErrApplicationUnavailable
		}
		return fn(ctx, dbgen.New(tx))
	})
}

// Configure installs the next-attempt policy. A nil policy explicitly disables capture.
func (s ResultManagement) Configure(ctx context.Context, m authorization.ResultManager, p *resultcapture.Policy) error {
	o, j, e, l := m.Scope()
	if p == nil {
		return s.run(ctx, m, "disable", nil, func(ctx context.Context, q *dbgen.Queries) error {
			if q.DisablePipelineResult(ctx, dbgen.DisablePipelineResultParams{Org: o.String(), Project: j.String(), Environment: e.String(), Pipeline: l.String()}) != nil {
				return authorization.ErrApplicationUnavailable
			}
			return nil
		})
	}
	policy := *p
	if policy.Days == 0 {
		policy.Days = 7
	}
	if policy.Validate() != nil || s.MaxDays < 0 || s.MaxDays > 0 && policy.Days > s.MaxDays {
		return resultcapture.ErrInvalid
	}
	data, err := json.Marshal(policy)
	if err != nil {
		return resultcapture.ErrInvalid
	}
	return s.run(ctx, m, "configure", policy, func(ctx context.Context, q *dbgen.Queries) error {
		n, err := q.ConfigurePipelineResult(ctx, dbgen.ConfigurePipelineResultParams{Org: o.String(), Project: j.String(), Environment: e.String(), Pipeline: l.String(), Policy: data})
		if n != 1 || err != nil {
			return authorization.ErrApplicationUnavailable
		}
		return nil
	})
}

func (s ResultManagement) Delete(ctx context.Context, m authorization.ResultManager, attempt slug.Slug) error {
	o, j, e, l := m.Scope()
	return s.run(ctx, m, "delete", attempt, func(ctx context.Context, q *dbgen.Queries) error {
		n, err := q.DeletePipelineResult(ctx, dbgen.DeletePipelineResultParams{Org: o.String(), Project: j.String(), Environment: e.String(), Pipeline: l.String(), Attempt: attempt.String()})
		if n != 1 || err != nil {
			return authorization.ErrApplicationUnavailable
		}
		return nil
	})
}

func (s ResultManagement) Status(ctx context.Context, m authorization.ResultManager, attempt slug.Slug) (ResultStatus, error) {
	o, j, e, l := m.Scope()
	var status ResultStatus
	err := s.run(ctx, m, "status", attempt, func(ctx context.Context, q *dbgen.Queries) error {
		row, err := q.PipelineResultStatus(ctx, dbgen.PipelineResultStatusParams{Org: o.String(), Project: j.String(), Environment: e.String(), Pipeline: l.String(), Attempt: attempt.String()})
		if err != nil || json.Unmarshal(row.Policy, &status.Policy) != nil {
			return authorization.ErrApplicationUnavailable
		}
		status.State = row.Status
		status.CapturedAt = row.CapturedAt.Time
		status.ExpiresAt = row.ExpiresAt.Time
		return nil
	})
	if err != nil {
		return ResultStatus{}, err
	}
	return status, nil
}
