package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

type authorizedQueueParentKey struct{}

// QueuedChildAuthorization is a checked handoff to another consented operation on the same target.
type QueuedChildAuthorization struct {
	binding mcpauth.QueuedAuthorization
	tx      postgres.DBTX
}

// PrepareQueuedChildAuthorization checks the new scope and every target before the caller queues a child.
func PrepareQueuedChildAuthorization(ctx context.Context, input Input, additional ...Input) (QueuedChildAuthorization, error) {
	checked, ok := ctx.Value(authorizedQueueParentKey{}).(QueuedChildAuthorization)
	parent, tx := checked.binding, checked.tx
	scope := DelegationScopeKey(input.Source, input.Operation)
	if !ok || input.OrgSlug == nil || *input.OrgSlug == "" || scope == "" {
		return QueuedChildAuthorization{}, ErrQueuedDelegationDenied
	}
	if err := checkQueuedCredential(ctx, tx, parent, input); err != nil {
		return QueuedChildAuthorization{}, err
	}
	facts, err := authstore.Resolve(ctx, tx, *input.OrgSlug, input.UserSlug, input.APIKeySlug, input.Target)
	if err != nil {
		return QueuedChildAuthorization{}, err
	}
	if !facts.Valid || facts.PrincipalID != parent.PrincipalID || facts.OrganizationID != parent.OrganizationID ||
		facts.ProjectID != parent.ProjectID || facts.EnvironmentID != parent.EnvironmentID || facts.TargetID != parent.TargetID ||
		!permitsOperation(input, facts) {
		return QueuedChildAuthorization{}, ErrQueuedAuthorityLost
	}
	allowed, err := evaluateTenant(ctx, input, facts)
	if err != nil {
		return QueuedChildAuthorization{}, err
	}
	if !allowed {
		return QueuedChildAuthorization{}, ErrQueuedAuthorityLost
	}
	targets, err := queuedTargetsDigest(ctx, tx, input, parent.PrincipalID, additional)
	if err != nil {
		return QueuedChildAuthorization{}, err
	}
	parent.OperationScopeKey = scope
	parent.AdditionalTargetsDigest = targets
	return QueuedChildAuthorization{binding: parent, tx: tx}, nil
}

// Bind stores the child request and checked authority in the same transaction that queues the child.
func (child QueuedChildAuthorization) Bind(ctx context.Context, jobID int64, request any) error {
	if jobID <= 0 || child.binding.GrantID <= 0 || jobID == child.binding.JobID {
		return ErrQueuedDelegationDenied
	}
	return saveQueuedDelegationBinding(ctx, child.tx, child.binding, jobID, request)
}
