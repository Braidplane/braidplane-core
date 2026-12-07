package authorization

import (
	"context"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

// CanCapturedStandingCompletionAuthority checks the standing principal's
// completion permissions from the closure transaction.
func CanCapturedStandingCompletionAuthority(ctx context.Context, snapshot model.CompletionAuthoritySnapshot, principalID string) (bool, error) {
	if snapshot.PrincipalID != principalID {
		return false, nil
	}
	allowed, err := CanCapturedCompletionAuthority(ctx, snapshot)
	if err != nil || !allowed {
		return allowed, err
	}
	if strings.HasPrefix(snapshot.Scoped.Trigger.TargetID, "project_environments:") {
		allowed, err = CanWithResolvedFacts(ctx, model.Create, model.ResourcePipelineTriggers, snapshot.Scoped.Trigger)
		if err != nil || !allowed {
			return allowed, err
		}
	}
	return CanWithResolvedFacts(ctx, model.Read, model.ResourcePipelines, snapshot.Scoped.DownstreamRead)
}

// CanCapturedCompletionAuthority evaluates only permission facts read from the scoped completion record.
func CanCapturedCompletionAuthority(ctx context.Context, snapshot model.CompletionAuthoritySnapshot) (bool, error) {
	if !snapshot.Valid || snapshot.PrincipalID == "" {
		return false, nil
	}
	for _, requirement := range []struct {
		action   model.Action
		resource model.Resource
		facts    model.AuthorizationFacts
	}{
		{model.Read, model.ResourcePipelines, snapshot.Scoped.Upstream},
		{model.Update, model.ResourcePipelineTriggers, snapshot.Scoped.Trigger},
		{model.Execute, model.ResourcePipelines, snapshot.Scoped.Downstream},
	} {
		allowed, err := CanWithResolvedFacts(ctx, requirement.action, requirement.resource, requirement.facts)
		if err != nil || !allowed {
			return false, err
		}
	}
	return true, nil
}
