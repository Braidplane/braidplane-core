// Package writegate lets runtime orchestration guard an adapter's prepared provider write.
package writegate

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ErrSkipped stops provider dispatch when a completed effect is reused.
var ErrSkipped = xerror.New(xerror.KindUnavailable, "CONNECTOR_WRITE_SKIPPED", "connector write skipped")

// ErrReconcileOnly requests readback of a claimed effect without provider dispatch.
var ErrReconcileOnly = xerror.New(xerror.KindUnavailable, "CONNECTOR_WRITE_RECONCILE_ONLY", "claimed write requires readback")

// ErrOutcomeUnknown refuses to replace a writer whose effect remains unresolved.
var ErrOutcomeUnknown = xerror.ReplayUnsafe().WithPublicDetail("The existing write claim has no confirmed outcome. Recovery cannot dispatch another writer; reconcile the provider effect first.")

// ErrAcknowledgementUncertain reports a possible write whose outcome Core cannot confirm.
var ErrAcknowledgementUncertain = xerror.New(xerror.KindUnavailable, "SINK_ACKNOWLEDGEMENT_UNCERTAIN", "Core could not confirm the write").
	WithPublicDetail("Check the destination before recovering this run. Automatic retry is disabled.")

// IsAcknowledgementUncertain includes rejected acknowledgement rules. A provider
// can queue a write or apply part of it before returning a rejected response.
func IsAcknowledgementUncertain(err error) bool {
	return xerror.Is(err, ErrAcknowledgementUncertain) || xerror.Is(err, xerror.HTTPAcknowledgementRejected()) ||
		xerror.Is(err, xerror.HTTPAcknowledgementUncertain())
}

// AcknowledgementHint returns connector guidance when a write needs a specific check.
func AcknowledgementHint(err error) string {
	switch {
	case xerror.Is(err, xerror.HTTPAcknowledgementRejected()):
		return "The HTTP response rejected the acknowledgement contract. Verify remote state before retrying; a rejected acknowledgement does not prove that the write was rolled back."
	case xerror.Is(err, xerror.HTTPAcknowledgementUncertain()):
		return "The HTTP write outcome is uncertain. Verify remote state before retrying; automatic retries are disabled."
	default:
		return ""
	}
}

// ErrPreparationFailed preserves a safe local failure across execution-worker transport.
var ErrPreparationFailed = xerror.New(xerror.KindInvalidInput, "SINK_CONFIGURATION_INVALID", "sink configuration is invalid")

type undispatchedError struct{ cause error }

func (e *undispatchedError) Error() string { return e.cause.Error() }
func (e *undispatchedError) Unwrap() error { return e.cause }

// MarkUndispatched preserves an error from a boundary that sent no provider write.
func MarkUndispatched(err error) error {
	if err == nil {
		return nil
	}
	return &undispatchedError{cause: err}
}

// IsUndispatched requires positive evidence that no provider write was sent.
func IsUndispatched(err error) bool {
	var proof *undispatchedError
	return xerror.As(err, &proof) && !xerror.Is(err, ErrAcknowledgementUncertain) && !xerror.Is(err, ErrOutcomeUnknown)
}

type contextKey struct{}

// HasGuard identifies sink writes that require admission at the provider boundary.
func HasGuard(ctx context.Context) bool {
	_, ok := ctx.Value(contextKey{}).(func(context.Context) error)
	return ok
}

// WithBeforeWrite installs the durable-effect guard for this sink execution.
func WithBeforeWrite(ctx context.Context, guard func(context.Context) error) context.Context {
	return context.WithValue(ctx, contextKey{}, guard)
}

// BeforeWrite runs after local preparation and immediately before provider dispatch.
// Standalone connector executions have no runtime effect guard.
func BeforeWrite(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return xerror.Unexpected().With(err)
	}
	guard, ok := ctx.Value(contextKey{}).(func(context.Context) error)
	if !ok {
		return nil
	}
	return guard(ctx)
}
