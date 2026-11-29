package views

import "context"

type invitationSignupAvailableKey struct{}

func WithInvitationSignupAvailable(ctx context.Context) context.Context {
	return context.WithValue(ctx, invitationSignupAvailableKey{}, true)
}

func invitationSignupAvailable(ctx context.Context) bool {
	available, _ := ctx.Value(invitationSignupAvailableKey{}).(bool)
	return available
}
