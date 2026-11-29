package views

import api "github.com/Braidplane/braidplane-core/api-schema/gen/client"

// MemberInvitationActionState stores the authenticated invitation landing outcome.
type MemberInvitationActionState struct {
	Reference     string
	Success       string
	ErrorSummary  string
	ErrorDetails  string
	Invitation    *api.MemberInvitation
	Member        *api.Member
	Declined      bool
	MissingToken  bool
	InvalidReason string
}
