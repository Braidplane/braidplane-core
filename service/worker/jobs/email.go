//go:generate -command enumer go tool -modfile=../../../tools/go.mod enumer
//go:generate enumer -type=EmailType -output=email_type_string.go -text -json -linecomment
package jobs

import (
	"time"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const EmailQueue = "email"

// EmailVerificationTTL is also used to age out jobs queued before they carried a deadline.
const EmailVerificationTTL = 24 * time.Hour

type EmailType int

// UsesAccountSendBudget identifies account emails that a user is waiting for.
func (t EmailType) UsesAccountSendBudget() bool {
	return t == EmailTypeVerification || t == EmailTypePasswordReset || t == EmailTypeSessionMFA
}

const (
	EmailTypeUnknown       EmailType = iota // unknown
	EmailTypeVerification                   // verification
	EmailTypePasswordReset                  // password_reset
	EmailTypeSessionMFA                     // session_mfa
	EmailTypeInvitation                     // invitation
	EmailTypeNotification                   // notification
	EmailTypeMessage                        // message
)

// EmailRecipient is the minimal durable identity needed to deliver an email.
type EmailRecipient struct {
	Slug     slug.Slug `json:"slug"`
	Email    string    `json:"email"`
	FullName string    `json:"full_name"`
	Locale   string    `json:"locale"`
}

// NewEmailRecipient strips profile-only PII before an email job is persisted.
func NewEmailRecipient(user *model.User) EmailRecipient {
	if user == nil {
		return EmailRecipient{}
	}
	return EmailRecipient{
		Slug:     user.Slug,
		Email:    user.Email,
		FullName: user.FullName,
		Locale:   user.Locale,
	}
}

// ToUser converts the recipient shape back to the email service contract.
func (r EmailRecipient) ToUser() model.User {
	return model.User{
		Slug:     r.Slug,
		Email:    r.Email,
		FullName: r.FullName,
		Locale:   r.Locale,
	}
}

// EmailSendArgs is the durable River payload for sending outbound email.
type EmailSendArgs struct {
	Delegated                bool                             `json:"delegated,omitempty"`
	ValidationEmail          *ValidationEmailDelivery         `json:"validation_email,omitempty"`
	Type                     EmailType                        `json:"type"`
	User                     EmailRecipient                   `json:"user"`
	Invitation               model.MemberInvitationEmail      `json:"invitation,omitempty"`
	NotificationRecipient    model.NotificationEmailRecipient `json:"notification_recipient,omitempty"`
	Notification             model.NotificationEmail          `json:"notification,omitempty"`
	OrganizationSlug         slug.Slug                        `json:"organization_slug,omitempty"`
	AlertDeliveryAttemptSlug slug.Slug                        `json:"alert_delivery_attempt_slug,omitempty"`
	Link                     string                           `json:"link"`
	EncryptedToken           []byte                           `json:"encrypted_token,omitempty"`
	EncryptedCode            []byte                           `json:"encrypted_code,omitempty"`
	VerificationExpiresAt    *time.Time                       `json:"verification_expires_at,omitempty"`
	VerificationDocument     string                           `json:"verification_document,omitempty"`
	Subject                  string                           `json:"subject,omitempty"`
	Body                     string                           `json:"body,omitempty"`
}

// ValidationEmailDelivery identifies a pinned recipient without putting its address in River.
type ValidationEmailDelivery struct {
	ValidationAlertDelivery
	RecordSlug      slug.Slug `json:"record_slug"`
	DestinationSlug slug.Slug `json:"destination_slug"`
	AlertPolicySlug slug.Slug `json:"alert_policy_slug"`
	RecipientIndex  int       `json:"recipient_index"`
}

func (EmailSendArgs) Kind() string {
	return "email_send"
}

func (a EmailSendArgs) InsertOpts() river.InsertOpts {
	opts := river.InsertOpts{Queue: EmailQueue, Priority: 2}
	if a.Type.UsesAccountSendBudget() {
		opts.Priority = 1
	}
	return opts
}

// DelegatedValidationEmailQueue is isolated from workers that only understand native email jobs.
const DelegatedValidationEmailQueue = "validation_email_delegated"

type DelegatedValidationEmailArgs EmailSendArgs

func (DelegatedValidationEmailArgs) Kind() string { return "validation_email_delegated" }

func (a DelegatedValidationEmailArgs) InsertOpts() river.InsertOpts {
	opts := EmailSendArgs(a).InsertOpts()
	opts.Queue = DelegatedValidationEmailQueue
	return opts
}
