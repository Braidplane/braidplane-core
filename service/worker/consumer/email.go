package consumer

import (
	"context"
	"log/slog"
	"net/url"
	"time"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/logging"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/email"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

const emailSendInterval = 5 * time.Second

const notificationEmailDeliveryFailedMessage = "Email delivery failed. Check worker logs for provider details."

var errEmailVerificationExpired = xerror.New(xerror.KindInvalidInput, "EMAIL_VERIFICATION_EXPIRED", "email verification code expired")

// AlertDeliveryAttemptRecorder persists notification email delivery diagnostics.
type AlertDeliveryAttemptRecorder interface {
	MarkAlertDeliveryAttemptSent(ctx context.Context, params notificationsvc.MarkAlertDeliveryAttemptSentParams) error
	MarkAlertDeliveryAttemptFailed(ctx context.Context, params notificationsvc.MarkAlertDeliveryAttemptFailedParams) error
}

// ValidationEmailProcessor checks and dispatches a queued delegated validation email.
type ValidationEmailProcessor interface {
	ProcessQueuedValidationEmail(context.Context, int64, jobs.EmailSendArgs, func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error) error
}

// WithValidationEmailProcessor binds queued authorization to the existing SMTP worker.
func WithValidationEmailProcessor(processor ValidationEmailProcessor) EmailSendWorkerOption {
	return func(w *emailSendWorker) {
		w.validationEmailProcessor = processor
	}
}

// EmailSendWorkerOption customizes optional worker collaborators.
type EmailSendWorkerOption func(*emailSendWorker)

// WithEmailSendLimiter shares the SMTP send budget across worker replicas.
func WithEmailSendLimiter(limiter httpsecurity.AbuseLimiter) EmailSendWorkerOption {
	return func(w *emailSendWorker) {
		if limiter != nil {
			w.sendLimiter = limiter
		}
	}
}

// WithAlertDeliveryAttemptRecorder records notification email delivery diagnostics.
func WithAlertDeliveryAttemptRecorder(recorder AlertDeliveryAttemptRecorder) EmailSendWorkerOption {
	return func(w *emailSendWorker) {
		w.alertDeliveryAttemptRecorder = recorder
	}
}

func NewEmailSendWorker(
	emailSvc email.Service,
	tokenCipher crypto.AES256,
	logger *slog.Logger,
	options ...EmailSendWorkerOption,
) river.Worker[jobs.EmailSendArgs] {
	return newEmailSendWorker(emailSvc, tokenCipher, logger, options...)
}

// NewEmailSendWorkers shares one limiter across the native and delegated email queues.
func NewEmailSendWorkers(emailSvc email.Service, tokenCipher crypto.AES256, logger *slog.Logger,
	options ...EmailSendWorkerOption,
) (river.Worker[jobs.EmailSendArgs], river.Worker[jobs.DelegatedValidationEmailArgs]) {
	worker := newEmailSendWorker(emailSvc, tokenCipher, logger, options...)
	return worker, &delegatedValidationEmailWorker{worker: worker}
}

func newEmailSendWorker(emailSvc email.Service, tokenCipher crypto.AES256, logger *slog.Logger,
	options ...EmailSendWorkerOption,
) *emailSendWorker {
	worker := &emailSendWorker{
		emailSvc:    emailSvc,
		tokenCipher: tokenCipher,
		sendLimiter: httpsecurity.NewMemoryAbuseLimiter(),
		logger:      logger,
	}
	for _, option := range options {
		if option != nil {
			option(worker)
		}
	}
	return worker
}

type emailSendWorker struct {
	river.WorkerDefaults[jobs.EmailSendArgs]

	emailSvc                     email.Service
	sendLimiter                  httpsecurity.AbuseLimiter
	tokenCipher                  crypto.AES256
	alertDeliveryAttemptRecorder AlertDeliveryAttemptRecorder
	validationEmailProcessor     ValidationEmailProcessor
	logger                       *slog.Logger
}

func (w *emailSendWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.EmailSendArgs],
) error {
	if job.Args.Delegated || job.Args.ValidationEmail != nil {
		return xerror.Wrapf("cancel notification email: %w", river.JobCancel(authorization.ErrQueuedDelegationDenied))
	}
	return w.process(ctx, job)
}

type delegatedValidationEmailWorker struct {
	river.WorkerDefaults[jobs.DelegatedValidationEmailArgs]
	worker *emailSendWorker
}

func (w *delegatedValidationEmailWorker) Work(ctx context.Context, job *river.Job[jobs.DelegatedValidationEmailArgs]) error {
	args := jobs.EmailSendArgs(job.Args)
	if job.JobRow == nil || !args.Delegated || args.ValidationEmail == nil {
		return xerror.Wrapf("cancel notification email: %w", river.JobCancel(authorization.ErrQueuedDelegationDenied))
	}
	return w.worker.process(ctx, &river.Job[jobs.EmailSendArgs]{JobRow: job.JobRow, Args: args})
}

func (w *emailSendWorker) process(ctx context.Context, job *river.Job[jobs.EmailSendArgs]) error {
	args := job.Args
	if verificationExpired(job, time.Now()) {
		return xerror.Wrapf("cancel expired verification email: %w", river.JobCancel(errEmailVerificationExpired))
	}

	// Reserve part of the total SMTP budget for first attempts at account mail.
	scope := "worker.email.standard"
	if args.Type.UsesAccountSendBudget() && riverProviderAttempt(job) == 1 {
		scope = "worker.email.account"
	}
	decision, err := w.sendLimiter.Attempt(ctx, httpsecurity.AbuseLimit{
		Scope: scope, Key: "smtp", Limit: 1, Window: emailSendInterval,
	})
	if err != nil {
		return xerror.Wrapf("check email send limit: %w", err)
	}
	if !decision.Allowed {
		return xerror.Wrapf("wait for email send budget: %w", river.JobSnooze(max(time.Second, time.Until(decision.ResetAt))))
	}
	if verificationExpired(job, time.Now()) {
		return xerror.Wrapf("cancel expired verification email: %w", river.JobCancel(errEmailVerificationExpired))
	}

	delegated := args.Delegated || args.ValidationEmail != nil
	if delegated && w.validationEmailProcessor == nil {
		return xerror.Wrapf("cancel notification email: %w", river.JobCancel(authorization.ErrQueuedDelegationDenied))
	}
	if w.validationEmailProcessor != nil {
		var jobID int64
		if job.JobRow != nil {
			jobID = job.ID
		}
		err := w.validationEmailProcessor.ProcessQueuedValidationEmail(ctx, jobID, args, w.emailSvc.Notification)
		if err != nil {
			if disposition := notificationDeliveryJobDisposition(err); disposition != nil {
				return disposition
			}
			return err
		}
		if delegated {
			return nil
		}
	}

	user := args.User.ToUser()
	w.logger.InfoContext(
		ctx,
		"email send job started",
		slog.String("type", args.Type.String()),
		slog.String("user_slug", user.Slug.String()),
	)

	switch args.Type {
	case jobs.EmailTypeVerification:
		code, codeErr := w.decryptedToken(args, "encrypted email verification token is required", "decrypt email verification token")
		if codeErr != nil {
			err = codeErr
			break
		}
		err = w.emailSvc.EmailVerification(ctx, &user, args.Link, code, args.VerificationDocument)
	case jobs.EmailTypePasswordReset:
		code, codeErr := w.decryptedToken(args, "encrypted password reset token is required", "decrypt password reset token")
		if codeErr != nil {
			err = codeErr
			break
		}
		err = w.emailSvc.PasswordReset(ctx, &user, args.Link, code)
	case jobs.EmailTypeSessionMFA:
		code, codeErr := w.decryptedCode(args)
		if codeErr != nil {
			err = codeErr
			break
		}
		err = w.emailSvc.SessionMFA(ctx, &user, code)
	case jobs.EmailTypeInvitation:
		acceptanceLink, linkErr := w.tokenizedLink(args, "encrypted member invitation token is required", "decrypt member invitation token")
		if linkErr != nil {
			err = linkErr
			break
		}
		err = w.emailSvc.MemberInvitation(ctx, args.Invitation, acceptanceLink)
	case jobs.EmailTypeNotification:
		err = w.emailSvc.Notification(ctx, args.NotificationRecipient, args.Notification)
	case jobs.EmailTypeMessage:
		if args.Subject == "" || args.Body == "" {
			err = xerror.ValidationFailed().Detail("email subject and body are required")
			break
		}
		err = w.emailSvc.Message(ctx, &user, args.Subject, args.Body)
	default:
		err = xerror.ValidationFailed().Detailf("unsupported email type %q", args.Type)
	}
	if err != nil {
		smtpFailure := email.SMTPFailureCategory(err)
		switch smtpFailure {
		case email.SMTPMailboxNotFound:
			err = xerror.New(xerror.KindNotFound, smtpFailure, "SMTP recipient mailbox not found (5.1.1)")
		case email.SMTPPolicyRejected:
			err = xerror.New(xerror.KindUnavailable, smtpFailure, "SMTP policy rejected delivery (5.7.1)").With(err)
		}
		if markErr := w.recordAlertDeliveryAttemptFailed(ctx, job, args, err); markErr != nil {
			w.logger.ErrorContext(ctx, "alert delivery attempt failure diagnostic update failed", logging.ErrorAttr(markErr))
		}
		w.logger.ErrorContext(ctx, "email send job failed", logging.ErrorAttr(err))
		if smtpFailure == email.SMTPMailboxNotFound {
			return xerror.Wrapf("cancel email for missing mailbox: %w", river.JobCancel(err))
		}
		return err
	}

	if err := w.recordAlertDeliveryAttemptSent(ctx, job, args); err != nil {
		w.logger.ErrorContext(ctx, "alert delivery attempt success diagnostic update failed", logging.ErrorAttr(err))
	}
	w.logger.InfoContext(ctx, "email send job succeeded", slog.String("email_type", args.Type.String()))
	return nil
}

func verificationExpired(job *river.Job[jobs.EmailSendArgs], now time.Time) bool {
	if job.Args.Type != jobs.EmailTypeVerification {
		return false
	}
	if expiresAt := job.Args.VerificationExpiresAt; expiresAt != nil {
		return !now.Before(*expiresAt)
	}
	return job.JobRow != nil && !now.Before(job.CreatedAt.Add(jobs.EmailVerificationTTL))
}

// recordAlertDeliveryAttemptSent marks successful notification email execution as best-effort diagnostics.
func (w *emailSendWorker) recordAlertDeliveryAttemptSent(
	ctx context.Context,
	job *river.Job[jobs.EmailSendArgs],
	args jobs.EmailSendArgs,
) error {
	if args.Type != jobs.EmailTypeNotification || args.AlertDeliveryAttemptSlug == "" {
		return nil
	}
	if w.alertDeliveryAttemptRecorder == nil {
		return xerror.Unexpected().Detail("alert delivery attempt recorder is required")
	}
	return w.alertDeliveryAttemptRecorder.MarkAlertDeliveryAttemptSent(ctx, notificationsvc.MarkAlertDeliveryAttemptSentParams{
		OrgSlug:         args.OrganizationSlug,
		AttemptSlug:     args.AlertDeliveryAttemptSlug,
		ProviderAttempt: riverProviderAttempt(job),
	})
}

// recordAlertDeliveryAttemptFailed records failure diagnostics while preserving the original retry error.
func (w *emailSendWorker) recordAlertDeliveryAttemptFailed(
	ctx context.Context,
	job *river.Job[jobs.EmailSendArgs],
	args jobs.EmailSendArgs,
	cause error,
) error {
	if args.Type != jobs.EmailTypeNotification || args.AlertDeliveryAttemptSlug == "" {
		return nil
	}
	if w.alertDeliveryAttemptRecorder == nil {
		return xerror.Unexpected().Detail("alert delivery attempt recorder is required")
	}
	return w.alertDeliveryAttemptRecorder.MarkAlertDeliveryAttemptFailed(ctx, notificationsvc.MarkAlertDeliveryAttemptFailedParams{
		OrgSlug:         args.OrganizationSlug,
		AttemptSlug:     args.AlertDeliveryAttemptSlug,
		ProviderAttempt: riverProviderAttempt(job),
		ErrorCategory:   errorCategory(cause),
		ErrorMessage:    notificationEmailDeliveryFailedMessage,
	})
}

// riverProviderAttempt returns River's attempt count with a safe first-attempt fallback.
func riverProviderAttempt(job *river.Job[jobs.EmailSendArgs]) int {
	if job == nil || job.JobRow == nil || job.Attempt <= 0 {
		return 1
	}
	return job.Attempt
}

// errorCategory maps typed application errors into safe diagnostic categories.
func errorCategory(err error) string {
	var typed *xerror.Error
	if xerror.As(err, &typed) {
		return typed.Code()
	}
	return "EMAIL_DELIVERY_FAILED"
}

func (w *emailSendWorker) tokenizedLink(
	args jobs.EmailSendArgs,
	missingTokenDetail string,
	decryptContext string,
) (string, error) {
	token, err := w.decryptedToken(args, missingTokenDetail, decryptContext)
	if err != nil {
		return "", err
	}
	linkURL, err := url.Parse(args.Link)
	if err != nil {
		return "", xerror.ValidationFailed().With(err)
	}
	values := linkURL.Query()
	values.Set("token", token)
	linkURL.RawQuery = values.Encode()
	return linkURL.String(), nil
}

func (w *emailSendWorker) decryptedToken(args jobs.EmailSendArgs, missingTokenDetail, decryptContext string) (string, error) {
	if len(args.EncryptedToken) == 0 {
		return "", xerror.ValidationFailed().Detail(missingTokenDetail)
	}

	token, err := w.tokenCipher.Decrypt(args.EncryptedToken)
	if err != nil {
		return "", xerror.Wrapf("%s: %w", decryptContext, err)
	}

	return string(token), nil
}

func (w *emailSendWorker) decryptedCode(args jobs.EmailSendArgs) (string, error) {
	if len(args.EncryptedCode) == 0 {
		return "", xerror.ValidationFailed().Detail("encrypted mfa code is required")
	}

	code, err := w.tokenCipher.Decrypt(args.EncryptedCode)
	if err != nil {
		return "", xerror.Wrapf("decrypt mfa code: %w", err)
	}
	return string(code), nil
}
