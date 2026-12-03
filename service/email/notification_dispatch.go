package email

import (
	"context"
	"time"

	"github.com/wneessen/go-mail"
	"github.com/wneessen/go-mail/smtp"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (s service) sendNotification(ctx context.Context, message *mail.Msg) error {
	if !providercall.HasCheck(ctx) {
		return s.client.DialAndSendWithContext(ctx, message)
	}
	dialer, ok := s.client.(interface {
		DialToSMTPClientWithContext(context.Context) (*smtp.Client, error)
	})
	if !ok {
		return executiondelivery.MarkNotExecuted(xerror.ExecutionUnavailable().Detail("delegated SMTP dispatch is unavailable"))
	}
	sender, err := message.GetSender(false)
	if err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	recipients, err := message.GetRecipients()
	if err != nil || len(recipients) != 1 {
		return executiondelivery.MarkNotExecuted(xerror.InvalidInput(xerror.Notification).Detail("delegated SMTP dispatch requires one recipient"))
	}
	ctx, cancel := context.WithTimeout(ctx, mail.DefaultTimeout)
	defer cancel()
	check := func() error { return executiondelivery.MarkNotExecuted(providercall.Check(ctx)) }
	if err := check(); err != nil {
		return err
	}
	client, err := dialer.DialToSMTPClientWithContext(ctx)
	if err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	defer func() { _ = client.Close() }()

	deadline, _ := ctx.Deadline()
	if err := client.UpdateDeadline(time.Until(deadline)); err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	if err := check(); err != nil {
		return err
	}
	if err := client.Mail(sender); err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	if err := check(); err != nil {
		return err
	}
	if err := client.Rcpt(recipients[0]); err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	if err := check(); err != nil {
		return err
	}
	writer, err := client.Data()
	if err != nil {
		return executiondelivery.MarkNotExecuted(err)
	}
	if err := check(); err != nil {
		return err
	}
	if _, err := message.WriteTo(writer); err != nil {
		return xerror.Wrapf("write SMTP notification: %w", err)
	}
	if err := check(); err != nil {
		return err
	}
	// Closing the writer submits the message and waits for the server response.
	return writer.Close()
}
