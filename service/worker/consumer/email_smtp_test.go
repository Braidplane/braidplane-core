package consumer

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"
	"github.com/wneessen/go-mail"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/email"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestEmailSendWorkerClassifiesSMTPReplies(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, command, reply, category string
	}{
		{"missing mailbox at recipient", "RCPT TO:", "550 5.1.1 Mailbox does not exist", email.SMTPMailboxNotFound},
		{"mailbox code without text", "RCPT TO:", "550 5.1.1", email.SMTPMailboxNotFound},
		{"missing mailbox at submission", ".", "550 5.1.1 Mailbox does not exist", email.SMTPMailboxNotFound},
		{"sender reputation block", "RCPT TO:", "550 5.7.1 Sender reputation too low", email.SMTPPolicyRejected},
		{"policy response quoting another code", ".", "550 5.7.1 Prior 5.1.1 diagnostic", email.SMTPPolicyRejected},
		{"temporary reply with mismatched enhanced code", "RCPT TO:", "450 5.1.1 Retry later", ""},
		{"unconfirmed recipient rejection", "RCPT TO:", "550 Rejected", ""},
		{"sender address rejected", "MAIL FROM:", "550 5.1.1 Sender address rejected", ""},
		{"code appears only in explanatory text", "RCPT TO:", "550 Not a 5.1.1 mailbox error", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sendErr := xerror.Unexpected().With(smtpSendFailure(t, tc.command, tc.reply))
			require.Equal(t, tc.category, email.SMTPFailureCategory(sendErr))
			emailSvc := &recordingEmailService{verificationErr: sendErr}
			worker := NewEmailSendWorker(emailSvc, fakeEmailTokenCipher{}, slog.New(slog.DiscardHandler))
			err := worker.Work(t.Context(), &river.Job[jobs.EmailSendArgs]{
				Args: jobs.EmailSendArgs{Type: jobs.EmailTypeVerification, EncryptedToken: []byte("test-code")},
			})

			var cancelled *river.JobCancelError
			if tc.category == email.SMTPMailboxNotFound {
				require.ErrorAs(t, err, &cancelled)
				require.ErrorContains(t, err, "5.1.1")
				require.NotContains(t, err.Error(), "recipient@example.test")
			} else {
				require.ErrorIs(t, err, sendErr)
				require.NotErrorAs(t, err, &cancelled)
			}
			if tc.category != "" {
				code, _, _ := xerror.Classify(err)
				require.Equal(t, tc.category, code)
			}
			require.Equal(t, 1, emailSvc.verificationCalls)
		})
	}
}

func smtpSendFailure(t *testing.T, command, reply string) error {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()

	serverResult := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverResult <- err
			return
		}
		defer func() { _ = conn.Close() }()
		deadline, _ := ctx.Deadline()
		if err := conn.SetDeadline(deadline); err != nil {
			serverResult <- err
			return
		}
		serverResult <- rejectSMTPCommand(conn, command, reply)
	}()

	client, err := mail.NewClient("127.0.0.1",
		mail.WithPort(listener.Addr().(*net.TCPAddr).Port), mail.WithTLSPolicy(mail.NoTLS))
	require.NoError(t, err)
	message := mail.NewMsg()
	require.NoError(t, message.From("sender@example.test"))
	require.NoError(t, message.To("recipient@example.test"))
	message.SetBodyString(mail.TypeTextPlain, "synthetic message")
	sendErr := client.DialAndSendWithContext(ctx, message)
	require.ErrorContains(t, sendErr, reply[4:])
	require.NoError(t, <-serverResult)
	return sendErr
}

func rejectSMTPCommand(conn net.Conn, command, reply string) error {
	if _, err := io.WriteString(conn, "220 fixture ESMTP\r\n"); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	inData := false
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		line = strings.TrimSpace(line)
		if inData && line != "." {
			continue
		}
		inData = false
		response := "250 OK"
		switch {
		case strings.HasPrefix(line, command):
			response = reply
		case line == "DATA":
			inData = true
			response = "354 Start mail input"
		case line == "QUIT":
			_, err := io.WriteString(conn, "221 Bye\r\n")
			return err
		}
		if _, err := fmt.Fprintf(conn, "%s\r\n", response); err != nil {
			return err
		}
	}
}
