package email

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wneessen/go-mail"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/i18n"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestDelegatedNotificationChecksSMTPDispatch(t *testing.T) {
	for _, tt := range []struct {
		name        string
		revokeAfter string
		ackLost     bool
		wantData    bool
		wantSubmit  bool
	}{
		{name: "accepted", wantData: true, wantSubmit: true},
		{name: "revoked after recipient", revokeAfter: "recipient"},
		{name: "revoked before message terminator", revokeAfter: "body", wantData: true},
		{name: "connection lost after message terminator", ackLost: true, wantData: true, wantSubmit: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = listener.Close() }()

			var revoked atomic.Bool
			done := make(chan notificationSMTPObservation, 1)
			go func() {
				conn, err := listener.Accept()
				if err != nil {
					done <- notificationSMTPObservation{err: err}
					return
				}
				defer func() { _ = conn.Close() }()
				done <- observeNotificationSMTP(conn, tt.revokeAfter, tt.ackLost, &revoked)
			}()

			client, err := mail.NewClient("127.0.0.1", mail.WithPort(listener.Addr().(*net.TCPAddr).Port), mail.WithTLSPolicy(mail.NoTLS))
			require.NoError(t, err)
			bundle, err := i18n.NewBundle("en")
			require.NoError(t, err)
			svc := service{client: client, bundle: bundle, noReplyAddr: "from@example.test"}
			denied := xerror.Forbidden(xerror.Notification)
			var checks int
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx = providercall.WithCheck(ctx, func(context.Context) error {
				checks++
				if revoked.Load() || (tt.revokeAfter == "body" && checks == 6) {
					return denied
				}
				return nil
			})
			err = svc.Notification(ctx, model.NotificationEmailRecipient{Email: "allowed@example.test", Locale: "en"},
				model.NotificationEmail{Summary: "synthetic SMTP fixture"})
			switch {
			case tt.revokeAfter != "":
				require.ErrorIs(t, err, denied)
				require.True(t, executiondelivery.IsNotExecuted(err))
			case tt.ackLost:
				require.Error(t, err)
				require.False(t, executiondelivery.IsNotExecuted(err))
			default:
				require.NoError(t, err)
			}
			select {
			case observed := <-done:
				require.NoError(t, observed.err)
				require.Contains(t, observed.recipient, "<allowed@example.test>")
				require.Equal(t, tt.wantData, observed.started)
				require.Equal(t, tt.wantSubmit, observed.submitted)
			case <-ctx.Done():
				t.Fatal("synthetic SMTP server did not observe the result")
			}
		})
	}
}

type notificationSMTPObservation struct {
	err       error
	recipient string
	started   bool
	submitted bool
}

func observeNotificationSMTP(conn net.Conn, revokeAfter string, ackLost bool, revoked *atomic.Bool) notificationSMTPObservation {
	var observed notificationSMTPObservation
	write := func(response string) error {
		_, err := io.WriteString(conn, response+"\r\n")
		return err
	}
	if err := write("220 fixture ESMTP"); err != nil {
		observed.err = err
		return observed
	}
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if xerror.Is(err, io.EOF) {
			return observed
		}
		if err != nil {
			observed.err = err
			return observed
		}
		if observed.started {
			if line != ".\r\n" {
				continue
			}
			observed.submitted = true
			if !ackLost {
				observed.err = write("250 Accepted")
			}
			return observed
		}
		response := "250 OK"
		switch {
		case strings.HasPrefix(line, "EHLO "):
			response = "250 fixture"
		case strings.HasPrefix(line, "MAIL FROM:"):
		case strings.HasPrefix(line, "RCPT TO:"):
			observed.recipient = line
			if revokeAfter == "recipient" {
				revoked.Store(true)
			}
		case line == "DATA\r\n":
			observed.started = true
			response = "354 Start mail input"
		default:
			observed.err = xerror.Unexpected().Detail("unexpected synthetic SMTP command")
			return observed
		}
		if err := write(response); err != nil {
			observed.err = err
			return observed
		}
	}
}
