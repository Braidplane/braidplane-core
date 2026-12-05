package email

import (
	"fmt"
	"strings"

	"github.com/wneessen/go-mail"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	SMTPMailboxNotFound = "EMAIL_SMTP_MAILBOX_NOT_FOUND"
	SMTPPolicyRejected  = "EMAIL_SMTP_POLICY_REJECTED"
)

// SMTPFailureCategory recognizes definitive SMTP replies for queued mail.
func SMTPFailureCategory(err error) string {
	var failure *mail.SendError
	if !xerror.As(err, &failure) || failure.ErrorCode()/100 != 5 {
		return ""
	}

	// go-mail hides the original reply and its status accessor requires
	// ENHANCEDSTATUSCODES. Read only the leading code of the SMTP reply.
	prefix := fmt.Sprintf("%s: %d ", failure.Reason, failure.ErrorCode())
	reply, ok := strings.CutPrefix(failure.Error(), prefix)
	if !ok {
		return ""
	}
	status := strings.TrimPrefix(reply, `"`)
	if end := strings.IndexAny(status, " \""); end >= 0 {
		status = status[:end]
	}
	switch status {
	case "5.1.1":
		switch failure.Reason {
		case mail.ErrSMTPRcptTo, mail.ErrSMTPData, mail.ErrSMTPDataClose:
			return SMTPMailboxNotFound
		default:
			return ""
		}
	case "5.7.1":
		return SMTPPolicyRejected
	}
	return ""
}
