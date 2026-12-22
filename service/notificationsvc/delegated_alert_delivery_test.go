package notificationsvc

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type pinnedAlertSender struct {
	connectionProviderFunc
	send func(slug.Slug, slug.Slug, string, string, model.EventActor) error
}

func (p pinnedAlertSender) SendPinned(_ context.Context, org, connection slug.Slug, text, version string, actor model.EventActor) error {
	return p.send(org, connection, text, version, actor)
}

func TestDelegatedSlackTestProviderOutcomes(t *testing.T) {
	raw := fmt.Errorf("private provider reply")
	unavailable := executiondelivery.MarkNotExecuted(raw)
	refused := &DeliveryError{Category: "rate_limited", Message: "Rate limited", Retryable: true}
	for _, tc := range []struct {
		name        string
		reply, want error
	}{
		{"accepted", nil, nil},
		{"rotated", credentialssvc.ErrRuntimeCredentialChanged, authorization.ErrQueuedAuthorityLost},
		{"revoked", credentialssvc.ErrProviderGrantRevoked, authorization.ErrQueuedAuthorityLost},
		{"missing", credentialssvc.ErrCredentialNotFound, authorization.ErrQueuedAuthorityLost},
		{"before dispatch", unavailable, unavailable},
		{"denied", authorization.ErrQueuedDelegationDenied, authorization.ErrQueuedDelegationDenied},
		{"explicit refusal", refused, refused},
		{"ambiguous failure", &DeliveryError{Category: "provider_unavailable", Message: raw.Error()}, ErrAlertTestResultUnverified},
		{"unknown failure", raw, ErrAlertTestResultUnverified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := &repo.AlertDestination{OrgSlug: "org", Name: "Operations", Type: model.AlertDestinationTypeSlack, NonSecretConfig: []byte(`{"connection_slug":"ops"}`)}
			args := jobs.AlertTestArgs{Actor: model.UserEventActor("operator")}
			calls := 0
			sender := pinnedAlertSender{send: func(org, connection slug.Slug, text, version string, actor model.EventActor) error {
				calls++
				require.Equal(t, slug.Slug("org"), org)
				require.Equal(t, slug.Slug("ops"), connection)
				require.Equal(t, "Braidplane alert destination test: Operations", text)
				require.Equal(t, "pinned-version", version)
				require.Equal(t, args.Actor, actor)
				return tc.reply
			}}
			svc := &service{connectionProviders: ConnectionProviders{dest.Type: sender}}
			err := svc.sendDelegatedAlertTest(t.Context(), dest, args, "pinned-version", nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, calls)
			if xerror.Is(err, ErrAlertTestResultUnverified) {
				require.NotContains(t, err.Error(), raw.Error())
				require.NotErrorIs(t, err, raw)
			}
		})
	}
}

const alertTestRecipients = `{"recipients":["first@example.com","second@example.com"]}`

func TestDelegatedEmailTestChecksRecipientBeforeSend(t *testing.T) {
	raw := fmt.Errorf("private smtp response")
	offline := executiondelivery.MarkNotExecuted(raw)
	for _, tc := range []struct {
		name               string
		index              int
		check, reply, want error
		calls              int
	}{
		{"negative", -1, nil, nil, authorization.ErrQueuedDelegationDenied, 0},
		{"past end", 2, nil, nil, authorization.ErrQueuedDelegationDenied, 0},
		{"authority lost", 1, authorization.ErrQueuedAuthorityLost, nil, authorization.ErrQueuedAuthorityLost, 0},
		{"accepted", 1, nil, nil, nil, 1},
		{"not sent", 1, nil, offline, offline, 1},
		{"unknown outcome", 1, nil, raw, ErrAlertTestResultUnverified, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := &repo.AlertDestination{OrgSlug: "org", Slug: "alerts", Type: model.AlertDestinationTypeEmail, NonSecretConfig: []byte(alertTestRecipients)}
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return tc.check })
			calls := 0
			err := (&service{}).sendDelegatedAlertTest(ctx, dest, jobs.AlertTestArgs{RecipientIndex: tc.index}, "", func(_ context.Context, r model.NotificationEmailRecipient, m model.NotificationEmail) error {
				calls++
				require.Equal(t, "second@example.com", r.Email)
				require.Equal(t, "org", m.OrganizationName)
				require.Equal(t, "Test notification for alert destination alerts.", m.Summary)
				return tc.reply
			})
			require.Equal(t, tc.calls, calls)
			require.ErrorIs(t, err, tc.want)
			if xerror.Is(err, ErrAlertTestResultUnverified) {
				require.NotContains(t, err.Error(), raw.Error())
			}
		})
	}
}

type alertAdmissionFunc func(queue.EnqueueRequest) (queue.QueuedJob, error)

func (f alertAdmissionFunc) EnqueueTx(_ context.Context, _ postgres.DBTX, r queue.EnqueueRequest) (queue.QueuedJob, error) {
	return f(r)
}

type alertBatchAdmission struct {
	alertAdmissionFunc
	err error
}

func (b alertBatchAdmission) EnqueueBatchTx(_ context.Context, _ postgres.DBTX, _ slug.Slug, _ []queue.EnqueueRequest) ([]queue.QueuedJob, error) {
	return nil, b.err
}

func TestDelegatedAlertAdmissionStopsOnQueueOrBindingFailure(t *testing.T) {
	dest := &repo.AlertDestination{OrgSlug: "org", Slug: "alerts", Type: model.AlertDestinationTypeEmail, NonSecretConfig: []byte(alertTestRecipients)}
	failure := fmt.Errorf("queue unavailable")
	actor := model.UserEventActor("operator")
	for _, tc := range []struct {
		name           string
		batch          bool
		queueErr, want error
	}{
		{"single admission", false, failure, failure},
		{"single binding", false, nil, authorization.ErrQueuedDelegationDenied},
		{"batch admission", true, failure, failure},
		{"empty batch", true, nil, authorization.ErrQueuedDelegationDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			svc := &service{alertTestQueue: alertAdmissionFunc(func(r queue.EnqueueRequest) (queue.QueuedJob, error) {
				calls++
				require.Equal(t, slug.Slug("operator"), r.InitiatingAccount)
				require.Equal(t, jobs.DelegatedAlertTestQueue, r.Queue)
				args := r.Args.(jobs.AlertTestArgs)
				require.True(t, args.Delegated)
				require.Equal(t, dest.Slug, args.DestinationSlug)
				require.Equal(t, 0, args.RecipientIndex)
				return queue.QueuedJob{ID: 1}, tc.queueErr
			})}
			if tc.batch {
				svc.alertTestQueue = alertBatchAdmission{err: tc.queueErr}
			}
			result, err := svc.enqueueDelegatedAlertTest(t.Context(), nil, dest, actor)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, result)
			if !tc.batch {
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestDelegatedAlertRejectsUnavailableRoutes(t *testing.T) {
	ctx := t.Context()
	svc := &service{}
	dest := &repo.AlertDestination{Type: model.AlertDestinationTypeSlack, NonSecretConfig: []byte(`{"connection_slug":"ops"}`)}
	enqueue := func(want error) {
		t.Helper()
		result, err := svc.enqueueDelegatedAlertTest(ctx, nil, dest, model.UserEventActor("operator"))
		require.ErrorIs(t, err, want)
		require.Nil(t, result)
	}
	send := func(want error) {
		t.Helper()
		require.ErrorIs(t, svc.sendDelegatedAlertTest(ctx, dest, jobs.AlertTestArgs{}, "", nil), want)
	}
	enqueue(xerror.ExecutionUnavailable())
	svc.alertTestQueue = alertAdmissionFunc(nil)
	enqueue(xerror.ExecutionUnavailable())
	send(authorization.ErrQueuedAuthorityLost)
	svc.connectionProviders = ConnectionProviders{dest.Type: pinnedAlertSender{}}
	dest.NonSecretConfig = []byte(`{}`)
	enqueue(ErrInvalidInput)
	send(ErrInvalidInput)
	dest.Type = model.AlertDestinationTypeEmail
	enqueue(ErrInvalidInput)
	send(ErrInvalidInput)
	dest.Type = model.AlertDestinationTypeUnknown
	enqueue(ErrDestinationTestUnsupported)
	send(ErrDestinationTestUnsupported)
}
