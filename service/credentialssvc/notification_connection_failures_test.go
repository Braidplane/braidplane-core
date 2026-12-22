package credentialssvc

import (
	"context"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/stretchr/testify/require"
)

type notificationListStore struct {
	*credentialRepo
	err error
}

func (r notificationListStore) ListNotificationConnections(context.Context, postgres.DBTX, slug.Slug) ([]repocredentials.NotificationConnection, error) {
	return []repocredentials.NotificationConnection{
		{Slug: "alerts", Status: "active", Account: []byte(`{"id":"team"}`)},
		{Slug: "broken", Status: "active", Account: []byte("{")},
	}, r.err
}

func TestNotificationListNeverReturnsPartialAccounts(t *testing.T) {
	for _, tc := range []struct {
		name          string
		org           slug.Slug
		failure, want error
	}{
		{"missing organization", "", ErrCredentialNotFound, ErrInvalidInput},
		{"read failure", "acme", ErrCredentialNotFound, ErrCredentialNotFound},
		{"malformed account", "acme", nil, ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(t, notificationListStore{newCredentialRepo(), tc.failure}, nil)
			rows, err := svc.ListNotificationConnections(t.Context(), tc.org)
			require.True(t, xerror.Is(err, tc.want), "got %v", err)
			require.Nil(t, rows)
		})
	}
}

func TestNotificationInstallRequiresExistingNotificationOwner(t *testing.T) {
	repo := newCredentialRepo()
	svc := newTestService(t, repo, ProviderRegistry{"slack": &fakeProviderAdapter{}})
	owner := CredentialOwner{Kind: CredentialOwnerKindNotificationConnection, OrgSlug: "acme"}
	for _, invalid := range []CredentialOwner{testOwner(), owner} {
		got, err := svc.ConnectNotificationConnection(t.Context(), invalid, model.SystemEventActor())
		require.True(t, xerror.Is(err, ErrInvalidInput))
		require.Zero(t, got)
	}
	owner.NotificationConnectionSlug = "missing"
	got, err := svc.ConnectNotificationConnection(t.Context(), owner, model.SystemEventActor())
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.Zero(t, got)
	_, err = svc.CreateNotificationConnection(t.Context(), CreateNotificationConnectionParams{OrgSlug: "acme", Name: "Alerts", Provider: "slack", Slug: "bad slug"})
	require.True(t, xerror.Is(err, ErrInvalidInput))
	require.Empty(t, repo.pendingOAuthCredentials)
}
