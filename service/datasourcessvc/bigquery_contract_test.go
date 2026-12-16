package datasourcessvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func TestBigQueryUsesStaticSecretCredentialLifecycle(t *testing.T) {
	t.Parallel()

	credentialType, err := staticCredentialTypeForDataSource(model.DataSourceTypeBigQuery)

	require.NoError(t, err)
	require.Equal(t, credentialssvc.StaticCredentialTypeBigQuery, credentialType)
}

func TestBigQueryGrantRequiredForWriteMode(t *testing.T) {
	stored := &datasources.DataSource{
		Slug: "orders", Type: model.DataSourceTypeBigQuery, ReadOnly: true, IsActive: true,
		Credential: &datasources.CredentialMetadata{Kind: "oauth2_grant", Slug: "grant", Provider: "bigquery", Status: "active", Scopes: []string{"openid", "email", bq.ReadOnlyScope}},
	}
	repo := testutil.NewFakeDataSourceRepo()
	repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*datasources.DataSource, error) {
		return stored, nil
	}
	repo.UpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, *datasources.UpdateParams) (*datasources.DataSource, error) {
		t.Fatal("write mode saved with a read-only grant")
		return stored, nil
	}
	svc := newTestService(repo, testutil.NewFakeSchemaMetadataRepo(), testutil.NewFakeEncryptor(), testutil.NewFakeConnectorFactory().NewConnectorFn)
	ds, err := toDataSourceFromRepo(stored)
	require.NoError(t, err)
	for _, digest := range []string{"", ds.WriteModeReviewDigest("fixture")} {
		_, err := svc.Update(t.Context(), "fixture", stored.Slug, model.UserEventActor("owner"), &UpdateParams{ReadOnlySet: true, ReadOnly: false, WriteModeReviewDigest: digest})
		require.ErrorIs(t, err, ErrDataSourceReadOnly)
	}
	stored.Credential.Scopes = []string{"openid", "email", bq.FullScope}
	ds, err = toDataSourceFromRepo(stored)
	require.NoError(t, err)
	require.ErrorIs(t, checkWriteModeReview("fixture", stored, ds.WriteModeReviewDigest("fixture")), ErrDataSourceReadOnly)
	_, err = svc.Update(t.Context(), "fixture", stored.Slug, model.UserEventActor("owner"), &UpdateParams{ReadOnlySet: true, ReadOnly: false})
	require.ErrorIs(t, err, ErrDataSourceReadOnly)
	ds.Credential.OAuth.Account.ID = "verified-account"
	require.True(t, ds.CanRequestBigQueryWrites())
	ds.ReadOnly = false
	require.False(t, ds.CanRequestBigQueryWrites())
	require.NoError(t, ds.CheckWriteGrant())
}

func TestDelegatedBigQueryRequiresTheSavedModeAndBoundAccount(t *testing.T) {
	config := []byte(`{"project_id":"fixture"}`)
	credential := &credentialssvc.CredentialMetadata{
		Kind: credentialssvc.CredentialKindOAuth2Grant, Status: credentialssvc.CredentialStatusActive,
		OAuth: credentialssvc.CredentialOAuthMetadata{Provider: "bigquery", Account: credentialssvc.ProviderAccount{ID: "owner"}, AccessTokenExpiresAt: time.Now(), Scopes: []string{"openid", "email", bq.ReadOnlyScope}},
	}
	require.True(t, SupportsDelegatedBigQueryProvider(config, credential, true))
	require.False(t, SupportsDelegatedBigQueryProvider(config, credential, false))
	credential.OAuth.Scopes = []string{"openid", "email", bq.FullScope}
	require.True(t, SupportsDelegatedBigQueryProvider(config, credential, false))
	require.True(t, SupportsDelegatedBigQueryProvider(config, credential, true))
	credential.OAuth.Account.ID = ""
	require.False(t, SupportsDelegatedBigQueryProvider(config, credential, true))
}

func TestBigQueryIsNotForcedReadOnly(t *testing.T) {
	t.Parallel()

	svc := &service{}
	forced, err := svc.shouldForceReadOnlyForDataSource(
		t.Context(),
		must.Slug("acme"),
		&datasources.DataSource{
			Slug: must.Slug("warehouse"),
			Type: model.DataSourceTypeBigQuery,
		},
	)

	require.NoError(t, err)
	require.False(t, forced)
}
