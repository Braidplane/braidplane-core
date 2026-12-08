package credentialssvc

import (
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
)

var (
	ErrCredentialAuditUnavailable      = xerror.New(xerror.KindUnavailable, "CREDENTIAL_AUDIT_UNAVAILABLE", "credential access audit is unavailable")
	ErrInvalidInput                    = xerror.ValidationFailed()
	ErrCredentialNotFound              = repocredentials.ErrCredentialNotFound
	ErrGitLabRepositoryGrantUnverified = xerror.New(xerror.KindInvalidInput, "GITLAB_REPOSITORY_GRANT_UNVERIFIED", "Reconnect the GitLab connection in Core to confirm its instance, account and repository read access.")
	ErrGitLabGrantReconnectRequired    = xerror.New(xerror.KindUnavailable, "GITLAB_GRANT_RECONNECT_REQUIRED", "Reconnect the GitLab data source in Core to restore provider authorization.")
	ErrGoogleGrantReconnectRequired    = xerror.New(xerror.KindUnavailable, "GOOGLE_GRANT_RECONNECT_REQUIRED", "Reconnect the Google data source in Core to confirm the account and scopes.")
	ErrHTTPGrantReconnectRequired      = xerror.New(xerror.KindUnavailable, "HTTP_GRANT_RECONNECT_REQUIRED", "Reconnect the HTTP data source in Core to confirm the app, destination and scopes.")
	ErrStripeGrantReconnectRequired    = xerror.New(xerror.KindUnavailable, "STRIPE_GRANT_RECONNECT_REQUIRED", "Reconnect the Stripe data source in Core to confirm the account, mode and scope.")
	ErrHubSpotGrantReconnectRequired   = xerror.New(xerror.KindUnavailable, "HUBSPOT_GRANT_RECONNECT_REQUIRED", "Reconnect the HubSpot data source in Core to restore provider authorization.")
	ErrGitLabRepositoryGrantExpired    = xerror.New(xerror.KindInvalidInput, "GITLAB_REPOSITORY_GRANT_EXPIRED", "Renew the GitLab connection in Core, then retry repository discovery.")
	ErrRuntimeCredentialChanged        = xerror.New(xerror.KindForbidden, "RUNTIME_CREDENTIAL_CHANGED", "The saved credential changed")
	ErrOAuthStateInvalid               = repocredentials.ErrOAuthStateInvalid
	ErrOAuthStateConsumed              = repocredentials.ErrOAuthStateConsumed
	ErrOAuthStateExpired               = repocredentials.ErrOAuthStateExpired
	ErrOAuthIntentConflict             = repocredentials.ErrOAuthIntentConflict
	ErrOAuthGrantConflict              = repocredentials.ErrOAuthGrantConflict
	ErrProviderNotConfigured           = xerror.New(xerror.KindInvalidInput, "PROVIDER_NOT_CONFIGURED", "provider not configured")
	ErrProviderInvalidGrant            = xerror.New(xerror.KindInvalidInput, "PROVIDER_INVALID_GRANT", "provider invalid grant")
	ErrProviderGrantRevoked            = xerror.New(xerror.KindInvalidInput, "PROVIDER_GRANT_REVOKED", "Provider grant revoked. Reconnect the provider.")
	ErrProviderRefreshUnavailable      = xerror.New(xerror.KindUnavailable, "PROVIDER_REFRESH_UNAVAILABLE", "Could not refresh provider authorization. Try again later.")
	ErrProviderRevokeUnconfirmed       = xerror.New(xerror.KindUnavailable, "PROVIDER_REVOKE_UNCONFIRMED", "Braidplane access is blocked. HubSpot revocation could not be confirmed. Remove the app in HubSpot to revoke provider access.")
	ErrProviderUnavailable             = xerror.Unavailable(xerror.DataSource)
)
