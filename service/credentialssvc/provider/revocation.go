// Package provider defines connector policies that remain available even when
// the deployment no longer has a configured OAuth client.
package provider

import (
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var (
	ErrRevokeUnconfirmed       = xerror.New(xerror.KindUnavailable, "PROVIDER_REVOKE_UNCONFIRMED", "Braidplane access is blocked. HubSpot revocation could not be confirmed. Remove the app in HubSpot to revoke provider access.")
	ErrGoogleRevokeUnconfirmed = xerror.New(xerror.KindUnavailable, "GOOGLE_REVOKE_UNCONFIRMED", "Disconnected locally. Google revocation is unconfirmed. Review third-party connections in your Google Account at https://myaccount.google.com/connections.")
	ErrReviewRequired          = xerror.New(xerror.KindInvalidInput, "GOOGLE_REVIEW_REQUIRED", "Review the grant first and supply its ETag in If-Match. Revocation may disconnect other connections for the same Google user and OAuth project.")
)

// RevocationPolicy describes the durable markers and operator guidance for a
// provider. The zero value retains best-effort remote revocation.
type RevocationPolicy struct {
	ReviewRequired *xerror.Error
	Unconfirmed    *xerror.Error
	ConfirmedCode  string
	InvalidCode    string
	LocalCode      string
	LocalOnly      bool
	reportOutcome  bool
}

func Revocation(key string) RevocationPolicy {
	switch key {
	case model.DataSourceTypeGoogleWorkspace.String(), model.DataSourceTypeBigQuery.String():
		return RevocationPolicy{
			ReviewRequired: ErrReviewRequired, Unconfirmed: ErrGoogleRevokeUnconfirmed,
			ConfirmedCode: "google_revoke_confirmed", InvalidCode: "invalid_grant",
			LocalCode: "OAUTH_RECONNECT_REQUIRED", reportOutcome: true,
		}
	case model.DataSourceTypeHubSpot.String():
		// Existing HubSpot clients treat an already-invalid grant as confirmed.
		return RevocationPolicy{
			Unconfirmed:   ErrRevokeUnconfirmed,
			ConfirmedCode: "hubspot_revoke_confirmed", InvalidCode: "hubspot_revoke_confirmed",
		}
	case model.AlertDestinationTypeSlack.String():
		return RevocationPolicy{LocalOnly: true}
	default:
		return RevocationPolicy{}
	}
}

// Outcome interprets persisted codes on revoked credentials only. Unknown
// historical markers never establish remote confirmation.
func (p RevocationPolicy) Outcome(code string) string {
	switch {
	case p.Unconfirmed == nil:
		return ""
	case code == p.ConfirmedCode:
		return "confirmed"
	case code == "invalid_grant":
		return "already_invalid"
	case p.LocalCode != "" && code == p.LocalCode:
		return "local_only"
	default:
		return "unconfirmed"
	}
}

// PublicResult hides internal confirmation markers and preserves the existing
// metadata contract for providers that do not report a separate outcome.
func (p RevocationPolicy) PublicResult(code string) (failureCode, outcome string) {
	outcome = p.Outcome(code)
	if outcome == "confirmed" {
		code = ""
	}
	if !p.reportOutcome {
		outcome = ""
	}
	return code, outcome
}
