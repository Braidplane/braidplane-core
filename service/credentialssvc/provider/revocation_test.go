package provider

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRevocationMetadataWithoutConfiguredClient(t *testing.T) {
	for _, key := range []string{"google_workspace", "bigquery"} {
		policy := Revocation(key)
		require.NotNil(t, policy.ReviewRequired)
		require.NotNil(t, policy.Unconfirmed)
		for marker, want := range map[string]string{
			"google_revoke_confirmed":  "confirmed",
			"invalid_grant":            "already_invalid",
			"OAUTH_RECONNECT_REQUIRED": "local_only",
			"":                         "unconfirmed",
			"hubspot_revoke_confirmed": "unconfirmed",
		} {
			code, outcome := policy.PublicResult(marker)
			require.Equal(t, want, outcome)
			if want == "confirmed" {
				require.Empty(t, code)
			}
		}
	}
	policy := Revocation("hubspot")
	require.Nil(t, policy.ReviewRequired)
	code, outcome := policy.PublicResult("hubspot_revoke_confirmed")
	require.Empty(t, code)
	require.Empty(t, outcome)
	require.True(t, Revocation("slack").LocalOnly)
	require.Equal(t, RevocationPolicy{}, Revocation("unknown"))
}
