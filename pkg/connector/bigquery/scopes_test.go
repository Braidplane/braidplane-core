package bigquery

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGrantModes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		scopes        []string
		reads, writes bool
	}{
		{"read", []string{"openid", "email", ReadOnlyScope}, true, false},
		{"read email alias", []string{ReadOnlyScope, "https://www.googleapis.com/auth/userinfo.email", "openid"}, true, false},
		{"full and legacy read", []string{FullScope, "email", "openid"}, true, true},
		{"missing identity", []string{ReadOnlyScope}, false, false},
		{"missing email", []string{"openid", FullScope}, false, false},
		{"missing openid", []string{"email", ReadOnlyScope}, false, false},
		{"identity only", []string{"openid", "email"}, false, false},
		{"mixed", []string{"openid", "email", ReadOnlyScope, FullScope}, false, false},
		{"unrelated", []string{"openid", "email", FullScope, "https://www.googleapis.com/auth/cloud-platform"}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.reads, AllowsMode(tc.scopes, true))
			require.Equal(t, tc.writes, AllowsMode(tc.scopes, false))
		})
	}
}
