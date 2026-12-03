package client

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ValidDelegatedReadConfig binds delegated reads to a saved project at the official endpoints.
func ValidDelegatedReadConfig(raw []byte) bool {
	var config Config
	return json.Unmarshal(raw, &config) == nil && config.ProjectID != "" && strings.TrimSpace(config.ProjectID) == config.ProjectID &&
		!config.AllowPrivateHosts && (config.BaseURL == "" || config.BaseURL == defaultBaseURL) &&
		(config.TokenURL == "" || config.TokenURL == defaultTokenURL)
}

// ValidDelegatedOAuthScopes checks the scopes needed to read BigQuery and verify the Google subject.
func ValidDelegatedOAuthScopes(scopes []string) bool {
	return slices.Contains(scopes, bigQueryScope) && slices.Contains(scopes, "openid") &&
		(slices.Contains(scopes, "email") || slices.Contains(scopes, "https://www.googleapis.com/auth/userinfo.email"))
}

// ValidateDelegatedReadCredential requires the admitted credential kind and official token endpoint.
func ValidateDelegatedReadCredential(raw []byte, oauth bool) error {
	var credential Credentials
	if json.Unmarshal(raw, &credential) != nil {
		return xerror.InvalidCredentials().Detail("Invalid BigQuery runtime credential")
	}
	if oauth != (credential.AccessToken != "") {
		return xerror.InvalidCredentials().Detail("BigQuery credential does not match the admitted authentication method")
	}
	account, err := parseCredentials(credential)
	if err != nil {
		return err
	}
	if tokenURL := strings.TrimSpace(account.TokenURI); tokenURL != "" && tokenURL != defaultTokenURL {
		return xerror.Forbidden(xerror.DataSource).Detail("Delegated BigQuery reads require the official token endpoint")
	}
	return nil
}
