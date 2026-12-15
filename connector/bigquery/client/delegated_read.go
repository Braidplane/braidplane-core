package client

import (
	"encoding/json"
	"strings"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ValidDelegatedReadConfig binds delegated reads to a saved project at the official endpoints.
func ValidDelegatedReadConfig(raw []byte) bool {
	var config Config
	return json.Unmarshal(raw, &config) == nil && config.ProjectID != "" && strings.TrimSpace(config.ProjectID) == config.ProjectID &&
		!config.AllowPrivateHosts && (config.BaseURL == "" || config.BaseURL == defaultBaseURL) &&
		(config.TokenURL == "" || config.TokenURL == defaultTokenURL)
}

// ValidateDelegatedCredential checks the admitted mode, credential kind and token endpoint.
func ValidateDelegatedCredential(raw []byte, oauth, readOnly bool) error {
	var credential Credentials
	if json.Unmarshal(raw, &credential) != nil {
		return xerror.InvalidCredentials().Detail("Invalid BigQuery runtime credential")
	}
	if oauth != (credential.AccessToken != "") || oauth && !bq.AllowsMode(credential.GrantedScopes, readOnly) {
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
