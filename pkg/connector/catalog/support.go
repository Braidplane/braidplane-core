package catalog

import (
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/model"
)

// #nosec G101 -- The keys and values are public authentication method identifiers and labels.
var authMethodLabels = map[string]string{
	"none":                      "No credentials",
	"password":                  "Username and password",
	"oauth2":                    "OAuth",
	"oauth2_selected_files":     "Selected-file OAuth",
	"oauth2_authorization_code": "OAuth authorization code",
	"oauth2_client_credentials": "OAuth client credentials",
	"service_account":           "Service account",
	"workload_identity":         "Workload identity federation",
	"secret_headers":            "Secret headers",
	"api_key":                   "API key",
	"bearer":                    "Bearer token",
	"basic":                     "Basic authentication",
	"restricted_api_key":        "Restricted API key",
	"private_app_token":         "Private app token",
	"https":                     "HTTPS credentials",
	"ssh":                       "SSH credentials",
	"github_app":                "GitHub App installation",
	"access_key":                "Access key",
	"access_key_session_token":  "Access key with session token",
	"token":                     "Access token",
}

// Maturity describes the advertised scope and the evidence recorded for it.
func (d Descriptor) Maturity() model.ConnectorMaturity {
	result := d.publicMaturity
	result.Limitations = slices.Clone(d.Capabilities.Limitations)
	result.SourcePagination = d.Capabilities.Pagination.Limitation
	for _, payload := range d.Capabilities.SinkPayloads {
		if payload.Representation == model.ContractRepresentationRows {
			result.SinkLimitation = payload.Limitation
			break
		}
	}
	result.ProviderModes = slices.Clone(result.ProviderModes)
	result.SourceWorkflows = slices.Clone(result.SourceWorkflows)
	for _, mode := range d.Capabilities.Authentication.Modes {
		label := authMethodLabels[mode]
		if label == "" {
			label = strings.ReplaceAll(mode, "_", " ")
		}
		result.CredentialModes = append(result.CredentialModes, label)
	}
	if d.Type.IsCustom() {
		result.Qualification = "Workflow qualification depends on the installed adapter and is unverified in Core."
		return result
	}
	if result.Qualification == "" {
		switch result.Level {
		case model.ConnectorMaturityBeta, model.ConnectorMaturityPreview:
			result.Qualification = "Current tagged workflow qualification is unverified for this scope."
		default:
			result.Level = ""
			result.Qualification = "No current workflow qualification is recorded."
		}
	}
	return result
}
