package connector

import (
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// StaticCredentialKind returns the stored secret type for a connector.
// Git, GitHub and GitLab share one stored credential format.
func StaticCredentialKind(id model.DataSourceType) string {
	if id.IsCustom() {
		return catalog.OperationTypeRegistered
	}
	def, ok := connectorDefinitionFor(id)
	if !ok || id == model.DataSourceTypeGoogleWorkspace {
		return ""
	}
	if def.operationType == catalog.OperationTypeGit {
		return catalog.OperationTypeGit
	}
	return id.String()
}

// WriteModeUsesCredentials reports whether the service needs to resolve
// credentials before deciding if a connection must stay read-only.
func WriteModeUsesCredentials(id model.DataSourceType) bool {
	return IsRepositorySource(id)
}

// IsRepositorySource reports whether the connector uses Git operations.
func IsRepositorySource(id model.DataSourceType) bool {
	def, ok := connectorDefinitionFor(id)
	return ok && def.operationType == catalog.OperationTypeGit
}

// ForceReadOnly checks the connector's access restrictions. A false result
// leaves the configured access mode and grant checks in effect.
func ForceReadOnly(id model.DataSourceType, credentials []byte) (bool, error) {
	if id.IsCustom() {
		return true, nil
	}
	if !WriteModeUsesCredentials(id) {
		descriptor, ok := catalog.DescriptorFor(id)
		return ok && descriptor.ForcedReadOnly, nil
	}
	var creds git.Credentials
	if err := json.Unmarshal(credentials, &creds); err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return creds.AuthType == git.AuthTypeHTTPS && creds.Username == "" && creds.Token == "", nil
}
