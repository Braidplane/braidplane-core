package connector

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	httpconnector "github.com/Braidplane/braidplane-core/connector/http"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var ErrUnsafeConfigIdentity = xerror.New(xerror.KindInvalidInput, "DATA_SOURCE_CONFIG_IDENTITY_UNAVAILABLE", "data source configuration cannot be pinned safely")

// PublicConfigDigest hashes only the public connector contract. URL credentials
// and late substitutions cannot become provenance, even through a hash.
func PublicConfigDigest(kind model.DataSourceType, raw []byte) (string, error) {
	canonical, supported, err := NormalizeCustomerConfig(kind, raw)
	if kind.IsCustom() {
		var values map[string]json.RawMessage
		if len(raw) > maxRegisteredPayloadBytes || json.Unmarshal(raw, &values) != nil || values == nil || len(values) > 32 {
			return "", ErrUnsafeConfigIdentity
		}
		for key, value := range values {
			if !registeredFieldKey.MatchString(key) || !validRegisteredFieldValue(Field{Type: FieldString}, value) &&
				!validRegisteredFieldValue(Field{Type: FieldInteger}, value) && !validRegisteredFieldValue(Field{Type: FieldBoolean}, value) {
				return "", ErrUnsafeConfigIdentity
			}
		}
		canonical, err = json.Marshal(values)
		supported = true
	}
	if err != nil || !supported {
		return "", ErrUnsafeConfigIdentity
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(canonical, &fields) != nil {
		return "", ErrUnsafeConfigIdentity
	}
	for name, value := range fields {
		if strings.Contains(string(value), "{{") || strings.Contains(string(value), "${") {
			return "", ErrUnsafeConfigIdentity
		}
		if name != "base_url" && name != "repo_url" && name != "endpoint" && name != "openapi_url" {
			continue
		}
		var address string
		if string(value) == "null" {
			continue
		}
		if json.Unmarshal(value, &address) != nil {
			return "", ErrUnsafeConfigIdentity
		}
		if kind == model.DataSourceTypeGit && name == "repo_url" && strings.HasPrefix(address, "git@") {
			host, path, ok := strings.Cut(strings.TrimPrefix(address, "git@"), ":")
			if !ok || host == "" || path == "" {
				return "", ErrUnsafeConfigIdentity
			}
			address = "ssh://git@" + host + "/" + path
		}
		u, err := url.Parse(address)
		if err != nil || u.Opaque != "" || u.RawQuery != "" || u.Fragment != "" {
			return "", ErrUnsafeConfigIdentity
		}
		if u.User != nil {
			// Git's fixed SSH username is public; its key stays in the credential store.
			_, password := u.User.Password()
			if kind != model.DataSourceTypeGit || name != "repo_url" || u.Scheme != "ssh" || u.User.Username() != "git" || password || u.Hostname() == "" || strings.Trim(u.Path, "/") == "" {
				return "", ErrUnsafeConfigIdentity
			}
		}
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(append([]byte(kind.String()+"\n"), canonical...))), nil
}

// RepositoryChanged compares the remote identities of two repository configurations.
func RepositoryChanged(current, updated []byte) (bool, error) {
	var currentConfig gitconnector.Config
	if err := json.Unmarshal(current, &currentConfig); err != nil {
		return false, xerror.Wrapf("decode current git data source config: %w", err)
	}

	var updatedConfig gitconnector.Config
	if err := json.Unmarshal(updated, &updatedConfig); err != nil {
		return false, xerror.Wrapf("decode updated git data source config: %w", err)
	}

	return repostore.NormalizeRemoteURL(currentConfig.RepoURL) != repostore.NormalizeRemoteURL(updatedConfig.RepoURL), nil
}

// SchemaImportConfigChanged checks the settings used to import a cached schema.
func SchemaImportConfigChanged(id model.DataSourceType, current, updated []byte) (bool, error) {
	if id != model.DataSourceTypeHTTP {
		return false, nil
	}
	var currentConfig httpconnector.Config
	if err := json.Unmarshal(current, &currentConfig); err != nil {
		return false, xerror.Wrapf("decode current HTTP data source config: %w", err)
	}

	var updatedConfig httpconnector.Config
	if err := json.Unmarshal(updated, &updatedConfig); err != nil {
		return false, xerror.Wrapf("decode updated HTTP data source config: %w", err)
	}

	return strings.TrimSpace(currentConfig.BaseURL) != strings.TrimSpace(updatedConfig.BaseURL) ||
		strings.TrimSpace(currentConfig.OpenAPIURL) != strings.TrimSpace(updatedConfig.OpenAPIURL) ||
		currentConfig.AllowPrivateHosts != updatedConfig.AllowPrivateHosts ||
		currentConfig.OpenAPIFetchTimeoutSeconds != updatedConfig.OpenAPIFetchTimeoutSeconds, nil
}
