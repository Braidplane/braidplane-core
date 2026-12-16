package connector

import (
	"encoding/json"
	"strings"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// SelectedRepository returns the configured remote and the provider ID, if any.
func SelectedRepository(provider model.DataSourceType, raw []byte) (remote, id string, err error) {
	remote, err = GitExecutionRemote(raw)
	if err != nil {
		return "", "", xerror.Wrapf("decode project pipeline backend config: %w", err)
	}
	if provider == model.DataSourceTypeGit {
		return remote, "", nil
	}
	var saved gitconnector.ProviderConfig
	if err := json.Unmarshal(raw, &saved); err != nil {
		return "", "", xerror.Wrapf("decode managed pipeline backend config: %w", err)
	}
	return saved.Repository.WebURL, saved.Repository.ID, nil
}

// GitExecutionRemote reads the clone URL from a resolved Git connection.
func GitExecutionRemote(raw []byte) (string, error) {
	var cfg gitconnector.Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return "", err
	}
	return cfg.RepoURL, nil
}

// MatchesRepository compares a remote with the saved, normalized repository.
// Self-hosted GitLab stores the web URL and adds .git to the clone URL.
func MatchesRepository(provider model.DataSourceType, expected, remote string) bool {
	actual := repostore.NormalizeRemoteURL(remote)
	if provider == model.DataSourceTypeGitlab && strings.Contains(expected, "://") && strings.HasSuffix(actual, ".git") {
		return strings.TrimSuffix(actual, ".git") == expected
	}
	return actual == expected
}

// MatchesSnapshotRepository accepts an exact clone identity for delegated reads.
func MatchesSnapshotRepository(cloneURL, expectedRepository string, managedGitLab bool) bool {
	if repostore.NormalizeRemoteURL(cloneURL) == expectedRepository {
		return true
	}
	// Managed GitLab's verified clone URL appends .git to the saved web URL.
	return managedGitLab && repostore.NormalizeRemoteURL(strings.TrimSuffix(cloneURL, ".git")) == expectedRepository
}

// GitExecutionConfigForRepository targets a new repository without changing connection policy.
func GitExecutionConfigForRepository(configJSON []byte, repo string) ([]byte, error) {
	var config map[string]any
	if err := json.Unmarshal(configJSON, &config); err != nil || config == nil {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("GitHub connection config is invalid")
	}
	config["repo_url"] = repo
	encoded, err := json.Marshal(config)
	if err != nil {
		return nil, xerror.Wrapf("encode GitHub repository execution config: %w", err)
	}
	return encoded, nil
}
