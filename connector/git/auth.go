package git

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// AuthEnv returns the git environment variables and a URL modifier needed to
// perform raw git operations (ls-remote, clone, push) with the given credentials.
// For HTTPS: Git's credential helper reads credentials from the child environment.
// For SSH: a temp key file is written and GIT_SSH_COMMAND is set.
// The returned cleanup func must be called (via defer) to remove temp files.
func AuthEnv(
	creds Credentials,
) (env []string, modifyURL func(string) (string, error), cleanup func(), err error) {
	return authEnv(creds)
}

// authEnv returns the git environment variables needed for the given credentials.
// For HTTPS: Git's credential helper and a URL stripped of userinfo.
// For SSH: a temp key file is written and GIT_SSH_COMMAND is set.
// The cleanup func must be called (via defer) to remove temp files.
func authEnv(
	creds Credentials,
) (env []string, repoURLWithCreds repoURLModifier, cleanup func(), err error) {
	cleanup = func() {}

	switch creds.AuthType {
	case AuthTypeHTTPS:
		username := strings.TrimSpace(creds.Username)
		if username == "" && strings.TrimSpace(creds.Token) != "" {
			return nil, nil, cleanup, xerror.InvalidCredentials().Detail("HTTPS auth requires username")
		}
		env = repostore.HTTPSAuthEnv(env, username, creds.Token)
		repoURLWithCreds = httpsURLModifier(username, creds.Token)
		return env, repoURLWithCreds, cleanup, nil

	case AuthTypeSSH:
		if creds.SSHPrivateKey == "" {
			return nil, nil, cleanup, xerror.Unexpected().Detail(
				"SSH auth requires ssh_private_key",
			)
		}
		if strings.TrimSpace(creds.SSHKnownHosts) == "" {
			return nil, nil, cleanup, xerror.Unexpected().Detail(
				"SSH auth requires ssh_known_hosts",
			)
		}

		tmpFile, writeErr := os.CreateTemp("", "braidplane-git-ssh-key-*")
		if writeErr != nil {
			return nil, nil, cleanup, xerror.Unexpected().With(writeErr)
		}

		cleanup = func() {
			_ = os.Remove(tmpFile.Name())
		}

		if _, writeErr := tmpFile.WriteString(creds.SSHPrivateKey); writeErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(writeErr)
		}
		if closeErr := tmpFile.Close(); closeErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(closeErr)
		}
		if chmodErr := os.Chmod(tmpFile.Name(), 0o600); chmodErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(chmodErr)
		}

		knownHostsFile, writeErr := os.CreateTemp("", "braidplane-git-known-hosts-*")
		if writeErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(writeErr)
		}
		prevCleanup := cleanup
		cleanup = func() {
			_ = os.Remove(knownHostsFile.Name())
			prevCleanup()
		}
		if _, writeErr := knownHostsFile.WriteString(creds.SSHKnownHosts); writeErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(writeErr)
		}
		if closeErr := knownHostsFile.Close(); closeErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(closeErr)
		}
		if chmodErr := os.Chmod(knownHostsFile.Name(), 0o600); chmodErr != nil {
			cleanup()
			return nil, nil, func() {}, xerror.Unexpected().With(chmodErr)
		}

		keyPath := filepath.ToSlash(tmpFile.Name())
		knownHostsPath := filepath.ToSlash(knownHostsFile.Name())
		if creds.SSHPassphrase != "" {
			askpassEnv, cleanupPassphrase, passErr := sshAskpassEnv(creds.SSHPassphrase)
			if passErr != nil {
				cleanup()
				return nil, nil, func() {}, passErr
			}
			previousCleanup := cleanup
			cleanup = func() {
				cleanupPassphrase()
				previousCleanup()
			}
			env = append(env, askpassEnv...)
		}

		env = repostore.SSHAuthEnv(env, keyPath, knownHostsPath)
		repoURLWithCreds = identityURLModifier()
		return env, repoURLWithCreds, cleanup, nil

	default:
		return nil, nil, cleanup, xerror.Unexpected().Detailf(
			"unsupported auth type %q: must be %q or %q",
			creds.AuthType,
			AuthTypeHTTPS,
			AuthTypeSSH,
		)
	}
}

// The installed helper can run even when the credential directory is on a noexec mount.
const packagedSSHHelper = "/usr/local/libexec/braidplane/git-ssh-askpass"

func sshAskpassEnv(passphrase string) ([]string, func(), error) {
	helper, err := os.Stat(packagedSSHHelper)
	if err != nil && !os.IsNotExist(err) {
		return nil, nil, xerror.Unexpected().With(err)
	}
	if helper != nil && (!helper.Mode().IsRegular() || helper.Mode().Perm()&0o111 == 0) {
		return nil, nil, xerror.Unexpected().With(os.ErrPermission)
	}

	file, err := os.CreateTemp("", "braidplane-git-ssh-pass-*")
	if err != nil {
		return nil, nil, xerror.Unexpected().With(err)
	}
	cleanup := func() { _ = os.Remove(file.Name()) }
	askpass := packagedSSHHelper
	content := passphrase + "\n"
	var env []string
	if helper == nil {
		askpass = file.Name()
		content = "#!/bin/sh\nprintf '%s\\n' '" + escapeShellSingleQuote(passphrase) + "'\n"
	} else {
		env = append(env, repostore.SSHPassphraseFileEnv+"="+file.Name())
	}
	_, writeErr := file.WriteString(content)
	closeErr := file.Close()
	if err := xerror.Join(writeErr, closeErr); err != nil {
		cleanup()
		return nil, nil, xerror.Unexpected().With(err)
	}
	if helper == nil {
		if err := os.Chmod(file.Name(), 0o700); err != nil { // #nosec G302 -- Only the owner can execute the native helper.
			cleanup()
			return nil, nil, xerror.Unexpected().With(err)
		}
	}
	return append(env, "SSH_ASKPASS="+askpass, "SSH_ASKPASS_REQUIRE=force", "DISPLAY=:0"), cleanup, nil
}

// repoURLModifier normalizes the repository URL before it reaches a git subprocess.
type repoURLModifier func(repoURL string) (string, error)

// httpsURLModifier parses an HTTPS repository URL structurally and removes userinfo so
// credentials remain confined to the askpass helper instead of native git arguments.
func httpsURLModifier(username, token string) repoURLModifier {
	return func(repoURL string) (string, error) {
		_ = username
		_ = token

		if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(repoURL)), "https://") {
			return repoURL, nil
		}
		parsed, err := url.Parse(strings.TrimSpace(repoURL))
		if err != nil {
			return "", xerror.ValidationFailed().With(err)
		}
		if parsed.Hostname() == "" {
			return repoURL, nil
		}
		parsed.User = nil
		return parsed.String(), nil
	}
}

// identityURLModifier returns the URL unchanged (for SSH which does not embed creds in URL).
func identityURLModifier() repoURLModifier {
	return func(repoURL string) (string, error) { return repoURL, nil }
}

// escapeShellSingleQuote escapes single quotes for embedding in a single-quoted shell string.
func escapeShellSingleQuote(s string) string {
	result := ""
	for _, c := range s {
		if c == '\'' {
			result += `'\''`
		} else {
			result += string(c)
		}
	}
	return result
}
