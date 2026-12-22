package repostore

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/hostguard"
)

func TestDestinationSelectionRejectsInvalidAuthoritiesBeforeLookup(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"http://git.example.test/org/repo", "https:///repo", "ssh:///repo", "unqualified"} {
		remote, env, err := prepareRemoteForTest(t.Context(), raw, nil, hostguard.NewDestinationPolicy(false), func(context.Context, string) ([]net.IPAddr, error) {
			t.Fatalf("unexpected lookup for %q", raw)
			return nil, nil
		})
		require.ErrorIs(t, err, ErrRepositorySetup, raw)
		require.Empty(t, remote)
		require.Nil(t, env)
	}
}

func TestDestinationSelectionSCPDefaultsAndQuotedIdentity(t *testing.T) {
	t.Parallel()
	const raw = "git@git.example.test:team/repo"
	remote, env, err := prepareRemoteForTest(t.Context(), raw, []string{"GIT_SSH_COMMAND=ssh -F config -J jump -i fixture\\ key -o BatchMode=yes"}, hostguard.NewDestinationPolicy(false), func(_ context.Context, host string) ([]net.IPAddr, error) {
		require.Equal(t, "git.example.test", host)
		return []net.IPAddr{{IP: net.ParseIP("93.184.216.34")}}, nil
	})
	require.NoError(t, err)
	require.Equal(t, raw, remote)
	require.Equal(t, "ssh -i 'fixture key' -o BatchMode=yes -F /dev/null -o ProxyCommand=none -o ProxyJump=none -o HostName='93.184.216.34' -o HostKeyAlias='git.example.test'", envValue(env, "GIT_SSH_COMMAND"))
	for _, command := range []string{"ssh -i $HOME/key", "ssh -i 'unfinished", "ssh -i key\\", "''"} {
		_, err := withPinnedSSHDestination([]string{"GIT_SSH_COMMAND=" + command}, "git.example.test", "22", "93.184.216.34")
		require.ErrorIs(t, err, ErrRepositorySetup)
	}
}

func TestDestinationSelectionGitVersionFloor(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"", "2", "x.37", "2.x", "2.37.x", "1.99.9"} {
		require.ErrorIs(t, validateGitHTTPSCapabilities("build info\ngit version "+version), ErrRepositorySetup, version)
	}
	require.NoError(t, validateGitHTTPSCapabilities("git version 2.37"))
	require.NoError(t, validateGitHTTPSCapabilities("git version 3.0.0"))
	require.ErrorIs(t, verifyGitHTTPSCapabilities(canceledCheckoutContext(t), net.IPv4(127, 0, 0, 1)), ErrRepositorySetup)
}

func TestDestinationSelectionPreservesSeparateSSHOptions(t *testing.T) {
	t.Parallel()
	got, err := withoutSSHDestinationOptions("ssh -o Compression=yes -Fconfig -Jjump -o BatchMode=yes")
	require.NoError(t, err)
	require.Equal(t, "ssh -o Compression=yes -o BatchMode=yes", got)
}
