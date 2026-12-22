package pipelinegit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type setupGrantFailure struct {
	*repositoryGrantFake
	reads       int
	failRead    int
	failResolve bool
}

func (f *setupGrantFailure) GetOrganizationGitLabConnection(ctx context.Context, org slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
	f.reads++
	if f.reads == f.failRead {
		return credentialssvc.OrganizationGitLabConnection{}, context.Canceled
	}
	return f.repositoryGrantFake.GetOrganizationGitLabConnection(ctx, org)
}

func (f *setupGrantFailure) ResolveRuntimeCredential(ctx context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	if f.failResolve {
		return credentialssvc.RuntimeCredential{}, context.Canceled
	}
	return f.repositoryGrantFake.ResolveRuntimeCredential(ctx, p)
}

func TestManagedSetupRejectsUnverifiedWriterBeforeCreation(t *testing.T) {
	_, err := NewManagedRepositoryBootstrapper(nil, gitprovider.Config{})
	require.ErrorContains(t, err, "credentials")
	for _, tc := range []struct {
		stage    string
		reads    int
		resolved bool
		want     error
		detail   string
	}{
		{"initial check", 0, false, context.Canceled, ""},
		{"connection", 1, false, context.Canceled, ""},
		{"missing expiry", 1, false, credentialssvc.ErrGitLabRepositoryGrantUnverified, ""},
		{"invalid instance", 1, false, credentialssvc.ErrGitLabRepositoryGrantUnverified, ""},
		{"resolution", 1, false, context.Canceled, ""},
		{"blank token", 1, true, nil, "grant is unavailable"},
		{"second check", 1, true, context.Canceled, ""},
		{"connection recheck", 2, true, context.Canceled, ""},
		{"expired", 2, true, credentialssvc.ErrGitLabRepositoryGrantExpired, ""},
		{"invalid scheme", 2, true, nil, "must use http or https"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			f := &setupGrantFailure{repositoryGrantFake: newRepositoryWriterFixture()}
			config := gitprovider.Config{}

			switch tc.stage {
			case "invalid scheme":
				config.BaseURL = "ftp://git.example.test"
			case "connection":
				f.failRead = 1
			case "missing expiry":
				f.connection.Credential.OAuth.AccessTokenExpiresAt = time.Time{}
			case "invalid instance":
				config.BaseURL = "https://git.example.test?query"
			case "resolution":
				f.failResolve = true
			case "blank token":
				f.runtime.PlaintextJSON = []byte(`{"access_token":" "}`)
			case "connection recheck":
				f.failRead = 2
			case "expired":
				f.connection.Credential.OAuth.AccessTokenExpiresAt = time.Unix(1, 0)
			}
			checks := 0
			ctx := providercall.WithCheck(delegatedRepositoryBootstrapContext(t), func(context.Context) error {
				checks++
				if tc.stage == "initial check" || tc.stage == "second check" && checks == 2 {
					return context.Canceled
				}
				return nil
			})
			b, err := NewManagedRepositoryBootstrapper(f, config)
			require.NoError(t, err)
			result, err := b.BootstrapGitLabRepository(ctx, "acme", gitprovider.RepositoryBootstrapRequest{Owner: "team", Name: "repo", Marker: "saved"})
			require.Nil(t, result)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.ErrorContains(t, err, tc.detail)
			}
			require.Equal(t, tc.reads, f.reads)
			require.Equal(t, tc.resolved, f.resolved)
			if tc.resolved {
				require.True(t, f.params.RequireUnexpired)
				if tc.stage != "invalid scheme" {
					require.Equal(t, "https://gitlab.com", f.params.ExpectedGitLabInstance)
				}
				require.Equal(t, f.runtime.Version, f.params.ExpectedVersion)
				require.Equal(t, make([]byte, len(f.runtime.PlaintextJSON)), f.runtime.PlaintextJSON)
			}
		})
	}
}
