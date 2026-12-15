package http

import (
	"context"
	"net/http"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

type reviewCredentials struct {
	*fakeCredentialsService
	review func(credentialssvc.WorkspaceReviewParams) credentialssvc.WorkspaceReview
}

func (f reviewCredentials) ReviewWorkspace(_ context.Context, p credentialssvc.WorkspaceReviewParams) (credentialssvc.WorkspaceReview, error) {
	return f.review(p), nil
}

func TestWorkspaceReviewHTTP(t *testing.T) {
	for _, purpose := range []string{"create", "reconnect", "picker"} {
		t.Run(purpose, func(t *testing.T) {
			action := model.Update
			if purpose == "create" {
				action = model.Create
			}
			app, store := newTestApp(t, testServerConfig{
				authService: fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
					require.Equal(t, action, input.Action)
					require.Equal(t, slug.Slug("sheet"), input.Target.Slug)
					return true, nil
				}},
				datasourcesService: &fakeDataSourcesService{FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
					return &datasourcessvc.DataSource{Type: model.DataSourceTypeGoogleWorkspace, ConnectionRevision: 7, ReadOnly: true}, nil
				}},
				credentialsService: reviewCredentials{&fakeCredentialsService{}, func(p credentialssvc.WorkspaceReviewParams) credentialssvc.WorkspaceReview {
					require.Equal(t, dataSourceCredentialOwner("acme", "sheet"), p.Owner)
					require.Equal(t, slug.Slug("alice"), p.Actor.UserSlugValue())
					require.EqualValues(t, 7, p.Revision)
					require.True(t, p.ReadOnly)
					result := credentialssvc.WorkspaceReview{Purpose: purpose, NoticeVersion: "v2"}
					if p.Decision == "accept" && purpose != "picker" {
						result.Install.AuthorizationURL = "https://google.test/authorize"
					}
					return result
				}},
			})
			for _, decision := range []string{"preview", "decline", "accept"} {
				response := authenticatedRequest(t, app, store, "alice", jsonRequest(t, http.MethodPost, "/organizations/acme/data-sources/sheet/google-workspace/review", map[string]string{"ticket": purpose + ".fixture", "decision": decision}))
				require.Equal(t, 200, response.StatusCode)
				body := parseResponse[api.WorkspaceAccessReview](t, response)
				require.NoError(t, response.Body.Close())
				require.Equal(t, "v2", body.NoticeVersion)
				require.Equal(t, decision == "accept" && purpose == "picker", body.Picker != nil)
				require.Equal(t, decision == "accept" && purpose != "picker", body.AuthorizationUrl != nil)
			}
		})
	}
}
