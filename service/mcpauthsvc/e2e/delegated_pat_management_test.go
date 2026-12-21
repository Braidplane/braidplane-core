package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	patrepo "github.com/Braidplane/braidplane-core/postgres/pats"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/patssvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkAccountPersonalAccessTokens(
	t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService,
	pats patssvc.Service, issueBrowserToken func(*testing.T, slug.Slug, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	request func(*testing.T, string, string, string, string, int) string, tenantToken, machineToken string,
) {
	t.Helper()
	const (
		owner      slug.Slug = "pat-fixture-owner"
		other      slug.Slug = "pat-fixture-other"
		path                 = "/users/profile/personal-access-tokens"
		listTool             = "list_personal_access_tokens"
		getTool              = "get_personal_access_token"
		revokeTool           = "revoke_personal_access_token"
	)
	_, err := db.Exec(t.Context(), `
INSERT INTO users (id,slug,email,role,verified_at) VALUES
    (6261,$1,'pat-owner@example.test','user',now()),
    (6262,$2,'pat-other@example.test','user',now())`, owner, other)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM users WHERE id IN (6261,6262)`)
		require.NoError(t, err)
	})
	create := func(user, name slug.Slug, manager bool) *model.PersonalAccessTokenWithToken {
		t.Helper()
		pat, err := pats.CreatePersonalAccessToken(t.Context(), user, model.NewPersonalAccessToken{
			Slug: name, Name: name.String(), CanManagePersonalAccessTokens: manager,
		})
		require.NoError(t, err)
		return pat
	}
	alpha := create(owner, "alpha-fixture", false)
	beta := create(owner, "beta-fixture", false)
	nativeTarget := create(owner, "native-revoke", false)
	manager := create(owner, "zulu-manager", true)
	foreign := create(other, "foreign-only", true)
	writer := issueBrowserToken(t, owner, "", mcpauthsvc.ConsentReadWrite).AccessToken
	reader := issueBrowserToken(t, owner, "", mcpauthsvc.ConsentReadOnly).AccessToken
	previous := issueBrowserToken(t, owner, "", mcpauthsvc.ConsentReadWrite).AccessToken
	var newScopes []string
	for _, operation := range []string{"listPersonalAccessTokens", "getPersonalAccessToken", "deletePersonalAccessToken"} {
		newScopes = append(newScopes, authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, operation))
	}
	_, err = db.Exec(t.Context(), `UPDATE mcp_oauth_grants SET operation_scope_keys = ARRAY(
    SELECT key FROM unnest(operation_scope_keys) AS key WHERE NOT (key=ANY($1)))
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, newScopes, oauthflow.HashState(previous))
	require.NoError(t, err)

	tokenArgs := func(token slug.Slug) string {
		return fmt.Sprintf(`{"path":{"pat_slug":%q}}`, token)
	}
	noTokenMaterial := func(result string) {
		t.Helper()
		require.NotContains(t, result, `"token_hash"`)
		require.NotContains(t, result, `"token":`)
		for _, pat := range []*model.PersonalAccessTokenWithToken{alpha, beta, nativeTarget, manager, foreign} {
			if strings.Contains(result, pat.Token) {
				t.Fatal("metadata unexpectedly contains raw token material")
			}
		}
	}
	request(t, http.MethodGet, path, alpha.Token, "", http.StatusForbidden)
	for _, fixture := range []struct {
		protocol string
		target   *model.PersonalAccessTokenWithToken
	}{{"2026-07-28", alpha}, {"2025-11-25", beta}} {
		t.Run(fixture.protocol, func(t *testing.T) {
			call := newMCPFixtureCallForVersion(t, server, tokens, fixture.protocol)
			args := tokenArgs(fixture.target.Slug)
			for _, denied := range []string{tenantToken, machineToken, previous} {
				requireMCPErrorCode(t, call(denied, listTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
				requireMCPErrorCode(t, call(denied, getTool, args, http.StatusOK), "AUTH_FORBIDDEN")
				requireMCPErrorCode(t, call(denied, revokeTool, args, http.StatusOK), "AUTH_FORBIDDEN")
			}
			requireMCPErrorCode(t, call(reader, revokeTool, args, http.StatusOK), "AUTH_FORBIDDEN")
			for _, tool := range []string{getTool, revokeTool} {
				requireMCPErrorCode(t, call(writer, tool, tokenArgs(foreign.Slug), http.StatusOK), "NOT_FOUND")
			}
			requireMCPErrorCode(t, call(writer, getTool, `{"path":{"pat_slug":"foreign-only","user_slug":"pat-fixture-other"}}`, http.StatusOK), "VALIDATION_FAILED")
			all := mcpStructuredResult(t, call(reader, listTool, "{}", http.StatusOK))
			require.NotContains(t, all, foreign.Slug.String())
			noTokenMaterial(all)

			const first = `{"query":{"limit":1,"sort_by":"personal_access_token_name","order":"asc"}}`
			listed := mcpStructuredResult(t, call(reader, listTool, first, http.StatusOK))
			native := request(t, http.MethodGet, path+"?limit=1&sort_by=personal_access_token_name&order=asc", manager.Token, "", http.StatusOK)
			require.JSONEq(t, native, listed)
			var page api.PersonalAccessTokenListResponse
			require.NoError(t, json.Unmarshal([]byte(listed), &page))
			require.Len(t, page.PersonalAccessTokens, 1)
			require.Equal(t, "alpha-fixture", page.PersonalAccessTokens[0].Slug)
			require.NotNil(t, page.NextCursor)
			next := fmt.Sprintf(`{"query":{"limit":1,"sort_by":"personal_access_token_name","order":"asc","cursor":%q}}`, *page.NextCursor)
			nextNative := path + "?limit=1&sort_by=personal_access_token_name&order=asc&cursor=" + url.QueryEscape(*page.NextCursor)
			require.JSONEq(t, request(t, http.MethodGet, nextNative, manager.Token, "", http.StatusOK), mcpStructuredResult(t, call(reader, listTool, next, http.StatusOK)))

			pathToToken := path + "/" + fixture.target.Slug.String()
			got := mcpStructuredResult(t, call(reader, getTool, args, http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, pathToToken, manager.Token, "", http.StatusOK), got)
			noTokenMaterial(got)
			_, err := pats.Authenticate(t.Context(), fixture.target.Token)
			require.NoError(t, err)
			require.JSONEq(t, "{}", mcpStructuredResult(t, call(writer, revokeTool, args, http.StatusOK)))
			_, err = pats.Authenticate(t.Context(), fixture.target.Token)
			require.ErrorIs(t, err, patssvc.ErrInvalidToken)
			retained := mcpStructuredResult(t, call(reader, getTool, args, http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, pathToToken, manager.Token, "", http.StatusOK), retained)
			require.NotContains(t, retained, `"revoked_at":null`)
			requireMCPErrorCode(t, call(writer, revokeTool, args, http.StatusOK), "NOT_FOUND")
		})
	}
	request(t, http.MethodDelete, path+"/"+nativeTarget.Slug.String(), manager.Token, "", http.StatusNoContent)
	_, err = pats.Authenticate(t.Context(), nativeTarget.Token)
	require.ErrorIs(t, err, patssvc.ErrInvalidToken)
	_, err = pats.Authenticate(t.Context(), foreign.Token)
	require.NoError(t, err)

	require.NoError(t, pats.DeleteRevokedPersonalAccessToken(t.Context(), owner, nativeTarget.Slug))
	_, err = pats.CreatePersonalAccessToken(t.Context(), owner, model.NewPersonalAccessToken{Slug: nativeTarget.Slug, Name: "Replacement"})
	require.ErrorIs(t, err, patrepo.ErrSlugAlreadyExists)
	require.NoError(t, postgres.NewTransactionManager(db).RunInTx(t.Context(), func(ctx context.Context, _ postgres.DBTX) error {
		next, err := pats.CreatePersonalAccessToken(ctx, owner, model.NewPersonalAccessToken{Name: nativeTarget.Slug.String()})
		if err != nil {
			return err
		}
		require.Regexp(t, "^native-revoke-[a-z0-9]{6}$", next.Slug)
		return nil
	}))
	requireMCPErrorCode(t, newMCPFixtureCall(t, server, tokens)(reader, getTool, tokenArgs(nativeTarget.Slug), http.StatusOK), "NOT_FOUND")
	require.Equal(t, nativeTarget.Slug, create(other, nativeTarget.Slug, false).Slug)
}
