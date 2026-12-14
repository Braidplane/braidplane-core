package mcpauthsvc

import (
	"context"
	"slices"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// AuthenticateDelegatedRequest returns the principal and the context to use for every
// authorization check and database operation on this request.
func (s *TokenService) AuthenticateDelegatedRequest(ctx context.Context, token, resource string, org slug.Slug) (context.Context, authorization.DelegatedPrincipal, error) {
	if org == "" {
		return ctx, authorization.DelegatedPrincipal{}, ErrInvalidAccessToken
	}
	return s.authenticateDelegated(ctx, token, resource, org)
}

// AuthenticateResourceRequest derives the principal from the verified access grant.
func (s *TokenService) AuthenticateResourceRequest(ctx context.Context, token, resource string) (context.Context, authorization.DelegatedPrincipal, error) {
	return s.authenticateDelegated(ctx, token, resource, "")
}

func (s *TokenService) authenticateDelegated(ctx context.Context, token, resource string, org slug.Slug) (context.Context, authorization.DelegatedPrincipal, error) {
	hash, ok := credentialHash(token, accessCredential)
	if !ok || !s.deployment.AcceptsResource(resource) || authorization.DelegatedSource(ctx) != "" {
		return ctx, authorization.DelegatedPrincipal{}, ErrInvalidAccessToken
	}
	validOrg := func(granted slug.Slug) bool { return granted != "" && (org == "" || org == granted) }
	issuance := s.issuance("")
	type authenticated struct {
		principal authorization.DelegatedPrincipal
		scopeKeys []string
		grantID   int64
		clientID  string
	}
	read := func(ctx context.Context, db postgres.DBTX) (authenticated, error) {
		user, err := mcpauth.AuthenticateAccessToken(ctx, db, issuance.Issuer, issuance.Audience, hash)
		if err == nil {
			var principalID string
			switch {
			case !user.InstanceInventory && validOrg(user.Organization) && user.MemberID > 0:
				principalID = "member:" + strconv.FormatInt(int64(user.MemberID), 10)
			case org == "" && user.Organization == "" && user.MemberID == 0 && user.UserID > 0:
				source := authorization.SourceDelegatedAccount
				if user.InstanceInventory {
					source = authorization.SourceDelegatedInstance
				}
				scopeKeys := authorization.DelegationScopeKeys(source)
				if !slices.ContainsFunc(user.ScopeKeys, func(key string) bool { return slices.Contains(scopeKeys, key) }) {
					return authenticated{}, ErrInvalidAccessToken
				}
				principalID = "user:" + strconv.FormatInt(int64(user.UserID), 10)
			default:
				return authenticated{}, ErrInvalidAccessToken
			}
			return authenticated{
				principal: authorization.DelegatedPrincipal{Organization: user.Organization, User: user.User, PrincipalID: principalID, InstanceInventory: user.InstanceInventory},
				scopeKeys: user.ScopeKeys,
				grantID:   user.GrantID,
				clientID:  user.ClientID,
			}, nil
		}
		if !xerror.Is(err, mcpauth.ErrNotFound) {
			return authenticated{}, err
		}
		var machine mcpauth.MachinePrincipal
		if org == "" {
			machine, err = mcpauth.ResolveMachineAccessToken(ctx, db, issuance, hash)
		} else {
			machine, err = mcpauth.AuthenticateMachineAccessToken(ctx, db, issuance, org, hash)
		}
		if xerror.Is(err, mcpauth.ErrNotFound) {
			return authenticated{}, ErrInvalidAccessToken
		}
		if err != nil {
			return authenticated{}, err
		}
		if !validOrg(machine.Organization) {
			return authenticated{}, ErrInvalidAccessToken
		}
		return authenticated{
			principal: authorization.DelegatedPrincipal{
				Organization: machine.Organization, APIKey: machine.APIKey, PrincipalID: "api_key:" + strconv.FormatInt(machine.APIKeyID, 10),
			},
			scopeKeys: machine.ScopeKeys,
			grantID:   machine.GrantID,
			clientID:  machine.ClientID,
		}, nil
	}
	identity, err := postgres.InRead(postgres.WithoutTransactionChecks(ctx), s.txm, read)
	if err != nil {
		return ctx, authorization.DelegatedPrincipal{}, err
	}
	ctx = authorization.WithDelegatedPrincipal(ctx, identity.principal, identity.scopeKeys, func(ctx context.Context, db postgres.DBTX) error {
		current, err := read(ctx, db)
		if xerror.Is(err, ErrInvalidAccessToken) || (err == nil && (current.clientID != identity.clientID || current.grantID != identity.grantID || current.principal != identity.principal || !slices.Equal(current.scopeKeys, identity.scopeKeys))) {
			return authorization.ErrDelegatedAuthorizationChanged
		}
		return err
	})
	// Only the MCP resource endpoint authenticates without a REST route organization.
	if org == "" {
		ctx = reqctx.WithMCPAudit(ctx, identity.principal.Organization, identity.principal.EventActor(), identity.clientID)
	}
	return authorization.WithDelegatedCredential(ctx, identity.grantID, issuance.Issuer, issuance.Audience, hash), identity.principal, nil
}
