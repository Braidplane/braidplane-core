package mcpauthsvc

import (
	"context"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

const consentLifetime = 5 * 60

type ConsentDecision string

const (
	ConsentDeny      ConsentDecision = "deny"
	ConsentReadOnly  ConsentDecision = "read_only"
	ConsentReadWrite ConsentDecision = "read_write"
)

type BrowserIdentity struct {
	User, Organization    slug.Slug
	SessionID             string
	AuthenticationVersion int64
	AuthenticatedAt       time.Time
	InstanceInventory     bool
}

func (identity BrowserIdentity) grantScope() mcpauth.UserGrantScope {
	return mcpauth.UserGrantScope{Organization: identity.Organization, InstanceInventory: identity.InstanceInventory}
}

func (identity BrowserIdentity) readScopes() []string {
	if identity.InstanceInventory {
		return authorization.DelegationScopeKeys(authorization.SourceDelegatedInstance)
	}
	if identity.Organization == "" {
		return authorization.ReadOnlyAccountDelegationScopeKeys()
	}
	return authorization.ReadOnlyUserDelegationScopeKeys()
}

func (identity BrowserIdentity) valid() bool {
	return identity.User != "" && identity.SessionID != "" && identity.AuthenticationVersion > 0 &&
		(!identity.InstanceInventory || identity.Organization == "")
}

// BeginUserConsent pins the verified identity before returning a one-use browser prompt.
func (s *TokenService) BeginUserConsent(ctx context.Context, request AuthorizationRequest, state string, browser BrowserIdentity) (model.MCPConsentPrompt, error) {
	if !browser.valid() {
		return model.MCPConsentPrompt{}, ErrInvalidGrant
	}
	if !validConsentState(state) {
		return model.MCPConsentPrompt{}, ErrInvalidRequest
	}
	client, binding, err := s.deployment.ValidateAuthorization(ctx, request)
	if err != nil {
		return model.MCPConsentPrompt{}, err
	}
	redirect, err := url.Parse(binding.redirectURI)
	if err != nil {
		return model.MCPConsentPrompt{}, xerror.Unexpected().Detail("invalid verified redirect URI")
	}
	nonce, err := oauthflow.RandomState()
	if err != nil {
		return model.MCPConsentPrompt{}, err
	}
	scopeKeys := authorization.DelegationScopeKeys(authorization.SourceDelegatedUser)
	if browser.InstanceInventory {
		scopeKeys = browser.readScopes()
		if len(scopeKeys) == 0 {
			return model.MCPConsentPrompt{}, ErrInvalidGrant
		}
	} else if browser.Organization == "" {
		scopeKeys = authorization.DelegationScopeKeys(authorization.SourceDelegatedAccount)
	}
	readScopeKeys := browser.readScopes()
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (model.MCPConsentPrompt, error) {
		id, err := mcpauth.CreateUserGrant(ctx, tx, s.issuance(binding.clientID),
			browser.User, browser.grantScope(), browser.AuthenticationVersion, grantLifetime, scopeKeys)
		if err != nil {
			return model.MCPConsentPrompt{}, invalidGrantIfMissing(err)
		}
		if err := mcpauth.CreatePendingConsent(ctx, tx, mcpauth.PendingConsent{
			GrantID: id, RedirectURI: binding.redirectURI, Challenge: binding.challenge, ClientState: state,
		}, oauthflow.HashState(nonce), oauthflow.HashState(browser.SessionID), consentLifetime); err != nil {
			return model.MCPConsentPrompt{}, err
		}
		var reads, changes []string
		for _, key := range scopeKeys {
			if slices.Contains(readScopeKeys, key) {
				reads = append(reads, key)
			} else {
				changes = append(changes, key)
			}
		}
		return model.MCPConsentPrompt{
			ID: nonce, ClientID: client.ID, ClientName: client.Name, RedirectOrigin: redirect.Scheme + "://" + redirect.Host,
			Resource: binding.resource, User: browser.User, Organization: browser.Organization, InstanceInventory: browser.InstanceInventory,
			ReadOperations:   authorization.DelegationScopeDescriptions(reads),
			ChangeOperations: authorization.DelegationScopeDescriptions(changes),
		}, nil
	})
}

// CompleteUserConsent consumes the prompt and issues a code in the same transaction.
// The browser boundary must validate CSRF before calling it.
func (s *TokenService) CompleteUserConsent(ctx context.Context, nonce string, browser BrowserIdentity, decision ConsentDecision) (string, error) {
	if decision != ConsentDeny && decision != ConsentReadOnly && decision != ConsentReadWrite {
		return "", ErrInvalidRequest
	}
	if !browser.valid() || !validBase64URL32(nonce) || (browser.InstanceInventory && decision == ConsentReadWrite) {
		return "", ErrInvalidGrant
	}
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (string, error) {
		issuance := s.issuance("")
		pending, err := mcpauth.ConsumePendingConsent(ctx, tx, issuance, oauthflow.HashState(nonce), oauthflow.HashState(browser.SessionID),
			browser.User, browser.grantScope(), browser.AuthenticationVersion)
		if err != nil {
			return "", invalidGrantIfMissing(err)
		}
		response := make(url.Values, 1)
		if decision != ConsentDeny {
			if decision == ConsentReadOnly {
				err := mcpauth.NarrowUserGrantScopes(ctx, tx, pending.GrantID, browser.readScopes())
				if err != nil {
					return "", invalidGrantIfMissing(err)
				}
			}
			code, err := issueConsentCode(ctx, tx, pending)
			if err != nil {
				return "", invalidGrantIfMissing(err)
			}
			response.Set("code", code)
		} else {
			if err := mcpauth.RevokeGrant(ctx, tx, pending.GrantID); err != nil {
				return "", err
			}
			response.Set("error", "access_denied")
		}
		return consentCallback(pending.RedirectURI, pending.ClientState, issuance.Issuer, response)
	})
}

// CanSelectInstanceInventory reports whether the browser can request the separate read-only grant.
func (s *TokenService) CanSelectInstanceInventory(ctx context.Context, browser BrowserIdentity) (bool, error) {
	if !browser.valid() || len(authorization.DelegationScopeKeys(authorization.SourceDelegatedInstance)) == 0 {
		return false, nil
	}
	return postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (bool, error) {
		return mcpauth.CanSelectInstanceInventory(ctx, db, browser.User, browser.AuthenticationVersion)
	})
}

// RejectUnsupportedUserScope sends the error only to a verified client redirect.
func (s *TokenService) RejectUnsupportedUserScope(ctx context.Context, request AuthorizationRequest, state string) (string, error) {
	if !validConsentState(state) {
		return "", ErrInvalidRequest
	}
	_, binding, err := s.deployment.ValidateAuthorization(ctx, request)
	if err != nil {
		return "", err
	}
	return consentCallback(binding.redirectURI, state, binding.issuer, url.Values{"error": {"invalid_scope"}})
}

func validConsentState(state string) bool {
	return len(state) <= 2048 && !strings.ContainsFunc(state, func(r rune) bool { return r < ' ' || r > '~' })
}

func consentCallback(redirectURI, state, issuer string, response url.Values) (string, error) {
	callback, err := url.Parse(redirectURI)
	if err != nil {
		return "", xerror.Unexpected().Detail("invalid verified redirect URI")
	}
	response.Set("iss", issuer)
	if state != "" {
		response.Set("state", state)
	}
	if callback.RawQuery != "" {
		callback.RawQuery += "&"
	}
	callback.RawQuery += response.Encode()
	return callback.String(), nil
}

func issueConsentCode(ctx context.Context, tx postgres.DBTX, pending mcpauth.PendingConsent) (string, error) {
	code, err := newCredential(codeCredential)
	if err != nil {
		return "", err
	}
	_, err = mcpauth.CreateCredential(ctx, tx, mcpauth.Credential{
		Hash: oauthflow.HashState(code), GrantID: pending.GrantID, Kind: codeCredential, LifetimeSeconds: codeLifetime,
		RedirectURI: pending.RedirectURI, Challenge: pending.Challenge,
	})
	if err != nil {
		return "", err
	}
	return code, nil
}
