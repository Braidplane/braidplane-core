package mcpauthsvc

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

const userClientPageSize = 20

// ListUserClients returns approved clients in the browser's current scope.
func (s *TokenService) ListUserClients(ctx context.Context, browser BrowserIdentity, after string) ([]string, string, error) {
	if !browser.valid() || !validUserClientID(after) {
		return nil, "", ErrInvalidRequest
	}
	var clientIDs []string
	err := s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		var err error
		clientIDs, err = mcpauth.ListUserClients(ctx, db, s.issuance(""), browser.User, browser.grantScope(),
			browser.AuthenticationVersion, after, userClientPageSize+1)
		return err
	})
	if err != nil {
		return nil, "", err
	}
	if len(clientIDs) <= userClientPageSize {
		return clientIDs, "", nil
	}
	return clientIDs[:userClientPageSize], clientIDs[userClientPageSize-1], nil
}

// DisconnectUserClient revokes every grant for this client in the browser's current scope.
func (s *TokenService) DisconnectUserClient(ctx context.Context, browser BrowserIdentity, clientID string) error {
	if !browser.valid() || clientID == "" || !validUserClientID(clientID) {
		return ErrInvalidRequest
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		err := mcpauth.LockBrowserUser(ctx, tx, browser.User, browser.AuthenticationVersion)
		if xerror.Is(err, mcpauth.ErrNotFound) {
			return ErrInvalidGrant
		}
		if err != nil {
			return err
		}
		return mcpauth.DisconnectUserClient(ctx, tx, s.issuance(clientID), browser.User, browser.grantScope())
	})
}

func validUserClientID(value string) bool {
	return len(value) <= 2048 && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}
