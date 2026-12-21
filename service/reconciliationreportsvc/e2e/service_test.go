package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/containerfixture"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/postgres/reconciliationreports"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/reconciliationreportsvc"
)

func TestMain(m *testing.M) { os.Exit(containerfixture.Run(m, "database")) }

func TestReconciliationReportsRecheckCapturedAuthority(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "reconciliation report authorization")
	txm := postgres.NewTransactionManager(pool)
	policy, err := authorization.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, tx, org, user, key, target)
		})
	})
	require.NoError(t, err)
	keyring, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": make([]byte, 32)}, nil)
	require.NoError(t, err)
	service, err := reconciliationreportsvc.New(txm, policy, keyring)
	require.NoError(t, err)
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO organizations (id, name, slug) VALUES (10,'Alpha','alpha');
INSERT INTO projects (id, organization_id, name, slug) VALUES (11,10,'Pipelines','pipelines');
INSERT INTO roles (id, organization_id, name, slug) VALUES (13,10,'Author','author');
INSERT INTO users (id, slug, email, role, verified_at) VALUES (16,'author','author@example.test','user',now());
INSERT INTO organization_members (id, organization_id, user_id, role_id) VALUES (19,10,16,13);
INSERT INTO permissions (id, resource, action) VALUES (20,'pipelines','update'), (21,'datasources','read'), (22,'queries','read');
INSERT INTO role_permissions (role_id, permission_id) VALUES (13,20), (13,21), (13,22);
INSERT INTO credentials (id, organization_id, slug, kind, credential_type, status, encrypted_payload) VALUES
    (25,10,'git-credential','static_secret','git','active','fixture'),
    (26,10,'query-credential','static_secret','postgres','active','fixture');
INSERT INTO data_sources (id, organization_id, credential_id, slug, name, type, config) VALUES
    (30,10,25,'git-source','Git source','git','{}'), (31,10,26,'query-source','Query source','postgres','{}');
INSERT INTO queries (id, data_source_id, slug, name, data) VALUES (40,31,'saved','Saved operation','{}');`)
	const org, project, source = slug.Slug("alpha"), slug.Slug("pipelines"), slug.Slug("git-source")
	const operation = datasourcessvc.ReconcilePipelinesOperation
	issuance := mcpauth.Issuance{Issuer: "https://issuer.example.test", Audience: "https://core.example.test/api/mcp", ClientID: "reader"}
	keys := authorization.DelegationScopeKeys(authorization.SourceDelegatedUser)
	newGrant := func() int64 {
		t.Helper()
		id, err := mcpauth.CreateUserGrant(t.Context(), pool, issuance, "author", mcpauth.UserGrantScope{Organization: org}, 1, 7200, keys)
		require.NoError(t, err)
		return id
	}
	caller := func(grant int64, credential string) context.Context {
		identity := authorization.DelegatedPrincipal{Organization: org, User: "author", PrincipalID: "member:19"}
		ctx := authorization.WithDelegatedPrincipal(t.Context(), identity, keys, func(ctx context.Context, tx postgres.DBTX) error {
			return mcpauth.CheckActiveGrant(ctx, tx, grant)
		})
		return authorization.WithDelegatedCredential(ctx, grant, issuance.Issuer, issuance.Audience, credential)
	}
	grant := newGrant()
	queryRead := authorization.Input{
		Operation: operation, Action: model.Read, Resource: model.ResourceQueries,
		Target: model.AuthorizationTarget{Kind: "queries", Slug: "saved", DataSourceSlug: "query-source"},
	}
	payload := append(bytes.Repeat([]byte("x"), reconciliationreportsvc.ChunkBytes), []byte("exact reconciliation tail")...)
	ctx := authorization.WithOperationReadCapture(caller(grant, "initial-credential"), operation)
	receipt, err := postgres.InTx(ctx, txm, func(ctx context.Context, _ postgres.DBTX) (reconciliationreportsvc.Receipt, error) {
		if err := authorization.RequireDelegatedOperation(ctx, org, policy, queryRead); err != nil {
			return reconciliationreportsvc.Receipt{}, err
		}
		return service.Retain(ctx, org, project, source, payload)
	})
	require.NoError(t, err)
	digest := sha256.Sum256(payload)
	require.Equal(t, hex.EncodeToString(digest[:]), receipt.SHA256)
	var rebuilt []byte
	for i := int32(0); i < 2; i++ {
		chunk, err := service.Read(caller(grant, "rotated-credential"), org, project, receipt.ID, i)
		require.NoError(t, err)
		require.Equal(t, receipt, chunk.Receipt)
		rebuilt = append(rebuilt, chunk.Bytes...)
	}
	require.Equal(t, payload, rebuilt)
	_, err = service.Read(caller(newGrant(), "other-credential"), org, project, receipt.ID, 0)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)
	exec(`DELETE FROM role_permissions WHERE role_id=13 AND permission_id=22`)
	_, err = service.Read(caller(grant, "rotated-credential"), org, project, receipt.ID, 0)
	require.ErrorIs(t, err, authorization.ErrDelegatedAuthorizationChanged)
	exec(`INSERT INTO role_permissions (role_id, permission_id) VALUES (13,22)`)
	_, err = service.Read(caller(grant, "rotated-credential"), org, project, receipt.ID, 0)
	require.NoError(t, err)
	exec(`UPDATE pipeline_reconciliation_report_chunks target SET ciphertext=other.ciphertext
FROM pipeline_reconciliation_report_chunks other
WHERE target.report_id=$1 AND other.report_id=target.report_id AND target.sequence=0 AND other.sequence=1`, receipt.ID.String())
	_, err = service.Read(caller(grant, "rotated-credential"), org, project, receipt.ID, 0)
	require.ErrorIs(t, err, crypto.ErrCredentialCiphertext)

	exec(`DELETE FROM queries WHERE id=40`)
	_, err = pool.Exec(t.Context(), `INSERT INTO queries (id,data_source_id,slug,name,data) VALUES (41,31,'saved','Replacement','{}')`)
	require.True(t, postgres.IsUniqueViolation(err, "queries_data_source_id_slug_key"), "%v", err)
	exec(`INSERT INTO queries (id,data_source_id,slug,name,data) VALUES (41,31,'replacement','Replacement','{}')`)
	_, err = service.Read(caller(grant, "rotated-credential"), org, project, receipt.ID, 0)
	require.ErrorIs(t, err, authorization.ErrDelegatedAuthorizationChanged)
}
