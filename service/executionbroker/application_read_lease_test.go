package executionbroker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/require"
)

type ledgerReportingSource struct {
	datasourcessvc.Service
	source *datasourcessvc.DataSource
}

func (s *ledgerReportingSource) FindBySlug(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
	return s.source, nil
}

func readLedgerReport(t *testing.T, b *Broker) ([]map[string]any, error) {
	t.Helper()
	ref := func(kind string, name slug.Slug) authorization.ApplicationTarget {
		return authorization.ApplicationTarget{ID: kind + ":" + name.String(), Target: model.AuthorizationTarget{Kind: kind, Slug: name}}
	}
	a := authorization.ApplicationAccess{
		User: "reader", Source: authorization.SourceSession, Organization: "tenant", PrincipalID: "member:1", EnvironmentID: "dev", OrganizationID: "1", Operation: "readApplicationDetail",
		Project: ref("projects", "sales"), Application: ref("applications", "daily"), Live: []authorization.ApplicationBinding{{Source: ref("datasources", "ledger"), Query: ref("queries", "total")}},
	}
	a.Application.Target.ProjectSlug = "sales"
	a.Application.Target.EnvironmentSlug = "dev"
	a.Environment.Target.EnvironmentSlug = "dev"
	a.Live[0].Query.Target.DataSourceSlug = "ledger"
	permissions := []string{"applications:view", "applications:use", "queries:execute", "datasources:read"}
	policy, err := authorization.New(nil, func(_ context.Context, _, _, _ slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return model.AuthorizationFacts{PrincipalID: "member:1", OrganizationID: "1", Valid: true, TargetID: target.Kind + ":" + target.Slug.String(), ProjectID: "sales", EnvironmentID: "dev", Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: permissions}}}, nil
	})
	require.NoError(t, err)
	ds := &datasourcessvc.DataSource{Slug: "ledger", ReadOnly: true, IsActive: true, Type: model.DataSourceTypePostgres, Config: []byte(`{"database":"reporting"}`)}
	saved := func(sql string) json.RawMessage {
		stmt, err := json.Marshal(map[string]string{"type": "postgres", "sql": sql})
		require.NoError(t, err)
		data, err := json.Marshal(map[string]string{"statement": string(stmt)})
		require.NoError(t, err)
		return data
	}
	const sql = `SELECT "id", "category" FROM ONLY "finance"."sales" WHERE "category" = {{category}} ORDER BY "id"`
	repo := &ledgerReportingQuery{query: &queries.Query{Slug: "total", Data: saved(sql)}, params: []*queries.QueryParameter{{Name: "category", DataType: "text", IsRequired: true}}}
	plan := queriessvc.ApplicationRead{
		Access: a, Select: pg.ReportingSelect{Role: "reports", Schema: "finance", Table: "sales", Key: "id", Columns: []string{"id", "category"}, Filters: []string{"category"}},
		Current: func(context.Context) error { return nil }, QueryDigest: queriessvc.ApplicationQueryDigest(repo.query.Data, []*queriessvc.QueryParameter{{Name: "category", DataType: queriessvc.ParameterDataTypeText, IsRequired: true}}), ConfigDigest: fmt.Sprintf("%x", sha256.Sum256(ds.Config)),
	}
	values := map[string]any{"category": "Joe's"}
	svc, err := queriessvc.NewWithExecutionLimits(testutil.FakeTransactionManager{}, repo, &ledgerReportingSource{source: ds}, b, ledgerReportingCredential{}, nil, queriessvc.ExecutionLimits{
		QueryTimeout: time.Minute, ConnectorTimeout: time.Minute, MaxResultRows: 20, MaxFileBytes: 1024, MaxResponseBytes: 2 << 20, ConnectorConcurrencyPerDataSource: 2,
		HTTPTimeout: time.Second, HTTPMaxRedirects: 1, HTTPMaxRequestBytes: 1024, HTTPMaxResponseBytes: 1024, HTTPRetryAttempts: 1,
	}, nil)
	require.NoError(t, err)
	return svc.ReadApplication(t.Context(), policy, plan, values)
}

type ledgerReportingQuery struct {
	queries.Repository
	query  *queries.Query
	params []*queries.QueryParameter
}

func (q ledgerReportingQuery) FindBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (*queries.Query, []*queries.QueryParameter, error) {
	return q.query, q.params, nil
}

type ledgerReportingCredential struct{ credentialssvc.Service }

func (ledgerReportingCredential) ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	return credentialssvc.RuntimeCredential{Version: "reports/2025-01-01T00:00:00Z", PlaintextJSON: []byte(`{"username":"reports","password":"fixture"}`)}, nil
}

type applicationLeaseStore struct {
	fakeRequestRepo
	foreign                   bool
	completeErr               error
	finishedID, finishedToken uuid.UUID
}

func (r *applicationLeaseStore) Claim(_ context.Context, _ postgres.DBTX, id uuid.UUID) (requestrepo.Request, bool, error) {
	r.claimCalls.Add(1)
	r.request = r.created
	r.request.ID = id
	if r.foreign {
		r.request.ID = uuid.New()
	}
	r.request.State = requestrepo.StateRunning
	r.request.ClaimToken = uuid.New()
	return r.request, true, nil
}

func (r *applicationLeaseStore) Complete(ctx context.Context, db postgres.DBTX, id, token uuid.UUID, data []byte, success bool) error {
	r.finishedID, r.finishedToken = id, token
	if r.completeErr != nil {
		return r.completeErr
	}
	return r.fakeRequestRepo.Complete(ctx, db, id, token, data, success)
}

func TestLedgerReportRequiresOwnedLeaseAndDurableCompletion(t *testing.T) {
	failure := io.ErrUnexpectedEOF
	for _, tc := range []struct {
		name                                       string
		createErr, completeErr, queryErr           error
		foreign, revoked, revokeAfterRead, success bool
		calls                                      int32
	}{
		{name: "read completed", success: true, calls: 1},
		{name: "creation failed", createErr: failure},
		{name: "different request claimed", foreign: true},
		{name: "dispatch revoked", revoked: true},
		{name: "authority lost before release", revokeAfterRead: true, calls: 1},
		{name: "connector failed", queryErr: failure, calls: 1},
		{name: "completion failed", completeErr: failure, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cipher, err := crypto.NewAES256(make([]byte, 32))
			require.NoError(t, err)
			repo := &applicationLeaseStore{foreign: tc.foreign, completeErr: tc.completeErr}
			repo.createErr = tc.createErr
			repo.dispatchDenied = tc.revoked
			want := []map[string]any{{"id": 1, "category": "Joe's"}}
			provider := &fixedResultConnector{err: tc.queryErr, result: result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"id", "category"}, RowCount: 1, Rows: want}, 1, nil)}
			b := &Broker{txm: fakeTXM{}, repo: repo, cipher: cipher, requestTimeout: time.Minute, admission: testutil.FakeOperationAdmission{}, factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
				return provider, nil
			}}
			if tc.revokeAfterRead {
				b.admission = testutil.FakeOperationAdmission{WithOperationFn: func(ctx context.Context, org, source slug.Slug, run func(context.Context) error) error {
					require.Equal(t, slug.Slug("tenant"), org)
					require.Equal(t, slug.Slug("ledger"), source)
					err := run(ctx)
					require.NoError(t, err)
					repo.dispatchDenied = true
					return nil
				}}
			}
			configureTestProcessor(t, b)
			rows, err := readLedgerReport(t, b)
			if tc.success {
				require.NoError(t, err)
				require.Equal(t, want, rows)
			} else {
				require.ErrorIs(t, err, authorization.ErrApplicationUnavailable)
				require.Nil(t, rows)
			}
			require.Equal(t, tc.calls, provider.calls.Load())
			require.NotEqual(t, uuid.Nil, repo.created.ID)
			if tc.createErr != nil || tc.foreign {
				require.Equal(t, uuid.Nil, repo.finishedID)
				require.Zero(t, repo.dispatchCalls)
				if tc.foreign {
					require.Equal(t, int32(1), repo.claimCalls.Load())
				} else {
					require.Zero(t, repo.claimCalls.Load())
				}
				return
			}
			require.Equal(t, repo.created.ID, repo.finishedID)
			require.Equal(t, repo.request.ClaimToken, repo.finishedToken)
			require.Equal(t, repo.finishedToken, repo.lastDispatch.ClaimToken)
			require.Equal(t, repo.finishedID, repo.lastDispatch.RequestID)
			if tc.completeErr != nil {
				require.Equal(t, requestrepo.StateRunning, repo.request.State)
				return
			}
			require.Equal(t, int32(1), repo.completeCalls.Load())
			if tc.success {
				require.Equal(t, requestrepo.StateSucceeded, repo.request.State)
			} else {
				require.Equal(t, requestrepo.StateFailed, repo.request.State)
			}
			plain, err := cipher.Decrypt(repo.request.ResultCiphertext)
			require.NoError(t, err)
			empty, err := marshalResponsePlaintext(encryptedResponse{})
			require.NoError(t, err)
			require.Equal(t, empty, plain)
		})
	}
}

type unavailableMarkerCipher struct {
	crypto.AES256
	calls int
}

func (c *unavailableMarkerCipher) Encrypt([]byte) ([]byte, error) {
	c.calls++
	return nil, io.ErrUnexpectedEOF
}

func TestApplicationAdmissionRequiresDeadlineAndEncryptedMarker(t *testing.T) {
	cipher := &unavailableMarkerCipher{}
	b := &Broker{cipher: cipher}
	request := queriessvc.ConnectorExecutionRequest{ConcurrencyQueueTimeout: time.Second}
	_, err := b.claimApplication(t.Context(), request)
	require.ErrorIs(t, err, authorization.ErrApplicationUnavailable)
	require.Zero(t, cipher.calls)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err = b.claimApplication(ctx, request)
	require.ErrorIs(t, err, authorization.ErrApplicationUnavailable)
	require.Equal(t, 1, cipher.calls)
	rows, err := b.executeApplicationRead(ctx, request)
	require.Nil(t, rows)
	require.ErrorIs(t, err, authorization.ErrApplicationUnavailable)
}
