package executionbroker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	pgsource "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

const previewOrdersConfig = `{"host":"db.example.test"}`

func ordersPreviewRequest() PostgresPreviewRequest {
	return PostgresPreviewRequest{
		OrganizationSlug: "acme", DataSourceSlug: "orders", CredentialVersion: "login/2026-01-01T00:00:00Z",
		ConfigVersion: fmt.Sprintf("%x", sha256.Sum256([]byte(previewOrdersConfig))),
		Setup:         pgsource.CaptureSetup{Schema: "public", Table: "orders", Publication: "changes", Slot: "orders_slot"},
		Limits:        types.ExecutionLimits{ReadOnly: true, ConnectorTimeout: time.Second}, ConcurrencyLimit: 1, QueueCapacity: 1, QueueTimeout: time.Second,
	}
}

func TestPostgresPreviewRejectsUnboundWorkerInput(t *testing.T) {
	registry, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	repo := &fakeRequestRepo{}
	b := &Broker{registry: registry, repo: repo}
	for _, tc := range []struct{ name, org, version, config, code string }{
		{"different organization", "other", "login/2026-01-01T00:00:00Z", previewOrdersConfig, errorCodeInvalidRequest},
		{"invalid slug", "acme", "bad slug/2026-01-01T00:00:00Z", previewOrdersConfig, errorCodeInvalidRequest},
		{"invalid revision", "acme", "login/broken", previewOrdersConfig, errorCodeInvalidRequest},
		{"different endpoint", "acme", "login/2026-01-01T00:00:00Z", "{}", errorCodeInvalidRequest},
		{"disabled registration", "acme", "login/2026-01-01T00:00:00Z", previewOrdersConfig, connectorUnavailableCode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := ordersPreviewRequest()
			p.CredentialVersion = tc.version
			payload, err := json.Marshal(postgresPreviewEnvelope{PostgresPreviewRequest: p, ConfigJSON: []byte(tc.config), CredentialsJSON: []byte("{}")})
			require.NoError(t, err)
			out, ok := b.processPostgresPreview(t.Context(), requestrepo.Request{Kind: kindPostgresPreview, OrganizationSlug: tc.org}, payload)
			require.False(t, ok)
			require.Equal(t, tc.code, out.ErrorCode)
			require.Nil(t, out.PostgresPreview)
			require.Zero(t, repo.dispatchCalls)
		})
	}
}

type previewSourceLookup struct {
	fakeTXM
	postgres.DBTX
	active bool
	err    error
}

func (s previewSourceLookup) RunRead(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	return fn(ctx, s)
}
func (s previewSourceLookup) QueryRow(context.Context, string, ...any) pgx.Row { return s }
func (s previewSourceLookup) Scan(dest ...any) error {
	if s.err != nil {
		return s.err
	}
	// FindDataSourceBySlug scans the source columns followed by credential metadata.
	*dest[5].(*string) = model.DataSourceTypePostgres.String()
	*dest[6].(*[]byte) = []byte(previewOrdersConfig)
	*dest[7].(*bool) = s.active
	*dest[15].(*string) = "not_imported"
	*dest[len(dest)-1].(*[]byte) = []byte(`{"slug":"login","status":"active","kind":"static_secret","updated_at":"2026-01-01T00:00:00Z"}`)
	return nil
}

type previewLogin struct {
	credentialssvc.RuntimeCredential
	err   error
	calls int
}

func (l *previewLogin) ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	l.calls++
	return l.RuntimeCredential, l.err
}

func TestPostgresPreviewRechecksAuthorityAndDiscardsMismatchedIdentity(t *testing.T) {
	p := ordersPreviewRequest()
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	identity := pgsource.CaptureSource{
		SystemID: 1, Digest: [32]byte{1}, Schema: p.Setup.Schema, Table: p.Setup.Table, Slot: p.Setup.Slot, Publication: p.Setup.Publication,
	}
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                      string
		denyAt                    int
		lookup                    previewSourceLookup
		loginErr                  error
		stale, disabled, mismatch bool
		want                      error
		resolves, dispatches      int
	}{
		{name: "denied before lookup", denyAt: 1, want: io.ErrClosedPipe},
		{name: "lookup failure", lookup: previewSourceLookup{err: io.ErrUnexpectedEOF}, want: io.ErrUnexpectedEOF},
		{name: "inactive source", want: errPreview},
		{name: "resolution failure", lookup: previewSourceLookup{active: true}, loginErr: io.ErrUnexpectedEOF, want: io.ErrUnexpectedEOF, resolves: 1},
		{name: "rotated credential", lookup: previewSourceLookup{active: true}, stale: true, want: errPreview, resolves: 1},
		{name: "disabled connector", lookup: previewSourceLookup{active: true}, disabled: true, want: connector.ErrConnectorUnavailable, resolves: 1},
		{name: "denied after resolution", lookup: previewSourceLookup{active: true}, denyAt: 2, want: io.ErrClosedPipe, resolves: 1},
		{name: "matching table", lookup: previewSourceLookup{active: true}, resolves: 1, dispatches: 1},
		{name: "different table", mismatch: true, lookup: previewSourceLookup{active: true}, want: errPreview, resolves: 1, dispatches: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workerSource := identity
			if tc.mismatch {
				workerSource.Table = "other"
			}
			reply, err := json.Marshal(encryptedResponse{PostgresPreview: &workerSource})
			require.NoError(t, err)
			repo := &fakeRequestRepo{request: requestrepo.Request{State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, cipher, reply)}}
			dispatcher := &recordingDispatcher{}
			b := &Broker{txm: tc.lookup, repo: repo, cipher: cipher, admission: testutil.FakeOperationAdmission{}, dispatcher: dispatcher, audit: testCredentialHandoffRecorder{}, requestTimeout: testRequestTimeout}
			if tc.disabled {
				b.registry = disabled
			}
			login := &previewLogin{RuntimeCredential: credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, Version: p.CredentialVersion, PlaintextJSON: []byte("{}")}, err: tc.loginErr}
			if tc.stale {
				login.Version = "login/2026-01-02T00:00:00Z"
			}
			checks := 0
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				checks++
				if checks == tc.denyAt {
					return io.ErrClosedPipe
				}
				return nil
			})
			source, err := b.PreviewPostgresCapture(ctx, login, p)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Zero(t, source)
			} else {
				require.NoError(t, err)
				require.Equal(t, identity, source)
			}
			require.Equal(t, tc.resolves, login.calls)
			require.EqualValues(t, tc.dispatches, dispatcher.calls.Load())
			if tc.resolves > 0 {
				require.Equal(t, []byte{0, 0}, login.PlaintextJSON)
			}
		})
	}
}
