package executionbroker

import (
	"context"
	"encoding/json"
	"io"
	"net/textproto"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func pinnedOrdersArtifact(t *testing.T, statement string) FTPArtifactRequest {
	t.Helper()
	config := []byte(`{"host":"ftp.example.test","port":21}`)
	digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, config)
	require.NoError(t, err)
	saved, err := json.Marshal(map[string]string{"statement": statement})
	require.NoError(t, err)
	return FTPArtifactRequest{
		ConnectorExecutionRequest: queriessvc.ConnectorExecutionRequest{
			ConcurrencyLimit: 1, ConcurrencyQueueLimit: 1, ConcurrencyQueueTimeout: time.Second,
			OrganizationSlug: "acme", DataSourceSlug: "orders", DataSourceType: model.DataSourceTypeFTP,
			ConfigJSON: config, PinnedConfigDigest: digest, StatementJSON: json.RawMessage(statement),
			CredentialReference: "login/2026-01-01T00:00:00Z",
			Limits:              types.ExecutionLimits{MaxResponseBytes: 1024, MaxFileBytes: 1024},
		},
		SavedQueryData: saved, Directory: "reserved", ArtifactEvidence: ftp.ArtifactEvidence{DeliveryID: uuid.New()},
	}
}

const (
	ordersCSVWrite = `{"operation":"write","format":"csv","path":"orders.csv"}`
	ordersCSVRead  = `{"operation":"read","format":"csv","path":"orders.csv"}`
)

func TestFTPArtifactRejectsUnboundOutputBeforeProviderAccess(t *testing.T) {
	invalidBase := []byte(`{"host":"ftp.example.test","base_path":"a\\b"}`)
	invalidDigest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, invalidBase)
	require.NoError(t, err)
	for _, tc := range []struct {
		name, kind, statement string
		change                func(*FTPArtifactRequest)
	}{
		{"changed configuration", kindFTPArtifactPrepare, ordersCSVWrite, func(r *FTPArtifactRequest) { r.ConfigJSON = []byte(`{"host":"changed.example.test"}`) }},
		{"invalid directory separator", kindFTPArtifactPrepare, ordersCSVWrite, func(r *FTPArtifactRequest) {
			r.ConfigJSON = invalidBase
			r.PinnedConfigDigest = invalidDigest
		}},
		{"wrong format", kindFTPArtifactPrepare, `{"operation":"write","format":"json","path":"orders.json"}`, nil},
		{"read only sink", kindFTPArtifactPrepare, ordersCSVWrite, func(r *FTPArtifactRequest) { r.Limits.ReadOnly = true }},
		{"null rows", kindFTPArtifactPrepare, ordersCSVWrite, func(r *FTPArtifactRequest) { r.Content = json.RawMessage("null") }},
		{"encoded file too large", kindFTPArtifactPrepare, ordersCSVWrite, func(r *FTPArtifactRequest) { r.Limits.MaxFileBytes = 1 }},
		{"missing evidence", kindFTPArtifactPublish, ordersCSVWrite, nil},
		{"nested read", kindFTPArtifactRead, `{"operation":"read","format":"csv","path":"other/orders.csv"}`, nil},
		{"missing revision", kindFTPArtifactRead, ordersCSVRead, func(r *FTPArtifactRequest) { r.CredentialReference = "login" }},
		{"reconciliation", kindFTPArtifactRead, ordersCSVRead, func(r *FTPArtifactRequest) {
			r.Limits.MaxResponseBytes = 1024
			r.ReconcileOnly = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &Broker{factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
				t.Fatal("unexpected FTP access")
				return nil, io.ErrClosedPipe
			}}
			r := pinnedOrdersArtifact(t, tc.statement)
			r.PublishRequestID = uuid.New()
			if tc.kind != kindFTPArtifactRead {
				r.SinkExecution = true
				r.Content = json.RawMessage(`[{"id":"123"}]`)
			}
			if tc.change != nil {
				tc.change(&r)
			}
			payload, err := json.Marshal(r)
			require.NoError(t, err)
			out, ok := b.processFTPArtifact(t.Context(), requestrepo.Request{ID: r.PublishRequestID, OrganizationSlug: "acme", Kind: tc.kind}, payload)
			require.False(t, ok)
			require.Equal(t, encryptedResponse{ErrorCode: artifactBindingRefused}, out)
		})
	}
}

func TestFTPArtifactSubmissionRequiresMatchingAuthorityAndLimits(t *testing.T) {
	r := pinnedOrdersArtifact(t, ordersCSVRead)
	repo := &fakeRequestRepo{}
	b := &Broker{repo: repo}
	require.ErrorIs(t, b.PublishFTPArtifact(t.Context(), r), ErrFTPArtifactBindingRefused)
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{User: "reader"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	rows, err := b.ReadFTPArtifact(ctx, r)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, rows)
	ctx = authorization.WithStandingCompletionPublication(t.Context(), 7, nil)
	r.QueuedSource = &queriessvc.QueuedConnectorSource{JobID: 7, StandingSchedule: true}
	rows, err = b.ReadFTPArtifact(ctx, r)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, rows)
	evidence, err := b.PrepareFTPArtifact(ctx, r)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Zero(t, evidence)
	r = pinnedOrdersArtifact(t, ordersCSVWrite)
	r.SinkExecution = true
	r.Content = json.RawMessage(`[{"id":"123"}]`)
	r.Limits.MaxResponseBytes = 1
	evidence, err = b.PrepareFTPArtifact(t.Context(), r)
	require.ErrorIs(t, err, ErrFTPArtifactBindingRefused)
	require.Zero(t, evidence)
	r.Limits.MaxResponseBytes = 1024
	r.ReconcileOnly = true
	_, err = b.PrepareFTPArtifact(t.Context(), r)
	require.ErrorIs(t, err, ErrFTPArtifactBindingRefused)
	require.Zero(t, repo.created)
}

func TestFTPArtifactWorkerSuccessRequiresMatchingEvidenceOrRows(t *testing.T) {
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	repo := &fakeRequestRepo{}
	b := &Broker{
		audit: testCredentialHandoffRecorder{}, admission: testutil.FakeOperationAdmission{},
		txm: fakeTXM{}, repo: repo, cipher: cipher, dispatcher: NewPollerDispatcher(), requestTimeout: testRequestTimeout,
	}
	for _, reply := range []*ftpArtifactResponse{nil, {}, {Evidence: &ftp.ArtifactEvidence{DeliveryID: uuid.New()}}} {
		payload, err := json.Marshal(encryptedResponse{FTPArtifact: reply})
		require.NoError(t, err)
		repo.request = requestrepo.Request{State: requestrepo.StateSucceeded, ResultCiphertext: mustEncrypt(t, cipher, payload)}
		r := pinnedOrdersArtifact(t, ordersCSVWrite)
		r.SinkExecution = true
		r.Content = json.RawMessage(`[{"id":"123"}]`)
		evidence, err := b.PrepareFTPArtifact(t.Context(), r)
		require.ErrorIs(t, err, ErrFTPArtifactBindingRefused)
		require.Zero(t, evidence)
		rows, err := b.ReadFTPArtifact(t.Context(), pinnedOrdersArtifact(t, ordersCSVRead))
		require.ErrorIs(t, err, ErrFTPArtifactBindingRefused)
		require.Nil(t, rows)
	}
}

func TestFTPArtifactDispatchFailureDoesNotReturnRows(t *testing.T) {
	r := pinnedOrdersArtifact(t, ordersCSVRead)
	payload, err := json.Marshal(r)
	require.NoError(t, err)
	repo := &fakeRequestRepo{dispatchErr: io.ErrUnexpectedEOF}
	b := &Broker{txm: fakeTXM{}, repo: repo, factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		t.Fatal("unexpected FTP access")
		return nil, io.ErrClosedPipe
	}}
	request := requestrepo.Request{Kind: kindFTPArtifactRead, OrganizationSlug: "acme", ID: uuid.New(), ClaimToken: uuid.New()}
	out, ok := b.processFTPArtifact(t.Context(), request, payload)
	require.False(t, ok)
	require.Equal(t, encryptedResponse{ErrorCode: errorCodeQueryFailed}, out)
	require.Equal(t, request.ClaimToken, repo.lastDispatch.ClaimToken)
	require.Equal(t, 1, repo.dispatchCalls)
}

func TestFTPArtifactClosesIncompatibleConnector(t *testing.T) {
	r := pinnedOrdersArtifact(t, ordersCSVRead)
	var closed atomic.Int32
	b := &Broker{factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		return &freshConnectionTestConnector{closed: &closed}, nil
	}}
	conn, release, err := b.openFTPArtifact(t.Context(), r)
	require.ErrorIs(t, err, ErrFTPArtifactBindingRefused)
	require.Nil(t, conn)
	require.Nil(t, release)
	require.EqualValues(t, 1, closed.Load())
}

func TestFTPArtifactReadRetryRequiresProviderFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Equal(t, artifactReadUnavailable, artifactReadError(ctx, io.ErrUnexpectedEOF))
	require.Equal(t, artifactReadTransient, artifactReadError(t.Context(), &textproto.Error{Code: 426}))
	require.Equal(t, artifactReadChanged, artifactReadError(t.Context(), ftp.ErrArtifactChanged))
	require.Equal(t, errorCodeResponseSize, artifactReadError(t.Context(), xerror.ExecutionResponseSizeExceeded()))
	uncertain := FTPArtifactError(artifactPublishUncertain)
	require.True(t, uncertain.PublicationUncertain())
	require.False(t, uncertain.RetryableRead())
	require.Empty(t, uncertain.ArtifactReadReason())
}

type artifactPermitLookup struct {
	postgres.DBTX
	producer []byte
	err      error
	lookups  int
}

func (p *artifactPermitLookup) RunInTx(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	return fn(ctx, p)
}

func (p *artifactPermitLookup) RunRead(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	return fn(ctx, p)
}

func (p *artifactPermitLookup) QueryRow(context.Context, string, ...any) pgx.Row {
	p.lookups++
	return p
}

func (p *artifactPermitLookup) Scan(dest ...any) error {
	if p.err != nil {
		return p.err
	}
	if raw, ok := dest[0].(*[]byte); ok {
		*raw = p.producer
		return nil
	}
	*dest[0].(*bool) = false
	return nil
}

func TestArtifactPermitRefusalStopsPublicationBeforeOpeningFTP(t *testing.T) {
	req := pinnedOrdersArtifact(t, ordersCSVWrite)
	req.SinkExecution = true
	request := requestrepo.Request{ID: uuid.New(), ClaimToken: uuid.New(), OrganizationSlug: "acme", Kind: kindFTPArtifactPublish}
	lookup := &artifactPermitLookup{}
	b := &Broker{txm: lookup}
	check := func(code string, calls int) {
		t.Helper()
		lookup.lookups = 0
		out, ok := b.publishFTPArtifact(t.Context(), request, req, []byte("id\n123\n"))
		require.False(t, ok)
		require.Equal(t, encryptedResponse{ErrorCode: code}, out)
		require.Equal(t, calls, lookup.lookups)
	}
	req.CredentialReference = "login"
	check(artifactBindingRefused, 0)
	req.CredentialReference = "login/2026-01-01T00:00:00Z"
	lookup.err = io.ErrUnexpectedEOF
	check(artifactPublishUncertain, 1)
	lookup.err = nil
	lookup.producer = []byte(`{"native":true}`)
	check(artifactBindingRefused, 2)
	req.QueuedSource = &queriessvc.QueuedConnectorSource{JobID: 8, WebhookReplay: true}
	check(artifactBindingRefused, 0)
	req.QueuedSource.WebhookReplay = false
	lookup.producer = []byte(`{"directory":"reserved"}`)
	check(artifactBindingRefused, 1)
}

func TestArtifactPermitLookupFailureIsNotARetryableProviderRead(t *testing.T) {
	r := pinnedOrdersArtifact(t, ordersCSVRead)
	payload, err := json.Marshal(r)
	require.NoError(t, err)
	lookup := &artifactPermitLookup{err: io.ErrUnexpectedEOF}
	b := &Broker{txm: lookup, repo: &fakeRequestRepo{}, factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		t.Fatal("unexpected FTP access")
		return nil, io.ErrClosedPipe
	}}
	out, ok := b.processFTPArtifact(t.Context(), requestrepo.Request{Kind: kindFTPArtifactRead, OrganizationSlug: "acme"}, payload)
	require.False(t, ok)
	require.Equal(t, encryptedResponse{ErrorCode: errorCodeQueryFailed}, out)
	require.Equal(t, 1, lookup.lookups)
}
