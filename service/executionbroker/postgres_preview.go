package executionbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	pgsource "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

const kindPostgresPreview = "postgres_capture_preview"

var errPreview = xerror.ExecutionUnavailable().Detail("PostgreSQL capture preview unavailable")

// PostgresPreviewRequest inspects one proposed source. It carries no SQL or slot creation instruction.
type PostgresPreviewRequest struct {
	OrganizationSlug  slug.Slug             `json:"organization_slug"`
	DataSourceSlug    slug.Slug             `json:"data_source_slug"`
	ConfigVersion     string                `json:"config_version"`
	CredentialVersion string                `json:"credential_version"`
	Setup             pgsource.CaptureSetup `json:"setup"`
	Limits            types.ExecutionLimits `json:"limits"`
	ConcurrencyLimit  int                   `json:"concurrency_limit"`
	QueueCapacity     int                   `json:"concurrency_queue_limit"`
	QueueTimeout      time.Duration         `json:"concurrency_queue_timeout"`
}

type postgresPreviewEnvelope struct {
	PostgresPreviewRequest
	ConfigJSON      []byte `json:"config"`
	CredentialsJSON []byte `json:"credentials"`
}

type previewCredentials interface {
	ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error)
}

func (p PostgresPreviewRequest) authority() (requestrepo.DispatchAuthority, bool) {
	name, revision, ok := strings.Cut(p.CredentialVersion, "/")
	if !ok || p.OrganizationSlug == "" || p.DataSourceSlug == "" || !p.Limits.ReadOnly || p.Limits.ConnectorTimeout <= 0 ||
		p.ConcurrencyLimit < 1 || p.QueueCapacity < 1 || p.QueueTimeout <= 0 ||
		p.Setup.Schema == "" || p.Setup.Table == "" || p.Setup.Publication == "" || p.Setup.Slot == "" ||
		len(p.ConfigVersion) != sha256.Size*2 {
		return requestrepo.DispatchAuthority{}, false
	}
	if _, err := slug.New(name); err != nil {
		return requestrepo.DispatchAuthority{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, revision)
	if err != nil || at.IsZero() {
		return requestrepo.DispatchAuthority{}, false
	}
	return requestrepo.DispatchAuthority{
		Organization: p.OrganizationSlug.String(), DataSource: p.DataSourceSlug.String(),
		Type: model.DataSourceTypePostgres.String(), ReadOnly: true,
		CredentialSlug: &name, CredentialUpdatedAt: &at,
	}, true
}

func (p PostgresPreviewRequest) matches(s *pgsource.CaptureSource) bool {
	return s != nil && s.SystemID != 0 && s.Digest != [32]byte{} && s.Schema == p.Setup.Schema && s.Table == p.Setup.Table && s.Slot == p.Setup.Slot && s.Publication == p.Setup.Publication
}

// Read the endpoint from the physical source. A preview must never redirect
// a stored login to a caller-supplied host.
func (b *Broker) previewConfig(ctx context.Context, p PostgresPreviewRequest) ([]byte, error) {
	return postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) ([]byte, error) {
		ds, err := datasources.New().FindBySlug(ctx, db, p.OrganizationSlug, p.DataSourceSlug)
		if err != nil {
			return nil, err
		}
		c := ds.Credential
		if !ds.IsActive || ds.Type != model.DataSourceTypePostgres || ds.OrganizationGitLabConnection || c == nil ||
			c.Kind != "static_secret" || c.Status != "active" || c.RevokedAt != nil ||
			credentialssvc.RuntimeCredentialVersion(c.Slug, c.UpdatedAt) != p.CredentialVersion {
			return nil, errPreview
		}
		digest := sha256.Sum256(ds.Config)
		if hex.EncodeToString(digest[:]) != p.ConfigVersion {
			return nil, errPreview
		}
		return ds.Config, nil
	})
}

// PreviewPostgresCapture returns the identity for operator review. It does not enroll the source.
func (b *Broker) PreviewPostgresCapture(ctx context.Context, credentials previewCredentials, p PostgresPreviewRequest) (pgsource.CaptureSource, error) {
	var zero pgsource.CaptureSource
	if _, ok := p.authority(); !ok || credentials == nil || postgres.HasTransaction(ctx) || authorization.HasQueuedPublication(ctx) || !providercall.HasCheck(ctx) {
		return zero, errPreview
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return zero, err
	}
	config, err := b.previewConfig(ctx, p)
	if err != nil {
		return zero, err
	}
	kind := credentialssvc.StaticCredentialTypePostgres
	login, err := credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
		Owner:           credentialssvc.CredentialOwner{OrgSlug: p.OrganizationSlug, DataSourceSlug: p.DataSourceSlug},
		ExpectedVersion: p.CredentialVersion, RequiredStaticType: &kind,
	})
	defer clear(login.PlaintextJSON)
	if err != nil {
		return zero, err
	}
	if login.Kind != credentialssvc.CredentialKindStaticSecret || login.Version != p.CredentialVersion || !json.Valid(login.PlaintextJSON) {
		return zero, errPreview
	}
	envelope := postgresPreviewEnvelope{PostgresPreviewRequest: p, ConfigJSON: config, CredentialsJSON: login.PlaintextJSON}
	if b.registry != nil {
		if err := b.registry.RequireRuntime(model.DataSourceTypePostgres, envelope.CredentialsJSON); err != nil {
			return zero, err
		}
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return zero, err
	}
	response, err := b.submitAndWait(ctx, p.OrganizationSlug.String(), kindPostgresPreview, envelope)
	if err != nil {
		return zero, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return zero, err
	}
	if _, err := b.previewConfig(ctx, p); err != nil {
		return zero, err
	}
	if !p.matches(response.PostgresPreview) {
		return zero, errPreview
	}
	return *response.PostgresPreview, nil
}

func (b *Broker) processPostgresPreview(ctx context.Context, r requestrepo.Request, plaintext []byte) (encryptedResponse, bool) {
	var p postgresPreviewEnvelope
	defer func() { clear(p.CredentialsJSON) }()
	if json.Unmarshal(plaintext, &p) != nil || r.Kind != kindPostgresPreview || r.OrganizationSlug != p.OrganizationSlug.String() {
		return encryptedResponse{ErrorCode: errorCodeInvalidRequest}, false
	}
	authority, ok := p.authority()
	digest := sha256.Sum256(p.ConfigJSON)
	if !ok || !json.Valid(p.CredentialsJSON) || !json.Valid(p.ConfigJSON) || hex.EncodeToString(digest[:]) != p.ConfigVersion {
		return encryptedResponse{ErrorCode: errorCodeInvalidRequest}, false
	}
	if b.registry != nil {
		if err := b.registry.RequireRuntime(model.DataSourceTypePostgres, p.CredentialsJSON); err != nil {
			return unavailableConnectorResponse(err), false
		}
	}
	authority.Config = p.ConfigJSON
	authority.RequestID, authority.ClaimToken = r.ID, r.ClaimToken
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
		return b.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, db postgres.DBTX) error {
			allowed, err := requestrepo.New().CheckPostgresCapturePreview(ctx, db, authority)
			if err != nil || !allowed {
				return errPreview
			}
			return nil
		})
	})
	id := connector.RuntimeIdentity{
		OrganizationSlug: p.OrganizationSlug, DataSourceSlug: p.DataSourceSlug,
		DataSourceType: model.DataSourceTypePostgres,
		ConfigVersion:  p.ConfigVersion, CredentialVersion: p.CredentialVersion,
	}
	source, err := b.runtimePool.PreviewPostgresCapture(ctx, id, p.ConfigJSON, p.CredentialsJSON, p.Setup, p.Limits)
	if err != nil || !p.matches(&source) || providercall.CheckDispatch(ctx) != nil {
		return encryptedResponse{ErrorCode: errorCodeQueryFailed}, false
	}
	return encryptedResponse{PostgresPreview: &source}, true
}
