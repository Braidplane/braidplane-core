package queriessvc

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

// ResolveFTPArtifactWrite loads the same scoped configuration, credentials and
// execution limits as a captured query without dispatching a connector.
func (s *service) ResolveFTPArtifactWrite(ctx context.Context, org, source slug.Slug, pin contractplan.OperationContent) (ConnectorExecutionRequest, error) {
	return s.resolveFTPArtifactOperation(ctx, org, source, pin, true)
}

// ResolveFTPArtifactRead prepares the pinned saved read without provider I/O.
func (s *service) ResolveFTPArtifactRead(ctx context.Context, org, source slug.Slug, pin contractplan.OperationContent) (ConnectorExecutionRequest, error) {
	return s.resolveFTPArtifactOperation(ctx, org, source, pin, false)
}

func (s *service) resolveFTPArtifactOperation(ctx context.Context, org, source slug.Slug, pin contractplan.OperationContent, write bool) (ConnectorExecutionRequest, error) {
	if pin.ResourceScope != nil || len(pin.Parameters) != 0 {
		return ConnectorExecutionRequest{}, deploymentplan.ErrInvalid
	}
	statement, err := ExtractQueryStatement(pin.Data)
	if err != nil {
		return ConnectorExecutionRequest{}, deploymentplan.ErrInvalid.With(err)
	}
	ds, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
	if err != nil || ds == nil || ds.Type != model.DataSourceTypeFTP || !ds.IsActive || ds.ReadOnly ||
		ds.Credential == nil || ds.Credential.Kind != credentialssvc.CredentialKindStaticSecret ||
		ds.Credential.Status != credentialssvc.CredentialStatusActive {
		return ConnectorExecutionRequest{}, deploymentplan.ErrInvalid.With(err)
	}
	digest, err := deploymentplan.DispatchConfig(ctx, org, source)
	if err != nil || digest == "" {
		return ConnectorExecutionRequest{}, deploymentplan.ErrInvalid.With(err)
	}
	queued := queuedConnectorSource(ctx, ds)
	var expectedCredential string
	if authorization.HasQueuedPublication(ctx) {
		if queued == nil || write && !authorization.IsQueuedFTPArtifactProducer(ctx) || !write && queued.CompletionClaim == nil {
			return ConnectorExecutionRequest{}, authorization.ErrQueuedAuthorityLost
		}
		expectedCredential = credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt)
	}
	config, credentials, configVersion, credentialVersion, reference, err := s.resolveExecutionPayload(ctx, org, source, ds, expectedCredential)
	if err != nil {
		return ConnectorExecutionRequest{}, err
	}
	actual, err := connector.PublicConfigDigest(ds.Type, config)
	if err != nil || actual != digest {
		return ConnectorExecutionRequest{}, deploymentplan.ErrInvalid.With(err)
	}
	if err := deploymentplan.Admit(ctx, source, reference); err != nil {
		return ConnectorExecutionRequest{}, err
	}
	prepared := &preparedExecution{statementJSON: statement, rowLimit: parseRowLimit(pin.Data), timeoutSeconds: parseTimeoutSeconds(pin.Data)}
	limits := s.effectiveConnectorLimits(prepared)
	timeout, _ := s.effectiveTimeout(prepared)
	if limits.ConnectorTimeout <= 0 || timeout < limits.ConnectorTimeout {
		limits.ConnectorTimeout = timeout
	}
	return ConnectorExecutionRequest{
		SinkExecution: write, OrganizationSlug: org, DataSourceSlug: source, DataSourceType: ds.Type,
		PinnedConfigDigest: digest, ConfigJSON: config, CredentialsJSON: credentials, StatementJSON: statement,
		ConfigVersion: configVersion, CredentialVersion: credentialVersion, CredentialReference: reference, Limits: limits,
		ConcurrencyLimit: s.limits.ConnectorConcurrencyPerDataSource, ConcurrencyQueueLimit: s.limits.ConnectorConcurrencyMaxQueued,
		ConcurrencyQueueTimeout: s.limits.ConnectorConcurrencyQueueTimeout,
		QueuedSource:            queued,
	}, nil
}

// DecodeFTPArtifactOperation validates a pinned saved operation for the FTP handoff.
func DecodeFTPArtifactOperation(pin *contractplan.OperationContent, write bool) (remotefile.Statement, error) {
	if pin == nil || pin.ResourceScope != nil || len(pin.Parameters) != 0 {
		return remotefile.Statement{}, deploymentplan.ErrInvalid
	}
	raw, err := ExtractQueryStatement(pin.Data)
	if err != nil {
		return remotefile.Statement{}, deploymentplan.ErrInvalid.With(err)
	}
	stmt, err := remotefile.DecodeStatement(raw)
	if err != nil || stmt.Format != filedata.QueryFormatCSV || stmt.Overwrite != nil || stmt.ContentSet ||
		strings.ContainsAny(stmt.Path, "/\\{}") || stmt.Path == ".csv" || !strings.HasSuffix(stmt.Path, ".csv") {
		return remotefile.Statement{}, deploymentplan.ErrInvalid.With(err)
	}
	wanted := remotefile.OperationRead
	if write {
		wanted = remotefile.OperationWrite
	}
	if remotefile.OperationOrDefault(stmt.Operation) != wanted || (write && stmt.Operation != wanted) {
		return remotefile.Statement{}, deploymentplan.ErrInvalid
	}
	return stmt, nil
}

// MatchFTPArtifactCSVDialects compares the pinned operations using the same decoder as the executor.
func MatchFTPArtifactCSVDialects(writerContent, readerContent json.RawMessage) bool {
	var writePin, readPin contractplan.OperationContent
	if json.Unmarshal(writerContent, &writePin) != nil || json.Unmarshal(readerContent, &readPin) != nil {
		return false
	}
	writer, writeErr := DecodeFTPArtifactOperation(&writePin, true)
	reader, readErr := DecodeFTPArtifactOperation(&readPin, false)
	if writeErr != nil || readErr != nil {
		return false
	}
	return SameFTPArtifactCSVDialect(writer, reader)
}

// SameFTPArtifactCSVDialect compares the effective delimiter and header of decoded operations.
func SameFTPArtifactCSVDialect(writer, reader remotefile.Statement) bool {
	writeDelimiter, writeHeader := ftp.ArtifactCSVDialect(writer.Delimiter, writer.HasHeader)
	readDelimiter, readHeader := ftp.ArtifactCSVDialect(reader.Delimiter, reader.HasHeader)
	return writeDelimiter == readDelimiter && writeHeader == readHeader
}
