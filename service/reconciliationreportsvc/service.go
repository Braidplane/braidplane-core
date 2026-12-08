package reconciliationreportsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/reconciliationreports"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

const (
	ChunkBytes     = 48 * 1024
	accessSequence = -1
)

type Receipt struct {
	ID        uuid.UUID
	SizeBytes int32
	SHA256    string
	ExpiresAt time.Time
}

type Chunk struct {
	Receipt
	Bytes []byte
}

type Service struct {
	txm    postgres.TransactionManager
	policy authorization.Service
	cipher crypto.CredentialCipher
	repo   reconciliationreports.Repository
}

func New(txm postgres.TransactionManager, policy authorization.Service, cipher crypto.CredentialCipher) (*Service, error) {
	if txm == nil || policy == nil || cipher == nil {
		return nil, xerror.Unexpected().Detail("reconciliation report storage, policy and encryption are required")
	}
	return &Service{txm: txm, policy: policy, cipher: cipher}, nil
}

// Retain stores the exact response in the existing reconciliation transaction.
func (s *Service) Retain(ctx context.Context, org, project, source slug.Slug, body []byte) (Receipt, error) {
	size := len(body)
	if size == 0 || size > math.MaxInt32 {
		return Receipt{}, xerror.Unexpected().Detail("invalid reconciliation report size")
	}
	if !postgres.HasTransaction(ctx) || source == "" {
		return Receipt{}, xerror.Unexpected().Detail("invalid reconciliation report capture")
	}
	scope, err := reportScope(ctx, org, project, uuid.New())
	if err != nil {
		return Receipt{}, err
	}
	if err := s.requireProjectAccess(ctx, org, project); err != nil {
		return Receipt{}, err
	}
	target := model.AuthorizationTarget{Kind: "datasources", Slug: source}
	if err := authorization.RequireDelegatedOperation(ctx, org, s.policy, authorization.Input{
		Operation: datasourcessvc.ReconcilePipelinesOperation, Action: model.Read, Resource: model.ResourceDataSources, Target: target,
	}); err != nil {
		return Receipt{}, err
	}
	reads := authorization.CapturedOperationReads(ctx, datasourcessvc.ReconcilePipelinesOperation)
	if !slices.ContainsFunc(reads, func(read authorization.OperationRead) bool {
		return read.Resource == model.ResourceDataSources && read.Target == target && read.ExpectedTargetID != ""
	}) {
		return Receipt{}, xerror.Unexpected().Detail("reconciliation input authorization was not captured")
	}
	access, err := json.Marshal(reads)
	if err != nil {
		return Receipt{}, err
	}
	defer clear(access)
	sealedAccess, err := s.cipher.Seal(encryptionScope(scope, accessSequence), access)
	if err != nil {
		return Receipt{}, err
	}
	encryptedChunks := make([][]byte, 0, (size-1)/ChunkBytes+1)
	var sequence int32
	for plain := range slices.Chunk(body, ChunkBytes) {
		sealed, err := s.cipher.Seal(encryptionScope(scope, sequence), plain)
		if err != nil {
			return Receipt{}, err
		}
		encryptedChunks = append(encryptedChunks, sealed)
		sequence++
	}
	digest := sha256.Sum256(body)
	report := reconciliationreports.Report{EncryptedAccess: sealedAccess, EncryptedChunks: encryptedChunks, SizeBytes: int32(size), SHA256: digest}
	expires, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (time.Time, error) {
		return s.repo.Create(ctx, tx, scope, report)
	})
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{ID: scope.ReportID, SizeBytes: report.SizeBytes, SHA256: hex.EncodeToString(digest[:]), ExpiresAt: expires}, nil
}

func (s *Service) Read(ctx context.Context, org, project slug.Slug, id uuid.UUID, sequence int32) (Chunk, error) {
	if id == uuid.Nil || sequence < 0 {
		return Chunk{}, reconciliationreports.ErrUnavailable
	}
	scope, err := reportScope(ctx, org, project, id)
	if err != nil {
		return Chunk{}, err
	}
	ctx = postgres.WithConsistentSnapshot(ctx)
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (Chunk, error) {
		if err := s.requireProjectAccess(ctx, org, project); err != nil {
			return Chunk{}, err
		}
		chunk, err := s.repo.ReadChunk(ctx, tx, scope, sequence)
		if err != nil {
			return Chunk{}, err
		}
		if err := s.recheckInputs(ctx, scope, chunk.EncryptedAccess); err != nil {
			return Chunk{}, err
		}
		body, err := s.cipher.Open(encryptionScope(scope, sequence), chunk.Ciphertext)
		if err != nil {
			return Chunk{}, err
		}
		remaining := int64(chunk.SizeBytes) - int64(sequence)*ChunkBytes
		if remaining <= 0 || len(body) != int(min(remaining, ChunkBytes)) {
			clear(body)
			return Chunk{}, xerror.Unexpected().Detail("reconciliation report chunk size mismatch")
		}
		return Chunk{Receipt: Receipt{
			ID: id, SizeBytes: chunk.SizeBytes, SHA256: hex.EncodeToString(chunk.SHA256[:]), ExpiresAt: chunk.ExpiresAt,
		}, Bytes: body}, nil
	})
}

func (s *Service) requireProjectAccess(ctx context.Context, org, project slug.Slug) error {
	return authorization.RequireDelegatedOperation(ctx, org, s.policy, authorization.Input{
		Operation: datasourcessvc.ReconcilePipelinesOperation, Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: project},
	})
}

func (s *Service) recheckInputs(ctx context.Context, scope reconciliationreports.Scope, encrypted []byte) error {
	access, err := s.cipher.Open(encryptionScope(scope, accessSequence), encrypted)
	if err != nil {
		return err
	}
	defer clear(access)
	var reads []authorization.OperationRead
	if err := json.Unmarshal(access, &reads); err != nil || len(reads) == 0 {
		return xerror.Unexpected().Detail("invalid stored reconciliation access requirements")
	}
	for _, read := range reads {
		if err := read.Recheck(ctx, scope.Organization, s.policy, datasourcessvc.ReconcilePipelinesOperation); err != nil {
			return err
		}
	}
	return s.txm.RunRead(ctx, func(context.Context, postgres.DBTX) error { return nil })
}

func reportScope(ctx context.Context, org, project slug.Slug, id uuid.UUID) (reconciliationreports.Scope, error) {
	grant, ok := authorization.DelegatedGrantID(ctx, org)
	if !ok || project == "" {
		return reconciliationreports.Scope{}, authorization.ErrDelegatedAuthorizationChanged
	}
	return reconciliationreports.Scope{Organization: org, Project: project, GrantID: grant, ReportID: id}, nil
}

func encryptionScope(scope reconciliationreports.Scope, sequence int32) crypto.CredentialScope {
	return crypto.CredentialScope{
		Tenant: scope.Organization.String(), Resource: fmt.Sprintf("%s/%d/%s/%d", scope.Project, scope.GrantID, scope.ReportID.String(), sequence),
		Purpose: "pipeline-reconciliation-report", SchemaVersion: 1,
	}
}
