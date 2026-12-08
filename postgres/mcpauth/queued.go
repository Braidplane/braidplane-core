package mcpauth

import (
	"context"

	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type QueuedAuthorization struct {
	JobID, GrantID                        int64
	CredentialHash, Issuer, Audience      string
	PrincipalID, OrganizationID, TargetID string
	ProjectID, EnvironmentID              string
	AdditionalTargetsDigest               string
	OperationScopeKey, RequestDigest      string
}

// LockTenantGrantUse serializes the final write with mutations of its originating authorization.
func LockTenantGrantUse(ctx context.Context, tx postgres.DBTX, binding QueuedAuthorization) error {
	_, err := dbgen.New(tx).LockMCPTenantGrantUse(ctx, dbgen.LockMCPTenantGrantUseParams{
		GrantID: binding.GrantID, Issuer: binding.Issuer, Audience: binding.Audience,
		CredentialHash: binding.CredentialHash,
	})
	return mapError(err)
}

func SaveQueuedAuthorization(ctx context.Context, tx postgres.DBTX, binding QueuedAuthorization) error {
	count, err := dbgen.New(tx).SaveQueuedDelegatedAuthorization(ctx, dbgen.SaveQueuedDelegatedAuthorizationParams{
		JobID: binding.JobID, GrantID: binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, TargetID: binding.TargetID,
		ProjectID: binding.ProjectID, EnvironmentID: binding.EnvironmentID,
		AdditionalTargetsDigest: binding.AdditionalTargetsDigest,
		OperationScopeKey:       binding.OperationScopeKey, RequestDigest: binding.RequestDigest,
	})
	if err == nil && count == 0 {
		return ErrNotFound
	}
	return mapError(err)
}

func SaveFreshQueuedAuthorizations(ctx context.Context, tx postgres.DBTX, binding QueuedAuthorization, jobIDs []int64, requests []byte) (int64, error) {
	count, err := dbgen.New(tx).SaveFreshQueuedDelegatedAuthorizations(ctx, dbgen.SaveFreshQueuedDelegatedAuthorizationsParams{
		JobIds: jobIDs, Requests: requests,
		GrantID: binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, TargetID: binding.TargetID,
		ProjectID: binding.ProjectID, EnvironmentID: binding.EnvironmentID,
		OperationScopeKey: binding.OperationScopeKey,
	})
	return count, mapError(err)
}

func FindQueuedAuthorization(ctx context.Context, db postgres.DBTX, jobID int64) (QueuedAuthorization, error) {
	binding, err := dbgen.New(db).FindQueuedDelegatedAuthorization(ctx, jobID)
	return QueuedAuthorization{
		JobID: binding.JobID, GrantID: binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, TargetID: binding.TargetID,
		ProjectID: binding.ProjectID, EnvironmentID: binding.EnvironmentID,
		AdditionalTargetsDigest: binding.AdditionalTargetsDigest,
		OperationScopeKey:       binding.OperationScopeKey, RequestDigest: binding.RequestDigest,
	}, mapError(err)
}

func NormalizeQueuedRequest(ctx context.Context, db postgres.DBTX, raw []byte) (string, error) {
	value, err := dbgen.New(db).NormalizeQueuedDelegatedRequest(ctx, raw)
	return value, mapError(err)
}
