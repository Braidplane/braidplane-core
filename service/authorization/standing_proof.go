package authorization

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

func standingProofMappingOwner(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) (dbgen.SaveStandingProofMappingAuthorityParams, error) {
	input := QueuedActorInput(Input{
		Operation: OperationEnableDataSourceProof, OrgSlug: &org, Resource: model.ResourceDataSources, Action: model.Update,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
	}, DelegatedActor(ctx))
	binding, err := DelegatedProviderBinding(ctx, tx, input)
	if err != nil {
		return dbgen.SaveStandingProofMappingAuthorityParams{}, err
	}
	if err := mcpauth.LockTenantGrantUse(ctx, tx, binding); err != nil {
		if xerror.Is(err, mcpauth.ErrNotFound) {
			return dbgen.SaveStandingProofMappingAuthorityParams{}, ErrQueuedAuthorityLost.With(err)
		}
		return dbgen.SaveStandingProofMappingAuthorityParams{}, err
	}
	params := dbgen.SaveStandingProofMappingAuthorityParams{
		OrgSlug: org, DataSourceSlug: source,
		Issuer: binding.Issuer, Audience: binding.Audience,
		PrincipalID: binding.PrincipalID, OperationScopeKey: binding.OperationScopeKey,
	}
	if input.Source == SourceDelegatedUser {
		params.UserGrantID = pgtype.Int8{Int64: binding.GrantID, Valid: true}
	} else {
		machine, err := mcpauth.AuthenticateMachineAccessToken(ctx, tx, mcpauth.Issuance{Issuer: binding.Issuer, Audience: binding.Audience}, org, binding.CredentialHash)
		if xerror.Is(err, mcpauth.ErrNotFound) || (err == nil && (machine.GrantID != binding.GrantID || machine.ClientID == "")) {
			return dbgen.SaveStandingProofMappingAuthorityParams{}, ErrQueuedAuthorityLost
		}
		if err != nil {
			return dbgen.SaveStandingProofMappingAuthorityParams{}, err
		}
		params.MachineClientID = pgtype.Text{String: machine.ClientID, Valid: true}
	}
	return params, nil
}

// SameStandingProofMappings returns existing mappings only when each has the current originating grant or registration.
func SameStandingProofMappings(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) ([]int64, error) {
	owner, err := standingProofMappingOwner(ctx, tx, org, source)
	if err != nil {
		return nil, err
	}
	mappings, err := dbgen.New(tx).FindSameStandingProofMappings(ctx, dbgen.FindSameStandingProofMappingsParams{
		OrgSlug: org, DataSourceSlug: source, Issuer: owner.Issuer, Audience: owner.Audience, PrincipalID: owner.PrincipalID,
		OperationScopeKey: owner.OperationScopeKey, UserGrantID: owner.UserGrantID, MachineClientID: owner.MachineClientID,
	})
	if err != nil {
		return nil, xerror.Unexpected().Detail("find retained Proof mappings").With(err)
	}
	var ids []int64
	for _, mapping := range mappings {
		if !mapping.SameOrigin {
			return nil, nil
		}
		ids = append(ids, mapping.MappingID)
	}
	return ids, nil
}

// SaveStandingProofMapping binds an immutable mapping to its configuring grant or registration.
func SaveStandingProofMapping(ctx context.Context, tx postgres.DBTX, org, source slug.Slug, mappingID int64) error {
	params, err := standingProofMappingOwner(ctx, tx, org, source)
	if err != nil {
		return err
	}
	params.MappingID = mappingID
	count, err := dbgen.New(tx).SaveStandingProofMappingAuthority(ctx, params)
	if err != nil {
		return xerror.Unexpected().Detail("save Proof mapping authority").With(err)
	}
	if count != 1 {
		return ErrQueuedDelegationDenied
	}
	return nil
}

// CheckStandingProofPublicationConsent rechecks the separate live provider scope while saving Proof settings.
func CheckStandingProofPublicationConsent(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) error {
	if !DelegatedOperationInScope(ctx, OperationPublishStandingProofChecks) {
		return ErrQueuedDelegationDenied
	}
	input := QueuedActorInput(Input{
		Operation: OperationEnableDataSourceProof, OrgSlug: &org, Resource: model.ResourceDataSources, Action: model.Update,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
	}, DelegatedActor(ctx))
	binding, err := DelegatedProviderBinding(ctx, tx, input)
	if err != nil {
		return err
	}
	if err := mcpauth.LockTenantGrantUse(ctx, tx, binding); err != nil {
		if xerror.Is(err, mcpauth.ErrNotFound) {
			return ErrQueuedAuthorityLost.With(err)
		}
		return err
	}
	input.Operation = OperationPublishStandingProofChecks
	return checkQueuedCredential(ctx, tx, binding, input)
}

// LockStandingProofMapping holds the source and originating authority through a Proof transaction.
func LockStandingProofMapping(ctx context.Context, tx postgres.DBTX, org, source slug.Slug, mappingID int64) error {
	queries := dbgen.New(tx)
	if _, err := queries.LockStandingProofMappingTarget(ctx, dbgen.LockStandingProofMappingTargetParams{OrgSlug: org, SourceSlug: source, MappingID: mappingID}); err != nil {
		if xerror.Is(err, pgx.ErrNoRows) {
			return ErrQueuedAuthorityLost
		}
		return xerror.Unexpected().Detail("lock retained Proof source and environment").With(err)
	}
	if _, err := queries.LockStandingProofMappingOrigin(ctx, dbgen.LockStandingProofMappingOriginParams{OrgSlug: org, SourceSlug: source, MappingID: mappingID}); err != nil {
		if xerror.Is(err, pgx.ErrNoRows) {
			return ErrQueuedAuthorityLost
		}
		return xerror.Unexpected().Detail("lock retained Proof origin").With(err)
	}
	_, err := CheckStandingProofMapping(ctx, tx, org, mappingID)
	return err
}

// CheckStandingProofMapping rechecks the origin and live OPA authorization for one eligible mapping.
func CheckStandingProofMapping(ctx context.Context, tx postgres.DBTX, org slug.Slug, mappingID int64) (DelegatedPrincipal, error) {
	return checkStandingProofMapping(ctx, tx, org, mappingID, false)
}

// CheckStandingProofPublication also requires live check publishing consent and source enablement.
func CheckStandingProofPublication(ctx context.Context, tx postgres.DBTX, org slug.Slug, mappingID int64) (DelegatedPrincipal, error) {
	return checkStandingProofMapping(ctx, tx, org, mappingID, true)
}

func checkStandingProofMapping(ctx context.Context, tx postgres.DBTX, org slug.Slug, mappingID int64, publish bool) (DelegatedPrincipal, error) {
	origin, err := dbgen.New(tx).FindStandingProofMappingAuthority(ctx, dbgen.FindStandingProofMappingAuthorityParams{OrgSlug: org, MappingID: mappingID})
	if xerror.Is(err, pgx.ErrNoRows) {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	if err != nil {
		return DelegatedPrincipal{}, xerror.Unexpected().Detail("find Proof mapping authority").With(err)
	}
	principal := DelegatedPrincipal{Organization: org, User: slug.Slug(origin.UserSlug), APIKey: slug.Slug(origin.ApiKeySlug), PrincipalID: origin.PrincipalID}
	if scope := DelegationScopeKey(principal.Source(), OperationEnableDataSourceProof); scope == "" || scope != origin.OperationScopeKey {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	if publish {
		scope := DelegationScopeKey(principal.Source(), OperationPublishStandingProofChecks)
		if !origin.ProofChecksEnabled || scope == "" || !slices.Contains(origin.OperationScopeKeys, scope) {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
	}
	dataSource := model.AuthorizationTarget{Kind: "datasources", Slug: origin.DataSourceSlug}
	checks := []Input{
		{Resource: model.ResourceDataSources, Action: model.Update, Target: dataSource, ExpectedTargetID: fmt.Sprintf("datasources:%d", origin.DataSourceID)},
		{Resource: model.ResourceDataSources, Action: model.Read, Target: dataSource, ExpectedTargetID: fmt.Sprintf("datasources:%d", origin.DataSourceID)},
		{Resource: model.ResourcePipelines, Action: model.Update},
		{Resource: model.ResourcePipelines, Action: model.Read},
		{
			Resource: model.ResourceProjects, Action: model.Read,
			Target: model.AuthorizationTarget{Kind: "projects", Slug: origin.ProjectSlug}, ExpectedTargetID: fmt.Sprintf("projects:%d", origin.ProjectID),
		},
		{
			Resource: model.ResourceEnvironments, Action: model.Read,
			Target:           model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: origin.ProjectSlug, EnvironmentSlug: origin.EnvironmentSlug},
			ExpectedTargetID: fmt.Sprintf("project_environments:%d", origin.ProjectEnvironmentID),
		},
	}
	for _, input := range checks {
		input.Operation, input.OrgSlug, input.Source = OperationEnableDataSourceProof, &org, principal.Source()
		input.UserSlug, input.APIKeySlug = principal.User, principal.APIKey
		facts, err := authstore.Resolve(ctx, tx, org, principal.User, principal.APIKey, input.Target)
		if err != nil {
			return DelegatedPrincipal{}, err
		}
		if !facts.Valid || facts.PrincipalID != principal.PrincipalID || !permitsOperation(input, facts) {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		allowed, err := evaluateTenant(ctx, input, facts)
		if err != nil {
			return DelegatedPrincipal{}, err
		}
		if !allowed {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
	}
	return principal, nil
}
