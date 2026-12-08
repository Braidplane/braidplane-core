package authorization

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

var ErrQueuedDelegationDenied = xerror.New(
	xerror.KindForbidden, "QUEUED_DELEGATION_DENIED", "The initiating authorization is unavailable for this queued operation",
)

// ErrQueuedAuthorityLost identifies a bound request that can safely record a
// terminal authorization refusal on its own resource.
var ErrQueuedAuthorityLost = xerror.New(
	xerror.KindForbidden, "QUEUED_AUTHORITY_LOST", "The initiating authorization expired, changed, or was revoked",
)

type (
	delegatedCredentialKey     struct{}
	queuedJobIDKey             struct{}
	queuedJobQueueKey          struct{}
	standingCompletionClaimKey struct{}
	queuedPublicationKey       struct{}
	gitLabProposalVersionKey   struct{}
)

func WithGitLabProposalVersion(ctx context.Context, version string) context.Context {
	return context.WithValue(ctx, gitLabProposalVersionKey{}, version)
}

// MatchesProposalAuthority permits only the revision issued by this operation's guarded renewal.
func MatchesProposalAuthority(ctx context.Context, saved, queued model.PipelineProposalAuthorityPayload) bool {
	if queued.AuthoritySource == model.PipelineProposalAuthoritySourceGitLabOAuth {
		if version, ok := ctx.Value(gitLabProposalVersionKey{}).(string); ok {
			slug, revision, valid := strings.Cut(version, "/")
			if !valid || slug != queued.GitCredentialSlug || revision == "" {
				return false
			}
			queued.GitCredentialRevision = revision
		}
	}
	return saved == queued
}

type QueuedPublication struct {
	FTPArtifactProducer bool
	JobID               int64
	Input               Input
	Request             any
	Additional          []Input
	Verify              func(context.Context, postgres.DBTX) error
}

type standingCompletionPublication struct {
	jobID  int64
	verify func(context.Context, postgres.DBTX) error
}

// WithStandingCompletionPublication guards writes by the claimed completion job and its live origin.
func WithStandingCompletionPublication(ctx context.Context, jobID int64, verify func(context.Context, postgres.DBTX) error) context.Context {
	return context.WithValue(ctx, queuedPublicationKey{}, standingCompletionPublication{jobID: jobID, verify: verify})
}

func WithQueuedJobID(ctx context.Context, jobID int64) context.Context {
	return context.WithValue(ctx, queuedJobIDKey{}, jobID)
}

func QueuedJobID(ctx context.Context) int64 {
	id, _ := ctx.Value(queuedJobIDKey{}).(int64)
	return id
}

func WithQueuedJobQueue(ctx context.Context, queue string) context.Context {
	return context.WithValue(ctx, queuedJobQueueKey{}, queue)
}

func QueuedJobQueue(ctx context.Context) string {
	queue, _ := ctx.Value(queuedJobQueueKey{}).(string)
	return queue
}

// StandingCompletionClaim identifies one delivery of a River job. A snoozed
// job can reuse the attempt number, so the timestamp is part of the identity.
type StandingCompletionClaim struct {
	Attempt     int32     `json:"attempt"`
	AttemptedAt time.Time `json:"attempted_at"`
}

func WithStandingCompletionClaim(ctx context.Context, claim StandingCompletionClaim) context.Context {
	return context.WithValue(ctx, standingCompletionClaimKey{}, claim)
}

func StandingCompletionClaimFromContext(ctx context.Context) (StandingCompletionClaim, bool) {
	claim, ok := ctx.Value(standingCompletionClaimKey{}).(StandingCompletionClaim)
	return claim, ok && claim.Attempt > 0 && !claim.AttemptedAt.IsZero()
}

// WithQueuedPublication carries the bound request to its runtime result stores.
func WithQueuedPublication(ctx context.Context, publication QueuedPublication) context.Context {
	return context.WithValue(ctx, queuedPublicationKey{}, publication)
}

// IsQueuedFTPArtifactProducer identifies a producer on the separately authorized manual run path.
func IsQueuedFTPArtifactProducer(ctx context.Context) bool {
	publication, ok := ctx.Value(queuedPublicationKey{}).(QueuedPublication)
	return ok && publication.FTPArtifactProducer && publication.JobID > 0 && publication.Input.Operation == "executePipeline"
}

// HasQueuedPublication identifies runtime work bound to an original delegated job.
func HasQueuedPublication(ctx context.Context) bool {
	switch ctx.Value(queuedPublicationKey{}).(type) {
	case QueuedPublication, standingSchedulePublication, standingWebhookPublication, standingCompletionPublication:
		return true
	default:
		return false
	}
}

// CheckpointBeforeRunCompletion reports whether closing the run releases its worker's checkpoint authority.
func CheckpointBeforeRunCompletion(ctx context.Context) bool {
	switch ctx.Value(queuedPublicationKey{}).(type) {
	case standingSchedulePublication, standingCompletionPublication:
		return true
	default:
		return false
	}
}

// QueuedPublicationJob returns the original job for the given operation.
func QueuedPublicationJob(ctx context.Context, operation string) int64 {
	publication, ok := ctx.Value(queuedPublicationKey{}).(QueuedPublication)
	if !ok || publication.Input.Operation != operation {
		return 0
	}
	return publication.JobID
}

func QueuedConnectorJob(ctx context.Context) (jobID int64, webhookReplay, standingSchedule bool) {
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingSchedulePublication); ok {
		return standing.jobID, false, true
	}
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingWebhookPublication); ok {
		if standing.target.FinalizeOnly {
			return 0, false, false
		}
		return standing.jobID, false, true
	}
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingCompletionPublication); ok {
		return standing.jobID, false, true
	}
	if id := QueuedPublicationJob(ctx, "replayPipelineWebhookDelivery"); id > 0 {
		return id, true, false
	}
	return QueuedPublicationJob(ctx, "executePipeline"), false, false
}

func RunQueuedPublication(ctx context.Context, txm postgres.TransactionManager, write func(context.Context, postgres.DBTX) error) error {
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingCompletionPublication); ok {
		return txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			if standing.jobID <= 0 || standing.verify == nil {
				return ErrQueuedDelegationDenied
			}
			if err := standing.verify(ctx, tx); err != nil {
				return err
			}
			return write(ctx, tx)
		})
	}
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingWebhookPublication); ok {
		return txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			principal, err := CheckStandingWebhookRun(ctx, tx, standing.target, standing.jobID)
			if err != nil {
				return err
			}
			actor := principal.EventActor()
			if ptr.Value(actor.Slug) == "" || actor.Type != standing.actor.Type || ptr.Value(actor.Slug) != ptr.Value(standing.actor.Slug) {
				return ErrQueuedDelegationDenied
			}
			return write(ctx, tx)
		})
	}
	if standing, ok := ctx.Value(queuedPublicationKey{}).(standingSchedulePublication); ok {
		return txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			var principal DelegatedPrincipal
			var err error
			if standing.attempt == "" {
				principal, err = CheckStandingScheduleRun(ctx, tx, standing.target, standing.run, standing.jobID)
			} else {
				principal, _, err = CheckStandingScheduleRetry(ctx, tx, standing.target, standing.attempt, standing.run, standing.jobID)
			}
			if err != nil {
				return err
			}
			actor := principal.EventActor()
			if ptr.Value(actor.Slug) == "" || actor.Type != standing.actor.Type || ptr.Value(actor.Slug) != ptr.Value(standing.actor.Slug) {
				return ErrQueuedDelegationDenied
			}
			return write(ctx, tx)
		})
	}
	publication, ok := ctx.Value(queuedPublicationKey{}).(QueuedPublication)
	if !ok {
		return txm.RunInTx(ctx, write)
	}
	return RunQueuedOperation(ctx, txm, publication.JobID, true, publication.Input, publication.Request, func(ctx context.Context) error {
		return txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			if publication.Verify != nil {
				if err := publication.Verify(ctx, tx); err != nil {
					return err
				}
			}
			return write(ctx, tx)
		})
	}, publication.Additional...)
}

// DelegatedActor returns the authenticated actor for a job admitted by the OAuth adapter.
func DelegatedActor(ctx context.Context) model.EventActor {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	return identity.principal.EventActor()
}

// WithDelegatedCredential attaches the verified grant and one-way access credential
// hash for durable admission. Only the issuer's token verifier should call it.
func WithDelegatedCredential(ctx context.Context, grantID int64, issuer, audience, hash string) context.Context {
	return context.WithValue(ctx, delegatedCredentialKey{}, mcpauth.QueuedAuthorization{
		GrantID: grantID, Issuer: issuer, Audience: audience, CredentialHash: hash,
	})
}

// QueuedCredentialRevision isolates deduplicated requests from different grants or access credentials.
func QueuedCredentialRevision(ctx context.Context) (string, error) {
	binding, ok := ctx.Value(delegatedCredentialKey{}).(mcpauth.QueuedAuthorization)
	if !ok || binding.GrantID <= 0 {
		return "", ErrQueuedDelegationDenied
	}
	return queuedRequestDigest(binding)
}

// SaveQueuedDelegation saves the authorization beside the job in the enqueue transaction.
func SaveQueuedDelegation(ctx context.Context, tx postgres.DBTX, jobID int64, input Input, request any, additional ...Input) error {
	if jobID <= 0 {
		return ErrQueuedDelegationDenied
	}
	if input.Operation == OperationCleanupDeletedProjectRemoteFiles {
		cleanup, ok := request.(model.ProjectGitCleanupArgs)
		if !ok || !cleanup.Delegated || cleanup.SourceID <= 0 || cleanup.DataSourceSlug == "" ||
			len(additional) != 1 || additional[0] != projectGitCleanupSourceRead(cleanup.DataSourceSlug) {
			return ErrQueuedDelegationDenied
		}
	}
	binding, err := resolveQueuedDelegation(ctx, tx, input)
	if err != nil {
		return err
	}
	binding.AdditionalTargetsDigest, err = queuedTargetsDigest(ctx, tx, input, binding.PrincipalID, additional)
	if err != nil {
		return err
	}
	return saveQueuedDelegationBinding(ctx, tx, binding, jobID, request)
}

func saveQueuedDelegationBinding(ctx context.Context, tx postgres.DBTX, binding mcpauth.QueuedAuthorization, jobID int64, request any) error {
	binding.JobID = jobID
	var err error
	binding.RequestDigest, err = queuedStoredRequestDigest(ctx, tx, request)
	if err != nil {
		return err
	}
	if err := mcpauth.SaveQueuedAuthorization(ctx, tx, binding); !xerror.Is(err, mcpauth.ErrNotFound) {
		return err
	}
	existing, err := mcpauth.FindQueuedAuthorization(ctx, tx, jobID)
	if xerror.Is(err, mcpauth.ErrNotFound) || (err == nil && existing != binding) {
		return ErrQueuedDelegationDenied
	}
	return err
}

// SaveFreshQueuedDelegations binds freshly enqueued jobs sharing one authorization target.
func SaveFreshQueuedDelegations[T any](ctx context.Context, tx postgres.DBTX, jobIDs []int64, input Input, requests []T) error {
	if len(jobIDs) == 0 || len(jobIDs) != len(requests) {
		return ErrQueuedDelegationDenied
	}
	binding, err := resolveQueuedDelegation(ctx, tx, input)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(requests)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	count, err := mcpauth.SaveFreshQueuedAuthorizations(ctx, tx, binding, jobIDs, raw)
	if err == nil && count != int64(len(jobIDs)) {
		return ErrQueuedDelegationDenied
	}
	return err
}

func resolveQueuedDelegation(ctx context.Context, tx postgres.DBTX, input Input) (mcpauth.QueuedAuthorization, error) {
	principal, matches := delegationMatchesInput(ctx, input)
	binding, ok := ctx.Value(delegatedCredentialKey{}).(mcpauth.QueuedAuthorization)
	if !matches || !ok || input.OrgSlug == nil || binding.GrantID <= 0 {
		return mcpauth.QueuedAuthorization{}, ErrQueuedDelegationDenied
	}
	facts, err := authstore.Resolve(ctx, tx, *input.OrgSlug, input.UserSlug, input.APIKeySlug, input.Target)
	if err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	if !facts.Valid || facts.PrincipalID != principal.PrincipalID || facts.TargetID == "" || !permitsOperation(input, facts) {
		return mcpauth.QueuedAuthorization{}, ErrQueuedDelegationDenied
	}
	allowed, err := evaluateTenant(ctx, input, facts)
	if err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	if !allowed {
		return mcpauth.QueuedAuthorization{}, ErrQueuedDelegationDenied
	}
	binding.PrincipalID = facts.PrincipalID
	binding.OrganizationID = facts.OrganizationID
	binding.TargetID = facts.TargetID
	binding.ProjectID = facts.ProjectID
	binding.EnvironmentID = facts.EnvironmentID
	binding.OperationScopeKey = delegatedScopeKeys[input.Source][input.Operation]
	return binding, nil
}

// LockQueuedPublicationOrigin serializes a checked job publication with changes to its grant and role bindings.
func LockQueuedPublicationOrigin(ctx context.Context, tx postgres.DBTX, jobID int64) error {
	binding, err := mcpauth.FindQueuedAuthorization(ctx, tx, jobID)
	if xerror.Is(err, mcpauth.ErrNotFound) {
		return ErrQueuedDelegationDenied
	}
	if err != nil {
		return err
	}
	err = mcpauth.LockTenantGrantUse(ctx, tx, binding)
	if xerror.Is(err, mcpauth.ErrNotFound) {
		return ErrQueuedAuthorityLost.With(err)
	}
	return err
}

// RunQueuedOperation verifies the current authorization in the same snapshot
// used by run. Call it for each attempt and again when saving a result.
func RunQueuedOperation(ctx context.Context, txm postgres.TransactionManager, jobID int64, delegated bool, input Input, request any, run func(context.Context) error, additional ...Input) error {
	if jobID <= 0 {
		if delegated {
			return ErrQueuedDelegationDenied
		}
		return run(context.WithValue(ctx, authorizedQueueParentKey{}, struct{}{}))
	}
	return txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, db postgres.DBTX) error {
		binding, err := mcpauth.FindQueuedAuthorization(ctx, db, jobID)
		if xerror.Is(err, mcpauth.ErrNotFound) {
			if delegated {
				return ErrQueuedDelegationDenied
			}
			return run(context.WithValue(ctx, authorizedQueueParentKey{}, struct{}{}))
		}
		if err != nil {
			return err
		}
		if !delegated {
			return ErrQueuedDelegationDenied
		}
		if err := reauthorizeQueuedOperation(ctx, db, binding, input, request, additional); err != nil {
			return err
		}
		return run(context.WithValue(ctx, authorizedQueueParentKey{}, QueuedChildAuthorization{binding: binding, tx: db}))
	})
}

func reauthorizeQueuedOperation(ctx context.Context, db postgres.DBTX, binding mcpauth.QueuedAuthorization, input Input, request any, additional []Input) error {
	return reauthorizeQueuedOperationWithFacts(ctx, db, binding, input, request, additional, func() (model.AuthorizationFacts, error) {
		return authstore.Resolve(ctx, db, *input.OrgSlug, input.UserSlug, input.APIKeySlug, input.Target)
	})
}

// DeletedProjectCleanupClaim identifies the running attempt that owns the persisted cleanup request.
type DeletedProjectCleanupClaim struct {
	JobID       int64
	Attempt     int32
	AttemptedAt time.Time
}

// CheckQueuedDeletedProjectCleanup rechecks the exact deleted project and its live Git data source.
func CheckQueuedDeletedProjectCleanup(ctx context.Context, db postgres.DBTX, claim DeletedProjectCleanupClaim, input Input, request model.ProjectGitCleanupArgs) error {
	project := input.Target.Slug
	if claim.JobID <= 0 || claim.Attempt <= 0 || claim.AttemptedAt.IsZero() ||
		!request.Delegated || request.SourceID <= 0 || request.DataSourceSlug == "" || project == "" ||
		input.Operation != OperationCleanupDeletedProjectRemoteFiles || input.Action != model.Delete || input.Resource != model.ResourceProjects ||
		input.Target != (model.AuthorizationTarget{Kind: "projects", Slug: project, ProjectSlug: project}) {
		return ErrQueuedDelegationDenied
	}
	binding, err := mcpauth.FindQueuedAuthorization(ctx, db, claim.JobID)
	if xerror.Is(err, mcpauth.ErrNotFound) {
		return ErrQueuedDelegationDenied
	}
	if err != nil {
		return err
	}
	additional := []Input{projectGitCleanupSourceRead(request.DataSourceSlug)}
	return reauthorizeQueuedOperationWithFacts(ctx, db, binding, input, request, additional, func() (model.AuthorizationFacts, error) {
		return authstore.ResolveQueuedDeletedProjectCleanup(ctx, db, claim.JobID, claim.Attempt, claim.AttemptedAt,
			*input.OrgSlug, project, input.UserSlug, input.APIKeySlug, binding.OperationScopeKey)
	})
}

func projectGitCleanupSourceRead(source slug.Slug) Input {
	return Input{Action: model.Read, Resource: model.ResourceDataSources, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source}}
}

func reauthorizeQueuedOperationWithFacts(ctx context.Context, db postgres.DBTX, binding mcpauth.QueuedAuthorization, input Input, request any, additional []Input, resolve func() (model.AuthorizationFacts, error)) error {
	digest, err := queuedStoredRequestDigest(ctx, db, request)
	if err != nil {
		return err
	}
	if binding.RequestDigest != digest {
		return ErrQueuedDelegationDenied
	}
	scopeKey := delegatedScopeKeys[input.Source][input.Operation]
	if input.OrgSlug == nil || *input.OrgSlug == "" || scopeKey == "" || binding.OperationScopeKey != scopeKey {
		return ErrQueuedAuthorityLost
	}
	if err := checkQueuedCredential(ctx, db, binding, input); err != nil {
		return err
	}
	facts, err := resolve()
	if err != nil {
		return err
	}
	input.ExpectedTargetID = binding.TargetID
	if !facts.Valid || facts.PrincipalID != binding.PrincipalID ||
		facts.OrganizationID != binding.OrganizationID || facts.ProjectID != binding.ProjectID ||
		facts.EnvironmentID != binding.EnvironmentID || !permitsOperation(input, facts) {
		return ErrQueuedAuthorityLost
	}
	allowed, err := evaluateTenant(ctx, input, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrQueuedAuthorityLost
	}
	targets, err := queuedTargetsDigest(ctx, db, input, binding.PrincipalID, additional)
	if err != nil {
		return err
	}
	if targets != binding.AdditionalTargetsDigest {
		return ErrQueuedAuthorityLost
	}
	return nil
}

func queuedTargetsDigest(ctx context.Context, db postgres.DBTX, principal Input, principalID string, additional []Input) (string, error) {
	if len(additional) == 0 {
		return "", nil
	}
	type target struct {
		Locator                                                     model.AuthorizationTarget
		Permission, Purpose, Organization, Project, Environment, ID string
	}
	targets := make([]target, 0, len(additional))
	for _, input := range additional {
		input.Source, input.Operation, input.OrgSlug = principal.Source, principal.Operation, principal.OrgSlug
		input.UserSlug, input.APIKeySlug = principal.UserSlug, principal.APIKeySlug
		facts, err := authstore.Resolve(ctx, db, *input.OrgSlug, input.UserSlug, input.APIKeySlug, input.Target)
		if err != nil {
			return "", err
		}
		if !facts.Valid || facts.PrincipalID != principalID || facts.OrganizationID == "" ||
			(facts.TargetID == "" && input.Target != (model.AuthorizationTarget{})) || !permitsOperation(input, facts) {
			return "", ErrQueuedAuthorityLost
		}
		allowed, err := evaluateTenant(ctx, input, facts)
		if err != nil {
			return "", err
		}
		if !allowed {
			return "", ErrQueuedAuthorityLost
		}
		targets = append(targets, target{
			input.Target, input.Resource.String() + ":" + input.Action.String(),
			input.CheckPurpose, facts.OrganizationID, facts.ProjectID, facts.EnvironmentID, facts.TargetID,
		})
	}
	return queuedRequestDigest(targets)
}

// QueuedActorInput supplies the authenticated principal for delegated user or machine jobs.
func QueuedActorInput(input Input, actor model.EventActor) Input {
	actorSlug := ptr.Value(actor.Slug)
	switch actor.Type {
	case model.EventActorTypeUser:
		input.Source, input.UserSlug = SourceDelegatedUser, actorSlug
	case model.EventActorTypeAPIKey:
		input.Source, input.APIKeySlug = SourceDelegatedMachine, actorSlug
	default:
		return input
	}
	return input
}

// CheckQueuedFTPArtifactConsent rechecks the publication scope on the credential retained by an admitted manual run.
func CheckQueuedFTPArtifactConsent(ctx context.Context, db postgres.DBTX, jobID int64, input Input, expectedScope string) error {
	if jobID <= 0 || input.Operation != "executePipeline" || input.OrgSlug == nil ||
		expectedScope == "" || expectedScope != DelegationScopeKey(input.Source, OperationPublishPipelineFTPArtifact) {
		return ErrQueuedAuthorityLost
	}
	binding, err := mcpauth.FindQueuedAuthorization(ctx, db, jobID)
	if xerror.Is(err, mcpauth.ErrNotFound) {
		return ErrQueuedAuthorityLost
	}
	if err != nil {
		return err
	}
	if binding.OperationScopeKey != DelegationScopeKey(input.Source, input.Operation) {
		return ErrQueuedAuthorityLost
	}
	input.Operation = OperationPublishPipelineFTPArtifact
	return checkQueuedCredential(ctx, db, binding, input)
}

func checkQueuedCredential(ctx context.Context, db postgres.DBTX, binding mcpauth.QueuedAuthorization, input Input) error {
	var matches bool
	var err error
	switch input.Source {
	case SourceDelegatedUser:
		var user mcpauth.UserPrincipal
		user, err = mcpauth.AuthenticateAccessToken(ctx, db, binding.Issuer, binding.Audience, binding.CredentialHash)
		matches = user.GrantID == binding.GrantID && user.Organization == *input.OrgSlug && user.User == input.UserSlug &&
			"member:"+strconv.FormatInt(int64(user.MemberID), 10) == binding.PrincipalID && allowsDelegatedOperation(input.Source, input.Operation, user.ScopeKeys)
	case SourceDelegatedMachine:
		var machine mcpauth.MachinePrincipal
		machine, err = mcpauth.AuthenticateMachineAccessToken(ctx, db, mcpauth.Issuance{Issuer: binding.Issuer, Audience: binding.Audience}, *input.OrgSlug, binding.CredentialHash)
		matches = machine.GrantID == binding.GrantID && machine.APIKey == input.APIKeySlug &&
			"api_key:"+strconv.FormatInt(machine.APIKeyID, 10) == binding.PrincipalID && allowsDelegatedOperation(input.Source, input.Operation, machine.ScopeKeys)
	default:
		return ErrQueuedDelegationDenied
	}
	if xerror.Is(err, mcpauth.ErrNotFound) || (err == nil && !matches) {
		return ErrQueuedAuthorityLost
	}
	return err
}

func queuedRequestDigest(request any) (string, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return "", xerror.Unexpected().With(err)
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]), nil
}

func queuedStoredRequestDigest(ctx context.Context, db postgres.DBTX, request any) (string, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return "", xerror.Unexpected().With(err)
	}
	normalized, err := mcpauth.NormalizeQueuedRequest(ctx, db, data)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(digest[:]), nil
}
