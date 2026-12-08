package executionbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

const (
	kindDelegatedPipelineConnector     = "delegated_pipeline_connector"
	kindDelegatedPipelineGitHubRead    = "delegated_pipeline_github_read"
	kindDelegatedPipelineGitLabRead    = "delegated_pipeline_gitlab_read"
	kindDelegatedPipelineBigQuery      = "delegated_pipeline_bigquery"
	kindDelegatedPipelineS3Preparation = "delegated_pipeline_s3_preparation"
)

func isPipelineConnectorRequest(kind string) bool {
	return isPipelineQueryRequest(kind) || kind == kindDelegatedPipelineS3Preparation
}

func isPipelineQueryRequest(kind string) bool {
	return kind == kindDelegatedPipelineConnector || kind == kindDelegatedPipelineGitHubRead || kind == kindDelegatedPipelineGitLabRead || kind == kindDelegatedPipelineBigQuery
}

func queuedPipelineConnectorKind(dsType model.DataSourceType) string {
	switch dsType {
	case model.DataSourceTypeGithub:
		return kindDelegatedPipelineGitHubRead
	case model.DataSourceTypeGitlab:
		return kindDelegatedPipelineGitLabRead
	case model.DataSourceTypeBigQuery:
		return kindDelegatedPipelineBigQuery
	default:
		return kindDelegatedPipelineConnector
	}
}

func isS3PreparationRequest(kind string) bool {
	return kind == kindPrepareS3Write || kind == kindDelegatedPipelineS3Preparation
}

func pipelineConnectorTarget(payload queriessvc.ConnectorExecutionRequest) (requestrepo.PipelineConnectorTarget, error) {
	var target requestrepo.PipelineConnectorTarget
	if payload.QueuedSource == nil || payload.QueuedSource.JobID <= 0 || payload.DelegatedQuery != nil ||
		(payload.QueuedSource.StandingSchedule && payload.QueuedSource.WebhookReplay) {
		return target, authorization.ErrQueuedAuthorityLost
	}
	github, gitlab := payload.QueuedSource.GitHub, payload.QueuedSource.GitLab
	switch payload.DataSourceType {
	case model.DataSourceTypeBigQuery:
		if !payload.ValidQueuedBigQuery() {
			return target, authorization.ErrQueuedAuthorityLost
		}
	case model.DataSourceTypeGithub, model.DataSourceTypeGitlab:
		if !payload.ValidQueuedManagedGitRead() || payload.QueuedSource.BigQueryAccountID != "" {
			return target, authorization.ErrQueuedAuthorityLost
		}
	default:
		if github != nil || gitlab != nil || payload.QueuedSource.BigQueryAccountID != "" {
			return target, authorization.ErrQueuedAuthorityLost
		}
	}
	if (github != nil && (github.Binding.InstallationID <= 0 || github.Binding.AccountID <= 0 || !github.Token.ExpiresAt.After(time.Now()))) ||
		(gitlab != nil && gitlab.AccountID == "") {
		return target, authorization.ErrQueuedAuthorityLost
	}
	reference, revision, ok := strings.Cut(payload.CredentialReference, "/")
	credential, slugErr := slug.New(reference)
	at, timeErr := time.Parse(time.RFC3339Nano, revision)
	if !ok || slugErr != nil || timeErr != nil {
		return target, authorization.ErrQueuedAuthorityLost
	}
	digest := payload.QueuedSource.SavedConfigDigest
	actual := sha256.Sum256(payload.ConfigJSON)
	if hex.EncodeToString(actual[:]) != digest {
		return target, authorization.ErrQueuedAuthorityLost
	}
	target = requestrepo.PipelineConnectorTarget{
		JobID: payload.QueuedSource.JobID, StandingSchedule: payload.QueuedSource.StandingSchedule,
		Source: payload.DataSourceSlug, Type: payload.DataSourceType, ConfigDigest: digest,
		ConnectionRevision: payload.QueuedSource.ConnectionRevision, Credential: credential, CredentialRevision: at, ReadOnly: payload.Limits.ReadOnly,
		BigQueryAccountID: payload.QueuedSource.BigQueryAccountID,
	}
	if claim := payload.QueuedSource.CompletionClaim; claim != nil {
		if !target.StandingSchedule || claim.Attempt <= 0 || claim.AttemptedAt.IsZero() {
			return requestrepo.PipelineConnectorTarget{}, authorization.ErrQueuedAuthorityLost
		}
		target.CompletionAttempt, target.CompletionAttemptedAt = claim.Attempt, claim.AttemptedAt
	}
	if github != nil {
		target.GitHub = github.Binding
		target.GitHubTokenExpiresAt = github.Token.ExpiresAt
	}
	if gitlab != nil {
		target.GitLabAccountID = gitlab.AccountID
	}
	return target, nil
}

func (b *Broker) bindPipelineConnector(ctx context.Context, tx postgres.DBTX, id uuid.UUID, payload queriessvc.ConnectorExecutionRequest) error {
	target, err := pipelineConnectorTarget(payload)
	if err != nil {
		return err
	}
	bound, err := b.repo.BindDelegatedPipelineConnector(ctx, tx, id, target)
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkPipelineConnector(ctx context.Context, id, claim uuid.UUID, target requestrepo.PipelineConnectorTarget, webhookReplay bool) error {
	operation := "executePipeline"
	if webhookReplay {
		operation = "replayPipelineWebhookDelivery"
	}
	userScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	machineScope := authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation)
	if target.StandingSchedule {
		userScope, machineScope = "standing", "standing"
	}
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (requestrepo.PipelineConnectorAuthorization, error) {
		return b.repo.ClaimedPipelineConnectorAuthorization(ctx, db, id, claim, target, userScope, machineScope)
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, facts.Pipeline)
	if err != nil {
		return err
	}
	if !allowed {
		return authorization.ErrQueuedAuthorityLost
	}
	if target.StandingSchedule {
		related, action, operation := facts.StandingUpdate, model.Update, "updatePipelineTrigger"
		if facts.StandingCreate.Valid {
			related, action, operation = facts.StandingCreate, model.Create, "createPipelineTrigger"
		}
		if facts.StandingCompletion.Valid {
			related = facts.StandingCompletion
			if strings.HasPrefix(related.TargetID, "project_environments:") {
				action, operation = model.Create, "createPipelineTrigger"
				allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelineTriggers, related)
				if err != nil {
					return err
				}
				if !allowed {
					return authorization.ErrQueuedAuthorityLost
				}
			}
		}
		source := authorization.SourceDelegatedUser
		if strings.HasPrefix(facts.Pipeline.PrincipalID, "api_key:") {
			source = authorization.SourceDelegatedMachine
		}
		standingScope := facts.StandingScope == authorization.DelegationScopeKey(source, operation)
		artifactScope := facts.StandingCompletion.Valid &&
			facts.StandingScope == authorization.StandingArtifactTriggerScopeKey(source, operation)
		reviewedPinScope := facts.StandingUpdate.Valid && !facts.StandingCompletion.Valid &&
			facts.StandingScope == authorization.StandingReviewedTriggerPinScopeKey(source, operation)
		if facts.StandingScope == "" || !standingScope && !artifactScope && !reviewedPinScope {
			return authorization.ErrQueuedAuthorityLost
		}
		allowed, err := authorization.CanWithResolvedFacts(ctx, action, model.ResourcePipelineTriggers, related)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
		if facts.StandingCompletion.Valid {
			for _, read := range []model.AuthorizationFacts{facts.StandingCompletionUpstream, facts.StandingCompletionDownstream} {
				allowed, err := authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourcePipelines, read)
				if err != nil {
					return err
				}
				if !allowed {
					return authorization.ErrQueuedAuthorityLost
				}
			}
		}
	}
	if webhookReplay {
		allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelineTriggers, facts.Delivery)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
	}
	return nil
}
