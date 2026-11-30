package pipelinetriggersvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func validateArtifactCompletionEndpoints(ctx context.Context, db postgres.DBTX, org, project, env, pipeline slug.Slug, config *model.PipelineTriggerCompletionConfig, policy model.PipelineTriggerVersionPolicy, actor model.EventActor) error {
	if config == nil || config.ArtifactHandoff == nil {
		return nil
	}
	refused := ErrInvalidPipelineTriggerInput.Detail("artifact handoff endpoints or saved read authority do not match")
	if policy.PinnedVersionHash == nil || actor.Slug == nil {
		return refused
	}
	plans, err := dbgen.New(db).LoadArtifactCompletionPlans(ctx, dbgen.LoadArtifactCompletionPlansParams{
		OrgSlug: org, ProjectSlug: project, EnvironmentSlug: env, ProducerSlug: config.UpstreamPipelineSlug.String(),
		ConsumerSlug: pipeline.String(), ConsumerVersion: *policy.PinnedVersionHash,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return refused
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	producer, err := deploymentplan.Read(plans.ProducerPlan, plans.ProducerDigest)
	if err != nil || !producer.Matches(org, project, env, config.UpstreamPipelineSlug) {
		return refused.With(err)
	}
	consumer, err := deploymentplan.Read(plans.ConsumerPlan, plans.ConsumerDigest)
	if err != nil || !consumer.Matches(org, project, env, pipeline) {
		return refused.With(err)
	}
	binding := config.ArtifactHandoff
	producerTarget := artifactEndpoint(producer, binding.UpstreamSinkStepSlug, "sink")
	consumerTarget := artifactEndpoint(consumer, binding.DownstreamQueryStepSlug, "query")
	if producerTarget.DataSource == "" || producerTarget.DataSource != consumerTarget.DataSource ||
		producerTarget.ConfigDigest != consumerTarget.ConfigDigest {
		return refused
	}
	producerOperation, err := ftpArtifactEndpointOperation(producer, producerTarget)
	if err != nil {
		return refused.With(err)
	}
	consumerOperation, err := ftpArtifactEndpointOperation(consumer, consumerTarget)
	if err != nil {
		return refused.With(err)
	}
	// Saved query slugs are unique within the shared data source.
	if producerOperation.Slug == consumerOperation.Slug {
		return ErrInvalidPipelineTriggerInput.Detail("artifact delivery and input require distinct saved operations")
	}
	if !queriessvc.MatchFTPArtifactCSVDialects(producerOperation.Content, consumerOperation.Content) {
		return ErrInvalidPipelineTriggerInput.Detail("artifact operations must use the same CSV delimiter and header setting")
	}
	if err := validateFTPArtifactStoragePair(ctx, db, org, project, env, config.UpstreamPipelineSlug, pipeline, producerTarget, consumerTarget, refused); err != nil {
		return err
	}
	var user, key slug.Slug
	switch actor.Type {
	case model.EventActorTypeUser:
		user = *actor.Slug
	case model.EventActorTypeAPIKey:
		key = *actor.Slug
	default:
		return refused
	}
	facts, err := authstore.Resolve(ctx, db, org, user, key, model.AuthorizationTarget{
		Kind: "queries", Slug: consumerOperation.Slug, DataSourceSlug: consumerTarget.DataSource,
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourceQueries, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return refused
	}
	return nil
}

func ftpArtifactEndpointOperation(plan *deploymentplan.Plan, target deploymentplan.Target) (contractplan.Operation, error) {
	compiled, err := contractplan.Read(plan.CompiledPlan, plan.CompiledDigest)
	if err != nil {
		return contractplan.Operation{}, err
	}
	for _, operation := range compiled.Operations {
		if operation.Step == target.Step && operation.Role == target.Role && operation.DataSourceType == model.DataSourceTypeFTP {
			return operation, nil
		}
	}
	return contractplan.Operation{}, deploymentplan.ErrInvalid
}

func validateFTPArtifactStoragePair(ctx context.Context, db postgres.DBTX, org, project, env, producer, consumer slug.Slug, producerTarget, consumerTarget deploymentplan.Target, refused *xerror.Error) error {
	producerStorage, err := resolveQualifiedFTPArtifactEndpoint(ctx, db, org, project, env, producer, producerTarget, refused)
	if err != nil {
		return err
	}
	consumerStorage, err := resolveQualifiedFTPArtifactEndpoint(ctx, db, org, project, env, consumer, consumerTarget, refused)
	if err != nil {
		return err
	}
	if producerStorage.Directory.String != consumerStorage.Directory.String ||
		producerStorage.CredentialReference.String != consumerStorage.CredentialReference.String ||
		producerStorage.ConfigDigest.String != producerTarget.ConfigDigest ||
		consumerStorage.ConfigDigest.String != consumerTarget.ConfigDigest {
		return refused
	}
	return nil
}

func resolveQualifiedFTPArtifactEndpoint(ctx context.Context, db postgres.DBTX, org, project, env, pipeline slug.Slug, target deploymentplan.Target, refused *xerror.Error) (dbgen.QualifiedFTPArtifactStorageRow, error) {
	queries := dbgen.New(db)
	binding, err := queries.LockFTPArtifactQualificationBinding(ctx, dbgen.LockFTPArtifactQualificationBindingParams{
		OrgSlug: org, ProjectSlug: project, EnvironmentSlug: env, PipelineSlug: pipeline, DataSourceRefSlug: target.Reference,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return dbgen.QualifiedFTPArtifactStorageRow{}, refused
	}
	if err != nil {
		return dbgen.QualifiedFTPArtifactStorageRow{}, xerror.Unexpected().With(err)
	}
	if binding.SourceSlug != target.DataSource || binding.BindingUpdatedAt.Time.UTC().Format(time.RFC3339Nano) != target.BindingRevision {
		return dbgen.QualifiedFTPArtifactStorageRow{}, refused
	}
	storage, err := queries.QualifiedFTPArtifactStorage(ctx, dbgen.QualifiedFTPArtifactStorageParams{
		OrgSlug: org.String(), ProjectSlug: project.String(), EnvironmentSlug: env.String(), SourceSlug: target.DataSource.String(), BindingRevision: target.BindingRevision,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return dbgen.QualifiedFTPArtifactStorageRow{}, refused
	}
	if err != nil {
		return dbgen.QualifiedFTPArtifactStorageRow{}, xerror.Unexpected().With(err)
	}
	return storage, nil
}

func artifactEndpoint(plan *deploymentplan.Plan, step slug.Slug, role string) deploymentplan.Target {
	for _, item := range plan.Pipeline.Steps {
		reader := role == "query" && item.Query != nil && item.Query.ArtifactInput
		producer := role == "sink" && item.Sink != nil && item.Sink.ArtifactDelivery
		if item.Slug != step || !reader && !producer {
			continue
		}
		for _, target := range plan.Targets {
			if target.Step == step && target.Role == role && target.BindingRevision != "" {
				return target
			}
		}
	}
	return deploymentplan.Target{}
}
