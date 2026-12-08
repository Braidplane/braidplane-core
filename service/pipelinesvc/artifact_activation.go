package pipelinesvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func requireArtifactGate(ctx context.Context, db postgres.DBTX) error {
	active, err := dbgen.New(db).PipelineArtifactHandoffsActive(ctx)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !active {
		return errArtifactHandoffDisabled
	}
	return nil
}

func qualifiedFTPStorage(ctx context.Context, txm postgres.TransactionManager, org, project, env, source slug.Slug, bindingRevision string) (QualifiedFTPStorage, error) {
	return postgres.InRead(ctx, txm, func(ctx context.Context, db postgres.DBTX) (QualifiedFTPStorage, error) {
		row, err := dbgen.New(db).QualifiedFTPArtifactStorage(ctx, dbgen.QualifiedFTPArtifactStorageParams{
			OrgSlug: org.String(), ProjectSlug: project.String(), EnvironmentSlug: env.String(), SourceSlug: source.String(), BindingRevision: bindingRevision,
		})
		if xerror.Is(err, pgx.ErrNoRows) {
			return QualifiedFTPStorage{}, errArtifactBinding
		}
		if err != nil {
			return QualifiedFTPStorage{}, xerror.Unexpected().With(err)
		}
		return QualifiedFTPStorage{
			Organization: org, Project: project, Environment: env, Source: source,
			EnvironmentID: row.EnvironmentID.Int64, BindingRevision: row.BindingRevision.String, ConfigDigest: row.ConfigDigest.String,
			CredentialReference: row.CredentialReference.String, Directory: row.Directory.String,
		}, nil
	})
}

func (s *service) reviewArtifactQualificationDigest(ctx context.Context, db postgres.DBTX, plan *deploymentplan.Plan) (string, error) {
	if s.artifact == nil {
		return "", ErrDeploymentArtifactUnavailable
	}
	if err := requireArtifactGate(ctx, db); err != nil {
		if xerror.Is(err, errArtifactHandoffDisabled) {
			return "", ErrDeploymentArtifactUnavailable
		}
		return "", err
	}
	compiled, err := contractplan.Read(plan.CompiledPlan, plan.CompiledDigest)
	if err != nil {
		return "", err
	}
	qualifications, err := s.artifactTargetQualifications(ctx, plan, compiled)
	if err != nil {
		return "", err
	}
	if len(qualifications) == 0 {
		return "", ErrDeploymentPreviewDenied
	}
	encoded, err := json.Marshal(qualifications)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(encoded)), nil
}

func (s *service) artifactTargetQualifications(ctx context.Context, plan *deploymentplan.Plan, compiled *contractplan.Plan) ([]QualifiedFTPStorage, error) {
	if s.artifact == nil {
		return nil, errArtifactHandoffDisabled
	}
	var qualifications []QualifiedFTPStorage
	for _, step := range plan.Pipeline.Steps {
		write := step.Sink != nil && step.Sink.ArtifactDelivery
		if !write && (step.Query == nil || !step.Query.ArtifactInput) {
			continue
		}
		role := "query"
		if write {
			role = "sink"
		}
		var operation contractplan.Operation
		var target deploymentplan.Target
		for _, item := range compiled.Operations {
			if item.Step == step.Slug && item.Role == role {
				operation = item
				break
			}
		}
		for _, item := range plan.Targets {
			if item.Step == step.Slug && item.Role == role {
				target = item
				break
			}
		}
		storage, err := s.artifactTargetQualification(ctx, plan, step, operation, target, write)
		if err != nil {
			return nil, err
		}
		qualifications = append(qualifications, storage)
	}
	return qualifications, nil
}

func (s *service) artifactTargetQualification(ctx context.Context, plan *deploymentplan.Plan, step pipelinespec.Step, operation contractplan.Operation, target deploymentplan.Target, write bool) (QualifiedFTPStorage, error) {
	var pin contractplan.OperationContent
	if operation.DataSourceType != model.DataSourceTypeFTP || target.BindingRevision == "" || json.Unmarshal(operation.Content, &pin) != nil {
		return QualifiedFTPStorage{}, errArtifactBinding
	}
	stmt, err := queriessvc.DecodeFTPArtifactOperation(&pin, write)
	if err != nil {
		return QualifiedFTPStorage{}, errArtifactBinding.With(err)
	}
	storage, err := qualifiedFTPStorage(ctx, s.txm, plan.Organization, plan.Project, plan.Environment, target.DataSource, target.BindingRevision)
	if err != nil {
		return QualifiedFTPStorage{}, err
	}
	if storage.BindingRevision != target.BindingRevision || storage.ConfigDigest != target.ConfigDigest {
		return QualifiedFTPStorage{}, errArtifactBinding
	}
	if write {
		sinkPath, _ := step.Sink.Config["path"].(string)
		if path.Dir(sinkPath) != storage.Directory || path.Base(sinkPath) != stmt.Path {
			return QualifiedFTPStorage{}, errArtifactBinding
		}
	}
	return storage, nil
}

func (s *service) delegatedArtifactProducer(
	ctx context.Context, db postgres.DBTX, org, project, env, pipeline slug.Slug,
	digest *string, caller authorization.Input,
) (*jobs.FTPArtifactProducer, error) {
	if digest == nil || caller.OrgSlug == nil {
		return nil, ErrDeploymentPreviewDenied
	}
	raw, err := s.resolutions.Find(ctx, db, org, project, env, pipeline, *digest)
	if err != nil {
		return nil, ErrDeploymentPreviewDenied.With(err)
	}
	plan, err := deploymentplan.Read(raw, *digest)
	if err != nil || !plan.Matches(org, project, env, pipeline) {
		return nil, ErrDeploymentPreviewDenied.With(err)
	}
	compiled, err := contractplan.Read(plan.CompiledPlan, plan.CompiledDigest)
	if err != nil {
		return nil, ErrDeploymentPreviewDenied.With(err)
	}
	for _, step := range plan.Pipeline.Steps {
		if step.Sink == nil || !step.Sink.ArtifactDelivery {
			continue
		}
		var target deploymentplan.Target
		for _, candidate := range plan.Targets {
			if candidate.Step == step.Slug && candidate.Role == "sink" {
				target = candidate
				break
			}
		}
		for _, operation := range compiled.Operations {
			if operation.Step != step.Slug || operation.Role != "sink" || operation.Slug != step.Sink.OperationRef {
				continue
			}
			binding, err := dbgen.New(db).LockFTPArtifactQualificationBinding(ctx, dbgen.LockFTPArtifactQualificationBindingParams{
				OrgSlug: org, ProjectSlug: project, EnvironmentSlug: env, PipelineSlug: pipeline, DataSourceRefSlug: target.Reference,
			})
			if err != nil || binding.SourceSlug != target.DataSource || binding.BindingUpdatedAt.Time.UTC().Format(time.RFC3339Nano) != target.BindingRevision {
				return nil, ErrDeploymentPreviewDenied.With(err)
			}
			if _, err := s.artifactTargetQualification(ctx, plan, step, operation, target, true); err != nil {
				return nil, ErrDeploymentPreviewDenied.With(err)
			}
			query, err := pipelinesinkeffects.FindArtifactQuery(ctx, db, org, target.DataSource, operation.Slug)
			if err != nil || !query.UpdatedAt.Valid || query.UpdatedAt.Time.UTC().Format(time.RFC3339Nano) != operation.Revision {
				return nil, ErrDeploymentPreviewDenied.With(err)
			}
			allowed, err := canPublishArtifactToSource(ctx, db, caller, target.DataSource, operation.Slug, int64(query.ID))
			if err != nil {
				return nil, err
			}
			if !allowed {
				return nil, ErrDeploymentPreviewDenied
			}
			return &jobs.FTPArtifactProducer{
				Scope:      authorization.DelegationScopeKey(caller.Source, authorization.OperationPublishPipelineFTPArtifact),
				DataSource: target.DataSource, WriteQuery: operation.Slug, WriteQueryID: int64(query.ID), BindingRevision: target.BindingRevision,
			}, nil
		}
	}
	return nil, ErrDeploymentPreviewDenied
}

func canPublishArtifactToSource(ctx context.Context, db postgres.DBTX, caller authorization.Input, source, query slug.Slug, queryID int64) (bool, error) {
	caller.Action, caller.Resource = model.Read, model.ResourceDataSources
	caller.Target = model.AuthorizationTarget{Kind: "datasources", Slug: source}
	sourceFacts, err := authstore.Resolve(ctx, db, *caller.OrgSlug, caller.UserSlug, caller.APIKeySlug, caller.Target)
	if err != nil {
		return false, err
	}
	allowed, err := authorization.CanWithResolvedOperationFacts(ctx, caller, sourceFacts)
	if err != nil || !allowed {
		return false, err
	}
	caller.Action, caller.Resource = model.Execute, model.ResourceQueries
	caller.Target = model.AuthorizationTarget{Kind: "queries", Slug: query, DataSourceSlug: source}
	caller.ExpectedTargetID = fmt.Sprintf("queries:%d", queryID)
	queryFacts, err := authstore.Resolve(ctx, db, *caller.OrgSlug, caller.UserSlug, caller.APIKeySlug, caller.Target)
	if err != nil || queryFacts.PrincipalID != sourceFacts.PrincipalID {
		return false, err
	}
	return authorization.CanWithResolvedOperationFacts(ctx, caller, queryFacts)
}

type artifactProducerKey struct{}

func (s *service) admitArtifactProducer(ctx context.Context, org, project, env slug.Slug, pipeline *pipelinespec.Pipeline, source pipelinerun.RunSourceSummary, digest *string) error {
	if s.artifact == nil || digest == nil || !source.AllowsArtifactProduction(source.RootRunSlug.String()) {
		return errArtifactBinding
	}
	for _, step := range pipeline.Steps {
		if step.Sink == nil || !step.Sink.ArtifactDelivery {
			continue
		}
		return s.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
			protected, err := pipelinetriggers.NewRepository().LockPipelineTriggerTopology(ctx, db, org, project, env)
			if err != nil {
				return err
			}
			if protected {
				return errArtifactBinding
			}
			if err := requireArtifactGate(ctx, db); err != nil {
				return err
			}
			raw, err := dbgen.New(db).ArtifactProducerCompletionAuthority(ctx, dbgen.ArtifactProducerCompletionAuthorityParams{
				OrgSlug: org, ProjectSlug: project, EnvironmentSlug: env,
				PipelineSlug: pipeline.Metadata.Slug.String(), ProducerDigest: *digest, SinkSlug: step.Slug.String(),
			})
			if err != nil {
				return xerror.Unexpected().With(err)
			}
			var endpoints struct {
				Authority        model.CompletionAuthoritySnapshot `json:"authority"`
				StandingOrigin   *model.StandingCompletionOrigin   `json:"standing_origin"`
				TriggerSlug      slug.Slug                         `json:"trigger_slug"`
				TriggerRevision  int64                             `json:"trigger_revision"`
				ConsumerPipeline slug.Slug                         `json:"consumer_pipeline"`
				ReadQuery        slug.Slug                         `json:"read_query"`
				ReadQueryID      int64                             `json:"read_query_id"`
				DataSource       slug.Slug                         `json:"data_source"`
				WriterContent    json.RawMessage                   `json:"writer_content"`
				ReaderContent    json.RawMessage                   `json:"reader_content"`
			}
			if err := json.Unmarshal(raw, &endpoints); err != nil {
				return xerror.Unexpected().With(err)
			}
			if !queriessvc.MatchFTPArtifactCSVDialects(endpoints.WriterContent, endpoints.ReaderContent) {
				return errArtifactBinding
			}
			var allowed bool
			if endpoints.StandingOrigin == nil {
				allowed, err = authorization.CanCapturedCompletionAuthority(ctx, endpoints.Authority)
			} else {
				target := authorization.StandingTriggerTarget{
					Org: org, Project: project, Environment: env, Trigger: endpoints.TriggerSlug,
					Revision: endpoints.TriggerRevision, Pipeline: endpoints.ConsumerPipeline,
				}
				principal, checkErr := authorization.CheckStandingCompletionDelegation(ctx, db, target, *endpoints.StandingOrigin)
				if xerror.Is(checkErr, authorization.ErrQueuedAuthorityLost) {
					return errArtifactBinding
				}
				if checkErr != nil {
					return checkErr
				}
				facts, resolveErr := authstore.Resolve(ctx, db, org, principal.User, principal.APIKey, model.AuthorizationTarget{
					Kind: "queries", Slug: endpoints.ReadQuery, DataSourceSlug: endpoints.DataSource,
				})
				if resolveErr != nil {
					return resolveErr
				}
				if facts.PrincipalID != principal.PrincipalID || facts.TargetID != fmt.Sprintf("queries:%d", endpoints.ReadQueryID) {
					return errArtifactBinding
				}
				allowed, err = authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourceQueries, facts)
			}
			if err != nil {
				return err
			}
			if !allowed {
				return errArtifactBinding
			}
			return nil
		})
	}
	return errArtifactBinding
}
