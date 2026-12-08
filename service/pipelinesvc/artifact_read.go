package pipelinesvc

import (
	"context"
	"encoding/json"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

var errArtifactBinding = xerror.New(xerror.KindInvalidInput, "ARTIFACT_BINDING_REFUSED", "artifact_binding_refused")

type ftpArtifactOperations interface {
	ftpArtifactQueryResolver
	ResolveFTPArtifactRead(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error)
}

type ftpArtifactExecution interface {
	ftpArtifactBroker
	ReadFTPArtifact(context.Context, executionbroker.FTPArtifactRequest) (*result.FileResult, error)
}

type ftpArtifactRuntime struct {
	queries ftpArtifactOperations
	broker  ftpArtifactExecution
}

// WithFTPArtifactExecution installs the private, brokered artifact connector path.
func WithFTPArtifactExecution(queries queriessvc.Service, broker ftpArtifactExecution) ServiceOption {
	return func(o *serviceOptions) {
		resolver, _ := queries.(ftpArtifactOperations)
		o.artifact = &ftpArtifactRuntime{queries: resolver, broker: broker}
	}
}

type artifactExecutionKey struct{}

type artifactCompletionExecution struct {
	snapshot *model.PipelineCompletionSnapshot
	checker  CompletionAuthorityChecker
	attempt  slug.Slug
}

type artifactReadBinding struct {
	pin     contractplan.OperationContent
	receipt dbgen.PipelineArtifactDelivery
	query   dbgen.Query
	target  deploymentplan.Target
}

func (s *service) resolveArtifactRead(ctx context.Context, org slug.Slug, snapshot *model.PipelineCompletionSnapshot, plan *deploymentplan.Plan) (artifactReadBinding, error) {
	if s.artifact == nil || snapshot.ArtifactHandoff == nil || snapshot.ArtifactDeliveryID.IsNil() {
		return artifactReadBinding{}, errArtifactBinding
	}
	queryStep := snapshot.ArtifactHandoff.DownstreamQueryStepSlug
	compiled, err := contractplan.Read(plan.CompiledPlan, plan.CompiledDigest)
	if err != nil {
		return artifactReadBinding{}, errArtifactBinding.With(err)
	}
	var op contractplan.Operation
	var binding artifactReadBinding
	for _, candidate := range compiled.Operations {
		if candidate.Step == queryStep && candidate.Role == "query" {
			op = candidate
			break
		}
	}
	for _, target := range plan.Targets {
		if target.Step == queryStep && target.Role == "query" {
			binding.target = target
			break
		}
	}
	if binding.target.BindingRevision == "" || json.Unmarshal(op.Content, &binding.pin) != nil {
		return artifactReadBinding{}, errArtifactBinding
	}
	revision, err := time.Parse(time.RFC3339Nano, op.Revision)
	if err != nil {
		return artifactReadBinding{}, errArtifactBinding.With(err)
	}

	return postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (artifactReadBinding, error) {
		receipt, err := pipelinesinkeffects.FindArtifactDelivery(ctx, db, org, snapshot.ArtifactEnvironmentID, snapshot.ArtifactDeliveryID)
		if xerror.Is(err, pgx.ErrNoRows) {
			return artifactReadBinding{}, errArtifactBinding
		}
		if err != nil {
			return artifactReadBinding{}, xerror.Unexpected().With(err)
		}
		if !receipt.ConfirmedAt.Valid || receipt.ProducerAttemptSlug != snapshot.FinalAttemptRunSlug.String() ||
			receipt.SinkStepSlug != snapshot.ArtifactHandoff.UpstreamSinkStepSlug.String() ||
			receipt.SourceConfigDigest != binding.target.ConfigDigest || receipt.StorageKind != op.DataSourceType.String() {
			return artifactReadBinding{}, errArtifactBinding
		}
		if receipt.StorageKind != model.DataSourceTypeFTP.String() {
			return artifactReadBinding{}, errArtifactBinding
		}
		stmt, err := queriessvc.DecodeFTPArtifactOperation(&binding.pin, false)
		if err != nil || receipt.ArtifactFormat != stmt.Format.String() {
			return artifactReadBinding{}, errArtifactBinding.With(err)
		}
		if err := requireCurrentArtifactBinding(ctx, db, plan, binding.target, receipt); err != nil {
			return artifactReadBinding{}, err
		}
		if err := s.checkArtifactProducer(ctx, db, snapshot, plan, receipt, stmt); err != nil {
			return artifactReadBinding{}, err
		}
		query, err := pipelinesinkeffects.FindArtifactQuery(ctx, db, org, binding.target.DataSource, op.Slug)
		if xerror.Is(err, pgx.ErrNoRows) {
			return artifactReadBinding{}, errArtifactBinding
		}
		if err != nil {
			return artifactReadBinding{}, xerror.Unexpected().With(err)
		}
		if query.DeletedAt.Valid || !query.UpdatedAt.Time.Equal(revision) || query.DataSourceID != receipt.DataSourceID ||
			int64(query.ID) == receipt.WriteQueryID {
			return artifactReadBinding{}, errArtifactBinding
		}
		var user, key slug.Slug
		editor := snapshot.ArtifactEditor
		principal := snapshot.CurrentAuthority.PrincipalID
		if snapshot.StandingOrigin != nil {
			editor = snapshot.StandingOrigin.Actor
			principal = snapshot.ClosureAuthority.PrincipalID
		}
		if principal == "" || editor.Slug == nil {
			return artifactReadBinding{}, errArtifactBinding
		}
		switch editor.Type {
		case model.EventActorTypeUser:
			user = *editor.Slug
		case model.EventActorTypeAPIKey:
			key = *editor.Slug
		default:
			return artifactReadBinding{}, errArtifactBinding
		}
		facts, err := authstore.Resolve(ctx, db, org, user, key, model.AuthorizationTarget{
			Kind: "queries", Slug: op.Slug, DataSourceSlug: binding.target.DataSource,
		})
		if err != nil {
			return artifactReadBinding{}, err
		}
		if facts.PrincipalID != principal || facts.TargetID != "queries:"+strconv.Itoa(query.ID) {
			return artifactReadBinding{}, errArtifactBinding
		}
		allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourceQueries, facts)
		if err != nil {
			return artifactReadBinding{}, err
		}
		if !allowed {
			return artifactReadBinding{}, errArtifactBinding
		}
		binding.receipt, binding.query = receipt, query
		return binding, nil
	})
}

func requireCurrentArtifactBinding(ctx context.Context, db postgres.DBTX, plan *deploymentplan.Plan, target deploymentplan.Target, receipt dbgen.PipelineArtifactDelivery) error {
	binding, err := dbgen.New(db).LockFTPArtifactQualificationBinding(ctx, dbgen.LockFTPArtifactQualificationBindingParams{
		OrgSlug: plan.Organization, ProjectSlug: plan.Project, EnvironmentSlug: plan.Environment,
		PipelineSlug: plan.Pipeline.Metadata.Slug, DataSourceRefSlug: target.Reference,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return errArtifactBinding
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if int64(binding.EnvironmentID) != receipt.ProjectEnvironmentID || int64(binding.SourceID) != receipt.DataSourceID ||
		binding.SourceSlug != target.DataSource || binding.BindingUpdatedAt.Time.UTC().Format(time.RFC3339Nano) != target.BindingRevision {
		return errArtifactBinding
	}
	return nil
}

func (s *service) checkArtifactProducer(ctx context.Context, db postgres.DBTX, snapshot *model.PipelineCompletionSnapshot, plan *deploymentplan.Plan, receipt dbgen.PipelineArtifactDelivery, reader remotefile.Statement) error {
	if len(snapshot.AncestorPipelines) == 0 {
		return errArtifactBinding
	}
	// Closure appends the exact producer to the immutable ancestor chain.
	producer := slug.Slug(snapshot.AncestorPipelines[len(snapshot.AncestorPipelines)-1])
	raw, err := s.resolutions.Find(ctx, db, plan.Organization, plan.Project, plan.Environment, producer, receipt.DeploymentResolutionDigest)
	if xerror.Is(err, deploymentresolutions.ErrNotFound) {
		return errArtifactBinding
	}
	if err != nil {
		return err
	}
	producerPlan, err := deploymentplan.Read(raw, receipt.DeploymentResolutionDigest)
	if err != nil || !producerPlan.Matches(plan.Organization, plan.Project, plan.Environment, producer) {
		return errArtifactBinding.With(err)
	}
	var producerTarget deploymentplan.Target
	for _, target := range producerPlan.Targets {
		if target.Role == "sink" && target.Step.String() == receipt.SinkStepSlug {
			producerTarget = target
			break
		}
	}
	if producerTarget.ConfigDigest != receipt.SourceConfigDigest {
		return errArtifactBinding
	}
	if err := requireCurrentArtifactBinding(ctx, db, producerPlan, producerTarget, receipt); err != nil {
		return err
	}
	compiled, err := contractplan.Read(producerPlan.CompiledPlan, producerPlan.CompiledDigest)
	if err != nil {
		return errArtifactBinding.With(err)
	}
	for _, operation := range compiled.Operations {
		if operation.Role != "sink" || operation.Step.String() != receipt.SinkStepSlug {
			continue
		}
		var pin contractplan.OperationContent
		if err := json.Unmarshal(operation.Content, &pin); err != nil {
			return errArtifactBinding.With(err)
		}
		writer, err := queriessvc.DecodeFTPArtifactOperation(&pin, true)
		if err != nil {
			return errArtifactBinding.With(err)
		}
		if queriessvc.SameFTPArtifactCSVDialect(writer, reader) {
			return nil
		}
		break
	}
	return errArtifactBinding
}

func (s *service) artifactReader(execution artifactCompletionExecution, org, project, env slug.Slug, plan *deploymentplan.Plan) pipelineruntime.ArtifactReader {
	return func(ctx context.Context, operation contractplan.Operation) (*result.ExecutionResult, error) {
		snapshot, err := execution.checker.CheckCompletionSnapshot(ctx, org, project, env, execution.snapshot.ID)
		if err != nil {
			if snapshot != nil && snapshot.DecisionReason == errArtifactBinding.Message() {
				return nil, executionbroker.ErrFTPArtifactBindingRefused
			}
			return nil, err
		}
		if snapshot.State != "accepted" || snapshot.ArtifactHandoff == nil || operation.Step != snapshot.ArtifactHandoff.DownstreamQueryStepSlug ||
			snapshot.ArtifactDeliveryID != execution.snapshot.ArtifactDeliveryID || snapshot.ResolutionDigest != execution.snapshot.ResolutionDigest {
			return nil, executionbroker.ErrFTPArtifactBindingRefused
		}
		binding, err := s.resolveArtifactRead(ctx, org, snapshot, plan)
		if xerror.Is(err, errArtifactBinding) {
			return nil, executionbroker.ErrFTPArtifactBindingRefused
		}
		if err != nil {
			return nil, err
		}
		return s.readFTPArtifact(ctx, org, project, env, binding, snapshot, execution.attempt)
	}
}

func (s *service) readFTPArtifact(ctx context.Context, org, project, env slug.Slug, binding artifactReadBinding, snapshot *model.PipelineCompletionSnapshot, attempt slug.Slug) (*result.ExecutionResult, error) {
	req, err := s.artifact.queries.ResolveFTPArtifactRead(ctx, org, binding.target.DataSource, binding.pin)
	if err != nil {
		return nil, err
	}
	receipt := binding.receipt
	storage, err := qualifiedFTPStorage(ctx, s.txm, org, project, env, binding.target.DataSource, binding.target.BindingRevision)
	if err != nil {
		return nil, err
	}
	var cfg ftp.Config
	if json.Unmarshal(req.ConfigJSON, &cfg) != nil || storage.EnvironmentID != receipt.ProjectEnvironmentID ||
		storage.BindingRevision != binding.target.BindingRevision || storage.ConfigDigest != req.PinnedConfigDigest ||
		storage.CredentialReference != req.CredentialReference || path.Join("/", strings.TrimSpace(cfg.BasePath), storage.Directory) != path.Dir(receipt.FinalPath) {
		return nil, errArtifactBinding
	}
	started := s.executionClock.Now()
	if !started.Before(snapshot.ArtifactExpiresAt) {
		return nil, executionbroker.ErrFTPArtifactExpired
	}
	rows, err := s.artifact.broker.ReadFTPArtifact(ctx, executionbroker.FTPArtifactRequest{
		ConnectorExecutionRequest: req, SavedQueryData: binding.pin.Data,
		CompletionSnapshotID: snapshot.ID, ConsumerAttempt: attempt,
		ProjectEnvironmentID: receipt.ProjectEnvironmentID, ReadQueryID: int64(binding.query.ID), ReadQueryUpdatedAt: binding.query.UpdatedAt.Time,
		ArtifactEvidence: ftp.ArtifactEvidence{
			DeliveryID: snapshot.ArtifactDeliveryID, FinalPath: receipt.FinalPath, StagingPath: receipt.StagingPath,
			SizeBytes: receipt.SizeBytes, SHA256: receipt.Sha256,
		},
	})
	finished := s.executionClock.Now()
	if !finished.Before(snapshot.ArtifactExpiresAt) {
		return nil, executionbroker.ErrFTPArtifactExpired
	}
	if err != nil {
		return nil, err
	}
	return result.NewFTPResult(rows, finished.Sub(started).Milliseconds(), nil), nil
}
