package pipelineruns

import (
	"context"
	"database/sql"
	"strings"
	"time"
	"unicode"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func (r *repository) InspectLogicalRun(ctx context.Context, db postgres.DBTX, org, project, environment, run slug.Slug) (*model.PipelineRunCompletion, error) {
	rows, err := dbgen.New(db).InspectPipelineLogicalRun(ctx, dbgen.InspectPipelineLogicalRunParams{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: run.String()})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	if len(rows) == 0 {
		return nil, ErrRunNotFound
	}
	root := rows[0]
	evidence := &model.PipelineRunCompletion{HasArtifactDelivery: root.HasArtifactDelivery, PipelineSlug: slug.Slug(root.PipelineSlug), Truncated: len(rows) > 10, RootRunSlug: slug.Slug(root.RootRunSlug), Closed: root.Closed.Bool, WaitingForRetry: root.WaitingForRetry, Outcome: postgres.FromNullableText(root.Outcome), FinalAttemptRunSlug: nullableTextSlug(root.FinalAttemptRunSlug), DecisionReason: postgres.FromNullableText(root.DecisionReason), Attempts: make([]model.PipelineCompletionAttempt, 0, len(rows)), Children: []model.PipelineCompletionDecision{}}
	if len(rows) > 10 {
		rows = rows[:10]
	}
	for _, row := range rows {
		evidence.Attempts = append(evidence.Attempts, model.PipelineCompletionAttempt{RunSlug: slug.Slug(row.RunSlug), RunID: int64(row.RunID), AttemptNumber: int(row.SourceAttemptNumber), Status: row.Status, VersionHash: row.PipelineVersionSpecHash.String, DeploymentRevision: postgres.FromNullableInt64(row.DeploymentRevision)})
	}
	return evidence, nil
}

func (r *repository) ListCompletionDecisions(ctx context.Context, db postgres.DBTX, org, project, environment, run slug.Slug) ([]model.PipelineCompletionDecision, error) {
	rows, err := dbgen.New(db).ListPipelineRunCompletionDecisions(ctx, dbgen.ListPipelineRunCompletionDecisionsParams{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: run.String()})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	decisions := make([]model.PipelineCompletionDecision, 0, len(rows))
	for _, row := range rows {
		var condition *model.PipelineCompletionCondition
		if row.Condition != "" {
			parsed, err := model.PipelineCompletionConditionString(row.Condition)
			if err != nil {
				return nil, xerror.Unexpected().With(err)
			}
			condition = &parsed
		}
		var childFinalAttempt *slug.Slug
		if row.ArtifactBound {
			childFinalAttempt = nullableTextSlug(row.ChildFinalAttemptSlug)
		}
		failureReason := ""
		switch row.ChildFailureReason {
		case "artifact_read_transient", "artifact_read_unavailable", "artifact_changed", "artifact_binding_refused", "artifact_expired":
			failureReason = row.ChildFailureReason
		}
		decisions = append(decisions, model.PipelineCompletionDecision{
			ChildArtifactFailureReason: failureReason, ArtifactBound: row.ArtifactBound,
			ArtifactReceiptID:  uuid.UUID{UUID: row.ArtifactDeliveryID.Bytes},
			ArtifactSourceSlug: slug.Slug(row.ArtifactSourceSlug), ChildFinalAttemptSlug: childFinalAttempt, IsParent: row.IsParent,
			RetainedRunIdentitiesMatch: row.RetainedRunIdentitiesMatch,
			RootRunID:                  row.RootRunID, FinalAttemptRunID: row.FinalAttemptRunID,
			ChildRunID: row.ChildRunID, ChildFinalAttemptID: row.ChildFinalAttemptID,
			TriggerID: row.TriggerID, TriggerSlug: slug.Slug(row.TriggerSlug), TriggerRevision: row.TriggerRevision,
			UpstreamPipelineSlug: slug.Slug(row.UpstreamPipelineSlug), RootRunSlug: slug.Slug(row.RootRunSlug),
			FinalAttemptRunSlug: slug.Slug(row.FinalAttemptRunSlug), DownstreamPipelineSlug: slug.Slug(row.DownstreamPipelineSlug),
			DownstreamPipelineID: row.DownstreamPipelineID, Condition: condition, State: row.State,
			DecisionReason: postgres.FromNullableText(row.DecisionReason), ChildRunSlug: nullableTextSlug(row.ChildRunSlug),
			ChildStatus: postgres.FromNullableText(row.ChildStatus), ChildOutcome: postgres.FromNullableText(row.ChildOutcome),
			SelectedVersionHash:        postgres.FromNullableText(row.SelectedVersionHash),
			SelectedDeploymentRevision: postgres.FromNullableInt64(row.SelectedDeploymentRevision),
			SelectedResolutionDigest:   postgres.FromNullableText(row.SelectedResolutionDigest),
		})
	}
	return decisions, nil
}

// InspectArtifactDelivery reads only internal-to-inspection fields for the producer attempt.
func InspectArtifactDelivery(ctx context.Context, db postgres.DBTX, org, project, environment, run slug.Slug) (*model.PipelineArtifactDeliveryEvidence, error) {
	row, err := dbgen.New(db).InspectPipelineArtifactDelivery(ctx, dbgen.InspectPipelineArtifactDeliveryParams{
		OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: run.String(),
	})
	if xerror.Is(err, sql.ErrNoRows) {
		return nil, nil //nolint:nilnil // Ordinary runs have no delivery intent.
	}
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	evidence := &model.PipelineArtifactDeliveryEvidence{
		ReceiptID: uuid.UUID{UUID: row.ReceiptID.Bytes}, ProducerAttemptSlug: slug.Slug(row.ProducerAttemptSlug), SinkStepSlug: slug.Slug(row.SinkStepSlug),
		SourceSlug: slug.Slug(row.SourceSlug), SourceID: row.SourceID, SourceConfigDigest: row.SourceConfigDigest,
		ProducerVersionHash: row.PipelineVersionSpecHash.String, ProducerDeploymentRevision: postgres.FromNullableInt64(row.DeploymentRevision),
		ProducerResolutionDigest: row.DeploymentResolutionDigest,
	}
	if strings.HasSuffix(row.Basename, "-"+evidence.ReceiptID.String()+".csv") &&
		!strings.ContainsFunc(row.Basename, func(r rune) bool {
			return r == '/' || r == '\\' || unicode.IsControl(r) || unicode.Is(unicode.Cf, r)
		}) {
		evidence.Basename = row.Basename
	}
	switch {
	case row.ConfirmedAt.Valid && row.EffectState == "succeeded":
		evidence.Status = "confirmed"
		evidence.SizeBytes = &row.SizeBytes
		evidence.SHA256 = &row.Sha256
		confirmed := row.ConfirmedAt.Time.UTC()
		evidence.ConfirmedAt = &confirmed
		evidence.ExpiresAt = new(confirmed.Add(24 * time.Hour))
	case !row.PermitSpent:
		evidence.Status = "not_dispatched"
	case row.RunStatus == "running" && row.EffectState == "in_progress":
		evidence.Status = "in_progress"
	default:
		evidence.Status = "uncertain"
		evidence.Reason = "artifact_publication_uncertain"
	}
	return evidence, nil
}
