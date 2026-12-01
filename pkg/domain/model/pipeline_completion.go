package model

import (
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
)

// PipelineRunCompletion contains safe historical evidence, without execution authority or materialization.
type PipelineRunCompletion struct {
	HasArtifactDelivery bool
	ArtifactDelivery    *PipelineArtifactDeliveryEvidence
	PipelineSlug        slug.Slug
	Truncated           bool
	ContextUnavailable  bool
	RootRunSlug         slug.Slug
	Closed              bool
	WaitingForRetry     bool
	Outcome             *string
	FinalAttemptRunSlug *slug.Slug
	DecisionReason      *string
	Attempts            []PipelineCompletionAttempt
	Parent              *PipelineCompletionDecision
	Children            []PipelineCompletionDecision
}

type PipelineCompletionAttempt struct {
	RunSlug            slug.Slug
	RunID              int64
	AttemptNumber      int
	Status             string
	VersionHash        string
	DeploymentRevision *int64
}

type PipelineCompletionDecision struct {
	ChildArtifactFailureReason string
	ArtifactBound              bool
	ArtifactReceiptID          uuid.UUID
	ArtifactSourceSlug         slug.Slug
	ArtifactDelivery           *PipelineArtifactDeliveryEvidence
	ChildFinalAttemptSlug      *slug.Slug
	IsParent                   bool
	RetainedRunIdentitiesMatch bool
	RootRunID                  int64
	FinalAttemptRunID          int64
	ChildRunID                 int64
	ChildFinalAttemptID        int64
	TriggerSlug                slug.Slug
	TriggerID                  int64
	TriggerRevision            int64
	UpstreamPipelineSlug       slug.Slug
	RootRunSlug                slug.Slug
	FinalAttemptRunSlug        slug.Slug
	DownstreamPipelineSlug     slug.Slug
	DownstreamPipelineID       int64
	Condition                  *PipelineCompletionCondition
	State                      string
	DecisionReason             *string
	ChildRunSlug               *slug.Slug
	ChildStatus                *string
	ChildOutcome               *string
	SelectedVersionHash        *string
	SelectedDeploymentRevision *int64
	SelectedResolutionDigest   *string
}

// PipelineArtifactDeliveryEvidence contains only fields safe for an authorized projection.
type PipelineArtifactDeliveryEvidence struct {
	ReceiptID                                                         uuid.UUID
	ProducerAttemptSlug, SinkStepSlug, SourceSlug                     slug.Slug
	SourceID                                                          int64
	ProducerVersionHash, ProducerResolutionDigest, SourceConfigDigest string
	ProducerDeploymentRevision                                        *int64
	Basename, Status, Reason                                          string
	SizeBytes                                                         *int64
	SHA256                                                            *string
	ConfirmedAt, ExpiresAt                                            *time.Time
}

// PipelineRunConnected is a read-only projection, never a second execution status.
type PipelineRunConnected struct {
	SelectedRunSlug    slug.Slug
	Nodes              []*PipelineRunCompletion
	Truncated          bool
	ContextUnavailable bool
}
