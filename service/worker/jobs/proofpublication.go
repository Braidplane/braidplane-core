package jobs

import (
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const (
	DelegatedProofPublicationQueue = "proof_publication_delegated_v2"
	StandingProofPublicationQueue  = "proof_publication_standing"
)

// The job contains receipt, principal and observation selectors. Evidence and credentials stay outside the queue.
type ProofPublicationArgs struct {
	Organization      slug.Slug                 `json:"organization"`
	Project           slug.Slug                 `json:"project"`
	Environment       slug.Slug                 `json:"environment"`
	Receipt           slug.Slug                 `json:"receipt"`
	Delegated         bool                      `json:"delegated,omitempty"`
	Actor             slug.Slug                 `json:"actor,omitempty"`
	Candidate         slug.Slug                 `json:"candidate,omitempty"`
	Observations      []slug.Slug               `json:"observations,omitempty"`
	Provider          *model.GitProviderBinding `json:"provider,omitempty"`
	StandingMappingID int64                     `json:"standing_mapping_id,omitempty"`
}

func (ProofPublicationArgs) Kind() string { return "proof_publication" }

func (a ProofPublicationArgs) InsertOpts() river.InsertOpts {
	states := slices.DeleteFunc(rivertype.UniqueOptsByStateDefault(), func(state rivertype.JobState) bool { return state == rivertype.JobStateCompleted })
	return river.InsertOpts{Queue: a.Queue(), MaxAttempts: 10, UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: states}}
}

func (a ProofPublicationArgs) Queue() string {
	if a.StandingMappingID != 0 {
		return StandingProofPublicationQueue
	}
	if a.Delegated {
		return DelegatedProofPublicationQueue
	}
	return PipelineGitQueue
}
