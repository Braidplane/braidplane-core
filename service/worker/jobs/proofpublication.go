package jobs

import (
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

// The job contains receipt, principal and observation selectors. Evidence and credentials stay outside the queue.
type ProofPublicationArgs struct {
	Organization slug.Slug   `json:"organization"`
	Project      slug.Slug   `json:"project"`
	Environment  slug.Slug   `json:"environment"`
	Receipt      slug.Slug   `json:"receipt"`
	Delegated    bool        `json:"delegated,omitempty"`
	Actor        slug.Slug   `json:"actor,omitempty"`
	Candidate    slug.Slug   `json:"candidate,omitempty"`
	Observations []slug.Slug `json:"observations,omitempty"`
}

func (ProofPublicationArgs) Kind() string { return "proof_publication" }

func (ProofPublicationArgs) InsertOpts() river.InsertOpts {
	states := slices.DeleteFunc(rivertype.UniqueOptsByStateDefault(), func(state rivertype.JobState) bool { return state == rivertype.JobStateCompleted })
	return river.InsertOpts{Queue: PipelineGitQueue, MaxAttempts: 10, UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: states}}
}
