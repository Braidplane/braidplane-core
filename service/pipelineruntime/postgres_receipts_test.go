package pipelineruntime

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func TestReceiptRunBlockedBeforeExecutor(t *testing.T) {
	template := "insert_v1"
	p := &spec.Pipeline{Steps: []spec.Step{{Kind: "sink", Slug: "write", Sink: &spec.SinkSpec{PostgresReceipt: &template}}}}
	_, err := new(Runner).Run(t.Context(), RunRequest{Pipeline: p})
	require.ErrorIs(t, err, postgresreceipt.ErrDisabled)

	r := &Runner{store: &fakeRunStore{checkpoints: map[string]run.ReplayCheckpoint{"original": {Pipeline: p, Results: map[slug.Slug]*run.StepResult{"read": nil}}}}}
	_, err = r.Replay(t.Context(), ReplayRequest{SourceRunSlug: "original", OrgSlug: "org", InputMode: ReplayInputModePinned})
	require.ErrorIs(t, err, postgresreceipt.ErrDisabled)
}

func TestReceiptPreflightRejectsUnsafeSibling(t *testing.T) {
	template := "insert_v1"
	c := &run.ReplayCheckpoint{Pipeline: &spec.Pipeline{Steps: []spec.Step{
		{Kind: "sink", Slug: "unsafe", Sink: &spec.SinkSpec{PostgresReceipt: &template, Input: &spec.StepInput{FromStep: "read"}, IdempotencyClass: spec.SinkIdempotencyClassUnsafe}},
	}}}
	dispatcher, err := new(Runner).prepareReceipts(t.Context(), c, "attempt")
	require.ErrorIs(t, err, ErrReplayUnsafe)
	require.Nil(t, dispatcher)
}

func TestReceiptInputsMustPrecedeFirstWrite(t *testing.T) {
	read := spec.Step{Kind: "query"}
	transform := spec.Step{Kind: "transform"}
	write := spec.Step{Kind: "sink", Sink: &spec.SinkSpec{}}
	require.False(t, receiptInputsFirst([]spec.Step{read, write, read, transform, write}))
	require.True(t, receiptInputsFirst([]spec.Step{read, read, transform, write, write}))
}
