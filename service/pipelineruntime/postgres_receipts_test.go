package pipelineruntime

import (
	"testing"

	"github.com/stretchr/testify/require"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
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
	dispatcher, err := new(Runner).prepareReceipts(t.Context(), c, "attempt", nil)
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

func TestReceiptOutcomeRequiresPositiveEvidence(t *testing.T) {
	for _, tc := range []struct {
		initial, outcome string
		err              error
		want, reason     string
	}{
		{"blocked", "failed", ErrReplayUnsafe, "blocked", "Safe delivery"},
		{"unvisited", "failed", ErrReplayUnsafe, "failed", "before dispatch"},
		{"unvisited", "unknown", pg.ErrReceiptConflict, "blocked", "differs"},
		{"unvisited", "failed", authorization.ErrQueuedAuthorityLost, "blocked", "Access denied"},
		{"unvisited", "no_op", nil, "no_op", "No rows"},
	} {
		steps := []run.ReceiptStep{{Step: "write", State: tc.initial}}
		hint := recordReceiptOutcome(steps, "write", &SinkRuntimeInput{DeliveryOutcome: tc.outcome}, tc.err)
		require.Equal(t, tc.want, steps[0].State)
		require.Contains(t, hint, tc.reason)
	}
}

func TestSiblingVerificationRefusalDoesNotRelabelPendingWrite(t *testing.T) {
	report := []run.ReceiptStep{{Step: "pending", State: "unvisited"}, {Step: "prior", State: "blocked", Refusal: "drift"}}
	hint := recordReceiptOutcome(report, "pending", nil, ErrReplayUnsafe.With(pg.ErrReceiptConflict))
	require.Contains(t, hint, "differs")
	require.Equal(t, "unvisited", report[0].State)
}

func TestReceiptValidationFailureBeforeInputConstruction(t *testing.T) {
	report := []run.ReceiptStep{{Step: "write", State: "blocked"}}
	hint := recordReceiptOutcome(report, "write", nil, ErrReplayUnsafe)
	require.Equal(t, "blocked", report[0].State)
	require.Contains(t, hint, "Safe delivery could not be established")
}
