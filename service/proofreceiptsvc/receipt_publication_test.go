package proofreceiptsvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type receiptProviderLookup struct {
	postgres.DBTX
	t       *testing.T
	err     error
	updated time.Time
}

func (db receiptProviderLookup) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	require.Equal(db.t, []any{slug.Slug("acme"), slug.Slug("receipt"), int64(0)}, args)
	return db
}

func (db receiptProviderLookup) Scan(dest ...any) error {
	if db.err != nil {
		return db.err
	}
	*dest[0].(*string) = "source"
	*dest[1].(*string) = "github"
	*dest[2].(*string) = "42"
	*dest[3].(*string) = "fixture"
	*dest[4].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: db.updated, Valid: true}
	return nil
}

type receiptPublicationQueue struct {
	ReceiptPublicationProducer
	err   error
	calls []jobs.ProofPublicationArgs
}

func (q *receiptPublicationQueue) EnqueueDelegatedProofReceipt(_ context.Context, _ postgres.DBTX, args jobs.ProofPublicationArgs) (queue.QueuedJob, error) {
	q.calls = append(q.calls, args)
	return queue.QueuedJob{}, q.err
}

func TestReceiptPublicationRequiresProviderAndDurableDelegation(t *testing.T) {
	t.Parallel()
	failure := xerror.Unexpected().Detail("publication unavailable")
	for _, tc := range []struct {
		name                  string
		lookup, enqueue, want error
		queued                bool
	}{
		{"unsupported queue", nil, nil, xerror.ExecutionUnavailable(), false},
		{"provider removed", pgx.ErrNoRows, nil, nil, false},
		{"provider unavailable", failure, nil, failure, false},
		{"queue failure", nil, failure, failure, true},
		{"missing job identity", nil, nil, authorization.ErrQueuedDelegationDenied, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer := &receiptPublicationQueue{err: tc.enqueue}
			live := &liveSelection{actor: "reviewer", scope: receiptEvidenceScope, jobs: []slug.Slug{"observation"}, compiler: &LiveCompiler{publication: producer}}
			if tc.name == "unsupported queue" {
				live.compiler.publication = nil
			}
			db := receiptProviderLookup{t: t, err: tc.lookup, updated: time.Unix(100, 0).UTC()}
			receipt := &proofreceipts.Receipt{PublicationJobID: 17, Value: model.ProofReceipt{ID: "receipt", AggregateVerdict: model.ProofVerdictInconclusive}}
			err := live.enqueueDelegatedPublication(t.Context(), db, "candidate", receipt)
			require.ErrorIs(t, err, tc.want)
			require.EqualValues(t, 17, receipt.PublicationJobID)
			require.Equal(t, model.ProofVerdictInconclusive, receipt.Value.AggregateVerdict)
			if !tc.queued {
				require.Empty(t, producer.calls)
				return
			}
			require.Len(t, producer.calls, 1)
			require.Equal(t, jobs.ProofPublicationArgs{
				Delegated: true, Actor: "reviewer", Candidate: "candidate", Receipt: "receipt", Observations: []slug.Slug{"observation"},
				Organization: "acme", Project: "data", Environment: "prod", Provider: &model.GitProviderBinding{Provider: "github", ProviderRepositoryID: "42", CredentialVersion: credentialssvc.RuntimeCredentialVersion("fixture", db.updated)},
			}, producer.calls[0])
		})
	}
}
