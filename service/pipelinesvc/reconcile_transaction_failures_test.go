package pipelinesvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

type verifiedReconcileSource struct{ fakeReconcileGitSourceResolver }

func (verifiedReconcileSource) SupportsDelegatedProjectSource() bool { return true }

func TestReconciliationStopsBeforeDelegatedCapture(t *testing.T) {
	t.Parallel()
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "org", User: "alice"}, authorization.DelegationScopeKeys(authorization.SourceDelegatedUser), func(context.Context, postgres.DBTX) error { return nil })
	for _, stage := range []string{"missing verifier", "verification", "snapshot"} {
		t.Run(stage, func(t *testing.T) {
			tx := &recordingPipelineGitTxManager{}
			cleaned, verified, applied := false, false, false
			source := &pipelinegit.Source{RepoStore: &fakeRepoStore{}, PipelineDir: "pipelines", Cleanup: func() { cleaned = true }}
			if stage != "missing verifier" {
				source.VerifyTransaction = func(context.Context, postgres.DBTX) error {
					verified = true
					if stage == "verification" {
						return context.Canceled
					}
					return nil
				}
			}
			svc := &service{
				txm: tx, gitSourceResolver: verifiedReconcileSource{fakeReconcileGitSourceResolver{resolveFn: func(context.Context, slug.Slug, pipelinegit.SourceRequest) (*pipelinegit.Source, error) {
					return source, nil
				}}},
				pipelineStore: &fakeServicePipelineStore{reconcileFromGitFn: func(context.Context, slug.Slug, slug.Slug, repostore.RepoStore, ReconcileFromGitParams) (*ReconcileFromGitResult, error) {
					require.True(t, verified)
					applied = true
					return nil, context.Canceled
				}},
			}
			require.True(t, ServiceWithLogging{_base: svc}.SupportsDelegatedReconciliation())
			result, err := svc.ReconcilePipelines(ctx, "org", "ops", "alice", model.UserEventActor("alice"), ReconcilePipelinesRequest{DryRun: true, CaptureResult: func(context.Context, *ReconcilePipelinesResult) error { t.Fatal("captured failed preview"); return nil }})
			require.Nil(t, result)
			require.True(t, cleaned)
			require.Equal(t, stage == "snapshot", applied)
			if stage == "missing verifier" {
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				require.Zero(t, tx.calls)
			} else {
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, tx.rollbackErr, context.Canceled)
			}
		})
	}
}

type failedReconcileEventCommit struct{ fakePipelineStoreTxManager }

func (m failedReconcileEventCommit) RunInTx(ctx context.Context, write func(context.Context, postgres.DBTX) error) error {
	if err := m.fakePipelineStoreTxManager.RunInTx(ctx, write); err != nil {
		return err
	}
	return context.Canceled
}

func TestReconciliationEventCommitFailurePreservesSkippedPaths(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"drift_reset", "synced", "deleted"} {
		t.Run(operation, func(t *testing.T) {
			events := &fakePipelineEventRecorder{}
			change := &ReconcileFromGitResult{Skipped: 1, SkippedPipelines: []ReconcileFromGitSkipped{{PipelineSlug: "keep", SourcePath: new("keep.yaml"), Reason: "filtered"}}}
			if operation == "deleted" {
				change.DeletedPipelines = []ReconcileFromGitDeleted{{PipelineSlug: "old"}}
			} else {
				change.SyncedPipelines = []ReconcileFromGitSynced{{PipelineSlug: "daily", SpecHash: "new"}}
				if operation == "drift_reset" {
					change.ResetDriftedPipelines = []ReconcileFromGitReset{{PipelineSlug: "daily", PreviousSpecHash: "old", AppliedSpecHash: "new"}}
				}
			}
			svc := service{txm: failedReconcileEventCommit{}, eventProducer: eventtest.NewProducer(events), pipelineStore: &fakeServicePipelineStore{reconcileFromGitFn: func(context.Context, slug.Slug, slug.Slug, repostore.RepoStore, ReconcileFromGitParams) (*ReconcileFromGitResult, error) {
				return change, nil
			}}}
			result, err := svc.reconcilePipelineSnapshot(t.Context(), "org", "ops", model.UserEventActor("alice"), ReconcilePipelinesRequest{}, &pipelinegit.Source{RepoStore: &fakeRepoStore{}, DataSourceSlug: "git"}, "pipelines")
			require.ErrorIs(t, err, context.Canceled)
			require.Len(t, events.calls, 1)
			require.Equal(t, operation, events.calls[0].Metadata["reconcile_result"])
			require.NotNil(t, result)
			require.Equal(t, []ReconcilePipelinesSkippedPipeline{{PipelineSlug: "keep", SourcePath: new("keep.yaml"), Reason: "filtered"}}, result.Skipped)
		})
	}
}
