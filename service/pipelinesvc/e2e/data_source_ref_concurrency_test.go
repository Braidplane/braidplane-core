package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
)

func TestDataSourceRefCapabilityExpansionSerializesWithRebind(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	const refSlug = "acme-postgres"
	actor := model.SystemEventActor()
	read := model.DataSourceRefCapabilityPipelineSource
	write := model.DataSourceRefCapabilityPipelineSink

	for _, mode := range []string{"legacy", "reviewed"} {
		for _, first := range []string{"expansion", "rebind"} {
			name := slug.Slug(mode + "-" + first)
			t.Run(name.String(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				org, project := slug.Slug("reference-expansion-"+name.String()), defaultProjectSlug
				fixture := newDeploymentPreviewFixture(t, org, project)
				pipeline := pipelineDeploymentIntegrationPipeline(name, "Synthetic expansion")
				pipeline.Steps[0].Query.OutputContract = pipelineFixtureContract()
				pipeline.Steps[0].Query.OperationRef = ""
				pipeline.Steps[0].Query.OperationInline = map[string]any{"sql": "SELECT 1"}
				pipeline.Steps = append(pipeline.Steps, pipelinespec.Step{
					Kind: "sink", Slug: "store", Sink: &pipelinespec.SinkSpec{
						Input: &pipelinespec.StepInput{FromStep: pipeline.Steps[0].Slug}, DataSourceSlug: refSlug,
						InputContract: pipelineFixtureContract(), OperationType: "sql", OperationRef: "save-orders", IdempotencyClass: pipelinespec.SinkIdempotencyClassNaturallyIdempotent,
					},
				})
				materializePipelines(t, ctx, fixture.store, org, project, pipeline)
				initial, err := fixture.refs.CreateDataSourceRef(ctx, org, project, name, model.NewDataSourceRef{
					Slug: refSlug, Name: "Shared reference", DataSourceType: model.DataSourceTypePostgres,
					RequiredCapabilities: []model.DataSourceRefCapability{read},
				}, actor)
				require.NoError(t, err)
				bind := func(ctx context.Context, env, source slug.Slug) error {
					_, err := fixture.refs.UpsertEnvironmentBinding(ctx, org, project, name, env, refSlug, model.UpsertDataSourceBinding{DataSourceSlug: source}, actor)
					return err
				}
				require.NoError(t, bind(ctx, "dev", "dev-warehouse"))
				require.NoError(t, bind(ctx, "prod", "prod-warehouse"))
				expand := func(ctx context.Context) error {
					_, err := fixture.refs.SyncPipelineDataSourceRefs(ctx, org, project, pipeline, actor)
					return err
				}
				expansionCtx := ctx
				expansionError := datasourcessvc.ErrDataSourceReadOnly
				if mode == "reviewed" {
					_, _, err := queries.New().Create(ctx, fixture.pool, org, "dev-warehouse", &queries.CreateParams{
						Slug: "save-orders", Name: "Save orders", Data: json.RawMessage(`{"statement":"synthetic-write"}`),
					})
					require.NoError(t, err)
					spec, err := fixture.store.FindSpec(ctx, org, project, name)
					require.NoError(t, err)
					req := pipelinesvc.DeployPipelineRequest{
						SpecHash: *spec.CurrentVersionSpecHash,
						PreviewAccess: func(context.Context, slug.Slug, slug.Slug, bool) error {
							return nil
						},
					}
					preview, err := fixture.svc.PreviewDeployment(ctx, org, project, "dev", name, req)
					require.NoError(t, err)
					req.PreviewDigest, req.ExpectedRevision = &preview.Digest, &preview.DeploymentRevision
					expand = func(ctx context.Context) error {
						_, err := fixture.svc.Deploy(ctx, org, project, "dev", name, actor, req)
						return err
					}
					expansionCtx = postgres.WithConsistentSnapshot(ctx)
					expansionError = pipelinesvc.ErrDeploymentPreviewStale
				}
				rebind := func(ctx context.Context) error { return bind(ctx, "prod", "read-only") }

				wantCapabilities, wantTarget := []model.DataSourceRefCapability{read, write}, slug.Slug("prod-warehouse")
				if first == "expansion" {
					require.ErrorIs(t, runConcurrentReferenceWrites(t, fixture, expansionCtx, expand, ctx, rebind, false), datasourcessvc.ErrDataSourceReadOnly)
				} else {
					// Reviewed confirmation rejects held locks. Commit the rebind after
					// confirmation has taken its snapshot to check the row version guard.
					require.ErrorIs(t, runConcurrentReferenceWrites(t, fixture, ctx, rebind, expansionCtx, expand, mode == "reviewed"), expansionError)
					wantCapabilities, wantTarget = []model.DataSourceRefCapability{read}, "read-only"
				}
				ref, err := fixture.refs.GetDataSourceRef(ctx, org, project, name, refSlug)
				require.NoError(t, err)
				require.ElementsMatch(t, wantCapabilities, ref.RequiredCapabilities)
				if first == "rebind" {
					require.Equal(t, initial.UpdatedAt, ref.UpdatedAt)
				}
				prod, err := fixture.refs.GetEnvironmentBinding(ctx, org, project, name, "prod", refSlug)
				require.NoError(t, err)
				require.Equal(t, wantTarget, prod.DataSourceSlug)
				dev, err := fixture.refs.GetEnvironmentBinding(ctx, org, project, name, "dev", refSlug)
				require.NoError(t, err)
				require.Equal(t, slug.Slug("dev-warehouse"), dev.DataSourceSlug)
				if mode == "reviewed" {
					_, err := fixture.svc.GetDeployment(ctx, org, project, "dev", name)
					if first == "expansion" {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, pipelinesvc.ErrPipelineDeploymentNotFound)
					}
				}
			})
		}
	}
}

func TestDataSourceRebindRequiresConfirmationWhenEnvironmentBecomesProtected(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	org, project := slug.Slug("reference-binding-protection"), defaultProjectSlug
	name, ref, env := slug.Slug("sync"), slug.Slug("acme-postgres"), slug.Slug("prod")
	fixture := newDeploymentPreviewFixture(t, org, project)
	pipeline := pipelineDeploymentIntegrationPipeline(name, "Synthetic rebind")
	materializePipelines(t, ctx, fixture.store, org, project, pipeline)
	actor := model.SystemEventActor()
	_, err := fixture.refs.SyncPipelineDataSourceRefs(ctx, org, project, pipeline, actor)
	require.NoError(t, err)
	_, err = fixture.refs.UpsertEnvironmentBinding(ctx, org, project, name, env, ref, model.UpsertDataSourceBinding{DataSourceSlug: "prod-warehouse"}, actor)
	require.NoError(t, err)

	protect := func(ctx context.Context) error {
		return fixture.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
			if err := datasourcerefs.NewRepository().LockDataSourceRef(ctx, db, org, project, name, ref); err != nil {
				return err
			}
			_, err := db.Exec(ctx, `UPDATE environments e SET protected = true
				FROM organizations o WHERE e.organization_id = o.id AND o.slug = $1 AND e.slug = $2`, org, env)
			return err
		})
	}
	rebind := func(ctx context.Context) error {
		_, err := fixture.refs.UpsertEnvironmentBinding(ctx, org, project, name, env, ref, model.UpsertDataSourceBinding{DataSourceSlug: "replacement"}, actor)
		return err
	}
	require.ErrorIs(t, runConcurrentReferenceWrites(t, fixture, ctx, protect, ctx, rebind, false), protectedenv.ErrConfirmationRequired)
	binding, err := fixture.refs.GetEnvironmentBinding(ctx, org, project, name, env, ref)
	require.NoError(t, err)
	require.Equal(t, slug.Slug("prod-warehouse"), binding.DataSourceSlug)
}

func runConcurrentReferenceWrites(t *testing.T, fixture deploymentPreviewFixture, firstCtx context.Context, first func(context.Context) error, secondCtx context.Context, second func(context.Context) error, secondAfterCommit bool) error {
	t.Helper()
	secondCtx, cancelSecond := context.WithCancel(secondCtx)
	defer cancelSecond()
	done := make(chan error, 1)
	firstFinished := make(chan struct{})
	var secondRunning bool
	firstErr := fixture.txm.RunInTx(firstCtx, func(ctx context.Context, db postgres.DBTX) error {
		var firstPID int32
		if err := db.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&firstPID); err != nil {
			return err
		}
		if err := first(ctx); err != nil {
			return err
		}
		started := make(chan int32, 1)
		secondRunning = true
		go func() {
			done <- fixture.txm.RunInTx(secondCtx, func(ctx context.Context, db postgres.DBTX) error {
				var pid int32
				if err := db.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
					return err
				}
				started <- pid
				if secondAfterCommit {
					select {
					case <-firstFinished:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return second(ctx)
			})
		}()
		select {
		case secondPID := <-started:
			if secondAfterCommit {
				return nil
			}
			// Commit only after PostgreSQL reports that the second writer is waiting on the first.
			waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
			defer cancelWait()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				var blocked bool
				if err := fixture.pool.QueryRow(waitCtx, "SELECT $1::integer = ANY(pg_blocking_pids($2))", firstPID, secondPID).Scan(&blocked); err != nil {
					return fmt.Errorf("check whether the second writer is blocked: %w", err)
				}
				if blocked {
					return nil
				}
				select {
				case <-ticker.C:
				case <-waitCtx.Done():
					return fmt.Errorf("second writer did not block: %w", waitCtx.Err())
				}
			}
		case err := <-done:
			secondRunning = false
			if err != nil {
				return fmt.Errorf("second writer exited before the first committed: %w", err)
			}
			return xerror.Unexpected().Detail("second writer committed before the first")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if firstErr != nil {
		cancelSecond()
	}
	close(firstFinished)
	var secondErr error
	if secondRunning {
		secondErr = <-done
	}
	require.NoError(t, firstErr)
	return secondErr
}
