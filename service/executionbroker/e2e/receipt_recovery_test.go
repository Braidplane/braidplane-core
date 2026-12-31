package e2e

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	broker "github.com/Braidplane/braidplane-core/service/executionbroker"
	rt "github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

type recoveryPolicy struct {
	origin        postgresreceipt.Origin
	config        pg.Config
	targets       map[slug.Slug]broker.ReceiptTarget
	store         run.RunStore
	denied        atomic.Bool
	interrupt     atomic.Bool
	writes, reads atomic.Int32
	first         atomic.Pointer[broker.ReceiptClaim]
	verifying     chan struct{}
	resume        chan struct{}
	refuseAudit   atomic.Bool
}

func (p *recoveryPolicy) Bind(context.Context, *run.ReplayCheckpoint) (postgresreceipt.Origin, map[slug.Slug]broker.ReceiptBinding, error) {
	bindings := map[slug.Slug]broker.ReceiptBinding{}
	for name, target := range p.targets {
		bindings[name] = broker.ReceiptBinding{Destination: target.Destination, ConcurrencyLimit: 3, QueueCapacity: 5, QueueTimeout: 5 * time.Second}
	}
	return p.origin, bindings, nil
}

func (p *recoveryPolicy) Check(_ context.Context, _ postgres.DBTX, c broker.ReceiptClaim, write bool) error {
	if c.Source != "source" || write && p.denied.Load() {
		return xerror.ReplayUnsafe()
	}
	return nil
}

func (p *recoveryPolicy) Record(ctx context.Context, db postgres.DBTX, c broker.ReceiptClaim, action string) error {
	if p.refuseAudit.Load() {
		return xerror.ExecutionUnavailable()
	}
	if action == "verified" && p.interrupt.Load() {
		p.denied.Store(true)
	}
	_, err := db.Exec(ctx, "INSERT INTO recovery_audit VALUES ($1,$2,$3)", c.Step.String(), c.Generation, action)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}

func (p *recoveryPolicy) ResolveWriter(ctx context.Context, c broker.ReceiptClaim) (pg.Config, broker.ReceiptTarget, broker.ReceiptWrite, error) {
	p.writes.Add(1)
	p.first.CompareAndSwap(nil, &c)
	cp, err := p.store.GetCheckpoint(ctx, c.Organization, "project", "dev", p.origin.Root)
	if err != nil {
		return pg.Config{}, broker.ReceiptTarget{}, broker.ReceiptWrite{}, err
	}
	for _, step := range cp.Pipeline.Steps {
		if step.Slug == c.Step {
			input, _ := cp.Results["read"].Payload()
			cfg := p.config
			cfg.User = "recovery_writer"
			return cfg, p.targets[c.Step], broker.ReceiptWrite{Origin: p.origin, Step: step, Plan: cp.DeploymentResolutionDigest, Input: input}, nil
		}
	}
	return pg.Config{}, broker.ReceiptTarget{}, broker.ReceiptWrite{}, xerror.ReplayUnsafe()
}

func (p *recoveryPolicy) ResolveVerifier(ctx context.Context, c broker.ReceiptClaim) (pg.Config, broker.ReceiptTarget, error) {
	if p.reads.Add(1) == 1 {
		close(p.verifying)
		select {
		case <-p.resume:
		case <-ctx.Done():
			return pg.Config{}, broker.ReceiptTarget{}, xerror.ExecutionUnavailable()
		}
	}
	cfg := p.config
	cfg.User = "recovery_verifier"
	return cfg, p.targets[c.Step], nil
}

type recoverySource struct{ *testutil.FakeQueryExecutor }

func (recoverySource) GetExpectedInputContract(context.Context, slug.Slug, slug.Slug, slug.Slug) (*payload.Contract, error) {
	return &payload.Contract{}, nil
}

type receiptSources struct{ datasourcessvc.Service }

func (receiptSources) FindBySlug(_ context.Context, _, name slug.Slug) (*datasourcessvc.DataSource, error) {
	return &datasourcessvc.DataSource{Slug: name, Type: model.DataSourceTypePostgres, IsActive: true}, nil
}

type noOrdinaryWrites struct{}

func (noOrdinaryWrites) Execute(context.Context, *rt.SinkRuntimeInput) error {
	return xerror.Unexpected()
}

func TestSelectiveReceiptRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	core := e2edb.OpenIsolatedPostgresPool(t, "receipt recovery")
	dest := tenantfixture.OpenDatabase(t)
	ctx, cancel := context.WithTimeout(transportsecurity.WithPlaintext(t.Context()), time.Minute)
	defer cancel()
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
	tx, err := core.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	f := tenantfixture.SeedPipelineBoundary(t, tx, true)
	require.NoError(t, tx.Commit(ctx))
	var org slug.Slug
	require.NoError(t, core.QueryRow(ctx, "SELECT slug FROM organizations WHERE id=$1", f.Org[0]).Scan(&org))
	_, err = core.Exec(ctx, "CREATE TABLE recovery_audit(step text,generation bigint,action text)")
	require.NoError(t, err)
	_, err = dest.Exec(ctx, `CREATE ROLE recovery_writer LOGIN PASSWORD 'fixture-only';
 CREATE ROLE recovery_verifier LOGIN PASSWORD 'fixture-only';
 CREATE SCHEMA braidplane_receipts;
 CREATE TABLE braidplane_receipts.effects_v1(effect_key bytea PRIMARY KEY,evidence_digest bytea NOT NULL);
 CREATE TABLE public.details(id bigint NOT NULL,amount numeric);
 CREATE TABLE public.totals(id bigint NOT NULL,amount numeric);
 GRANT USAGE ON SCHEMA braidplane_receipts TO recovery_writer,recovery_verifier;
 GRANT SELECT ON braidplane_receipts.effects_v1 TO recovery_writer,recovery_verifier;
 GRANT INSERT ON braidplane_receipts.effects_v1,public.details,public.totals TO recovery_writer`)
	require.NoError(t, err)
	txm := postgres.NewTransactionManager(core)
	store := rt.NewRunStore(txm, core, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New())
	cfg := dest.Config().ConnConfig
	policy := &recoveryPolicy{
		origin: postgresreceipt.Origin{Installation: "fixture", Root: "original", Organization: int64(f.Org[0]), Project: int64(f.Project[0]), Environment: int64(f.Environment[0]), Pipeline: int64(f.Specs[0]), Version: int64(f.Versions[0])}, store: store, targets: map[slug.Slug]broker.ReceiptTarget{},
		config: pg.Config{Host: cfg.Host, Port: int(cfg.Port), Database: cfg.Database, Password: "fixture-only", SSLMode: "disable", AllowPrivateHosts: true},
	}
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, name := range []slug.Slug{"details", "totals"} {
		d := postgresreceipt.Destination{Provider: "postgres", Generation: "first"}
		require.NoError(t, dest.QueryRow(ctx, "SELECT oid::text,$1::text::regclass::oid::text FROM pg_database WHERE datname=current_database()", name.String()).Scan(&d.Database, &d.Relation))
		policy.targets[name] = broker.ReceiptTarget{Source: "source", Config: digest, Binding: "rev", Destination: d}
	}
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	makeBroker := func(c crypto.AES256) *broker.Broker {
		b, err := broker.New(txm, c, broker.NewPollerDispatcher(), 15*time.Second, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			return nil, xerror.Unexpected()
		}, nil, testutil.FakeOperationAdmission{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Close()) })
		return b
	}
	worker := makeBroker(cipher)
	policy.verifying = make(chan struct{})
	policy.resume = make(chan struct{})
	authority := &broker.ReceiptRecovery{ReceiptPolicy: policy, Broker: worker}
	worker.SetReceiptAuthority(authority)
	require.NoError(t, worker.Start(ctx, 3))
	pipeline, err := spec.Load("daily.yaml", []byte(`metadata: {slug: pipeline-0, name: Daily}
steps:
  - kind: query
    slug: read
    query:
      data_source_ref: source
      operation_type: sql
      operation_inline: {sql: SELECT id, amount FROM payments}
      output_contract: &rows
        name: amounts
        representation: rows
        fields:
          - {name: id, type: integer, required: true}
          - {name: amount, type: decimal, precision: 38, scale: 2, required: true}
  - kind: sink
    slug: details
    sink:
      input: read
      data_source_ref: source
      operation_type: sql
      operation_inline: {schema: public, table: details}
      input_contract: *rows
      postgres_receipt: insert_v1
      idempotency_class: deduplicated_by_ledger
  - kind: sink
    slug: totals
    sink:
      input: read
      data_source_ref: source
      operation_type: sql
      operation_inline: {schema: public, table: totals}
      input_contract: *rows
      postgres_receipt: grouped_sum_v1
      idempotency_class: deduplicated_by_ledger
`))
	require.NoError(t, err)
	raw, err := json.Marshal(pipeline)
	require.NoError(t, err)
	compiled, id, err := contractplan.Compile(contractplan.Input{Authored: raw, Source: contractplan.Source{Commit: strings.Repeat("a", 40), Path: "daily.yaml"}})
	require.NoError(t, err)
	plan := deploymentplan.Plan{Organization: org, Project: "project", Environment: "dev", TemplateDigest: id, CompiledDigest: id, CompiledPlan: compiled, Pipeline: pipeline}
	for _, step := range pipeline.Steps {
		plan.Targets = append(plan.Targets, deploymentplan.Target{Step: step.Slug, Role: step.Kind, Reference: "source", DataSource: "source", BindingRevision: "rev", ConfigDigest: digest})
	}
	encoded, planID, err := deploymentplan.Encode(plan)
	require.NoError(t, err)
	calls := 0
	amount := "42.50"
	source := recoverySource{&testutil.FakeQueryExecutor{ExecuteInlineFn: func(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any) (*result.ExecutionResult, error) {
		calls++
		return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"id", "amount"}, Rows: []map[string]any{{"id": 1, "amount": json.Number(amount)}}, RowCount: 1}, 0, nil), nil
	}}}
	runner := func(c crypto.AES256) *rt.Runner {
		r, err := rt.NewRunner(source, clock.New(), store, receiptSources{}, noOrdinaryWrites{}, rt.WithReceiptRecovery(&broker.ReceiptRecovery{ReceiptPolicy: policy, Broker: makeBroker(c)}))
		require.NoError(t, err)
		return r
	}
	version := policy.origin.Version
	request := rt.RunRequest{OrgSlug: org, ProjectSlug: "project", EnvironmentSlug: "dev", RunSlug: "original", PipelineVersionID: version, DeploymentPlan: encoded, DeploymentResolutionDigest: planID}
	initial := runner(lostReceiptReply{cipher})
	denied := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	_, err = initial.Run(denied, request)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls)
	original, err := initial.Run(ctx, request)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.Equal(t, "failed", original.Metadata.Status)
	require.Equal(t, []run.ReceiptStep{{Step: "details", State: "verification_available"}, {Step: "totals", State: "unvisited"}}, original.Timeline.ReceiptSteps)
	amount = "999.99"
	r := runner(cipher)
	recoverRun := func(from, to string) (*rt.RunOutcome, error) {
		return r.Recover(ctx, rt.ReplayRequest{OrgSlug: org, ProjectSlug: "project", EnvironmentSlug: "dev", SourceRunSlug: from, ReplayRunSlug: to, InputMode: rt.ReplayInputModePinned, PipelineVersionID: version})
	}
	policy.refuseAudit.Store(true)
	_, err = recoverRun("original", "unavailable-audit")
	require.Error(t, err)
	require.Zero(t, policy.reads.Load())
	policy.refuseAudit.Store(false)
	policy.interrupt.Store(true)
	type attempt struct {
		out *rt.RunOutcome
		err error
	}
	finished := make(chan attempt, 1)
	go func() { out, e := recoverRun("original", "interrupted"); finished <- attempt{out, e} }()
	select {
	case <-policy.verifying:
	case early := <-finished:
		t.Fatalf("verification did not start: %v", early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = recoverRun("original", "contender")
	require.Error(t, err)
	require.EqualValues(t, 1, policy.reads.Load())
	stale := *policy.first.Load()
	require.Error(t, txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error { return authority.Check(ctx, db, stale, true) }))
	stale.Generation++
	stale.Organization = "another-tenant"
	require.Error(t, txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error { return authority.Check(ctx, db, stale, false) }))
	close(policy.resume)
	completed := <-finished
	interrupted, err := completed.out, completed.err
	require.Error(t, err)
	require.NotNil(t, interrupted)
	require.True(t, policy.denied.Load(), "%v", err)
	require.EqualValues(t, 1, policy.writes.Load())
	policy.denied.Store(false)
	_, err = recoverRun("interrupted", "interrupted-again")
	require.Error(t, err)
	require.True(t, policy.denied.Load())
	policy.denied.Store(false)
	policy.interrupt.Store(false)
	// Losing evidence for a recorded success must block every pending sibling.
	_, err = dest.Exec(ctx, "REVOKE SELECT ON braidplane_receipts.effects_v1 FROM recovery_verifier")
	require.NoError(t, err)
	blocked, err := recoverRun("interrupted-again", "blocked")
	require.Error(t, err)
	require.EqualValues(t, 1, policy.writes.Load())
	require.Equal(t, []run.ReceiptStep{{Step: "details", State: "blocked", Refusal: "unconfirmed"}, {Step: "totals", State: "unvisited"}}, blocked.Timeline.ReceiptSteps)
	_, err = dest.Exec(ctx, "GRANT SELECT ON braidplane_receipts.effects_v1 TO recovery_verifier")
	require.NoError(t, err)
	recovered, err := recoverRun("blocked", "recovered")
	require.NoError(t, err)
	require.Equal(t, "succeeded", recovered.Metadata.Status)
	require.Equal(t, []run.ReceiptStep{{Step: "details", State: "confirmed"}, {Step: "totals", State: "confirmed"}}, recovered.Timeline.ReceiptSteps)
	require.Equal(t, "original", *recovered.Metadata.ReplayOfRunSlug)
	require.Equal(t, 1, calls)
	require.EqualValues(t, 2, policy.writes.Load())
	require.EqualValues(t, 4, policy.reads.Load())
	var count int
	var total string
	require.NoError(t, dest.QueryRow(ctx, "SELECT (SELECT count(*) FROM details),amount::text FROM totals").Scan(&count, &total))
	require.Equal(t, 1, count)
	require.Equal(t, "42.50", total)
	require.NoError(t, dest.QueryRow(ctx, "SELECT count(*) FROM braidplane_receipts.effects_v1").Scan(&count))
	require.Equal(t, 2, count)
	require.NoError(t, core.QueryRow(ctx, "SELECT count(*) FROM pipeline_incremental_checkpoints WHERE observed_run_slug IN ('original','interrupted','interrupted-again','blocked','recovered')").Scan(&count))
	require.Zero(t, count)
	retained, err := store.Get(ctx, org, "project", "dev", "original")
	require.NoError(t, err)
	require.Equal(t, "failed", retained.Status)
	require.Equal(t, original.Timeline.ReceiptSteps, retained.ReceiptSteps)
	require.Equal(t, original.Timeline.Failure.Step, retained.Failure.Step)
	_, err = core.Exec(ctx, "DELETE FROM pipeline_checkpoint WHERE run_slug='original'")
	require.NoError(t, err)
	_, err = recoverRun("blocked", "expired")
	require.ErrorIs(t, err, run.ErrReplayCheckpointNotFound)
	require.Contains(t, xerror.PublicDetail(err), "expired")
	require.EqualValues(t, 4, policy.reads.Load())
	require.EqualValues(t, 2, policy.writes.Load())
}
