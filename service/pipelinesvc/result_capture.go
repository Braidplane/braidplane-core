package pipelinesvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/jackc/pgx/v5"
)

type resultOperation struct {
	Source, Operation                slug.Slug
	Role, Revision, Digest, Resolved string
}
type resultEvidence struct {
	State                                           string `json:"state"`
	Effect, Attempt, Schema, Plan, Payload, Receipt string
	Version                                         int64
	Operations                                      map[slug.Slug]resultOperation
	Bindings                                        []deploymentplan.Target
	Count, Bytes                                    int
	Reused                                          bool
}

func resultScope(i *pipelineruntime.SinkRuntimeInput) dbgen.LockPipelineResultParams {
	return dbgen.LockPipelineResultParams{Org: i.OrgSlug.String(), Project: i.ProjectSlug.String(), Environment: i.EnvironmentSlug.String(), Pipeline: i.PipelineSlug.String(), Attempt: i.RunSlug}
}

func prepareProjection(i *pipelineruntime.SinkRuntimeInput, p resultcapture.Policy, empty bool) (resultEvidence, *resultcapture.Write, error) {
	o, required := p.Outputs[i.SinkStepSlug.String()]
	var e resultEvidence
	if !required {
		return e, nil, nil
	}
	if p.Validate() != nil || i.ArtifactDelivery || i.SinkBackend != model.SinkBackendDB || !i.ResultPostgres || i.ResultVersion <= 0 || i.ResultPlan == "" || i.ReplayIdentity == "" || i.OperationSnapshot == nil || i.BindingRevision == "" || !i.IdempotencyClass.IsReplaySafe() {
		return e, nil, resultcapture.ErrInvalid
	}
	// Reject an unsupported mapping before claiming an effect, even on empty input.
	raw, err := queriessvc.ExtractQueryStatement(i.OperationSnapshot.Data)
	var statement struct {
		SQL  string `json:"sql"`
		Type string `json:"type"`
	}
	if err != nil || json.Unmarshal(raw, &statement) != nil || statement.Type != "postgres" || statement.SQL != o.Statement() {
		return e, nil, resultcapture.ErrInvalid
	}
	e = resultEvidence{State: "staged", Version: i.ResultVersion, Plan: i.ResultPlan, Effect: i.ReplayIdentity, Attempt: i.RunSlug, Schema: resultcapture.Digest(p.Outputs), Bindings: i.ResultTargets, Operations: map[slug.Slug]resultOperation{}}
	for step, op := range i.ResultOperations {
		if op.Digest == "" || op.DataSource == "" || op.Revision == "" {
			return e, nil, resultcapture.ErrInvalid
		}
		e.Operations[step] = resultOperation{op.DataSource, op.Slug, op.Role, op.Revision, op.Digest, resultcapture.Digest(op.Content)}
	}
	if e.Operations[i.SinkStepSlug].Source != i.SinkDataSourceSlug || len(e.Bindings) == 0 {
		return e, nil, resultcapture.ErrInvalid
	}
	if empty {
		e.State = "no_op"
		return e, nil, nil
	}
	_, rows, err := pipelinerun.ContractData(i.SourceResult)
	if err != nil {
		return e, nil, resultcapture.ErrInvalid
	}
	data, err := o.Canonical(rows)
	if err != nil {
		return e, nil, err
	}
	e.Count = len(rows)
	e.Bytes = len(data)
	e.Payload = resultcapture.Digest(json.RawMessage(data))
	scope := resultScope(i)
	scope.Attempt = i.ReplayIdentity
	key := resultcapture.Digest([]any{scope, p.Set, i.SinkStepSlug})
	evidence := e
	evidence.Attempt = i.ReplayIdentity
	e.Receipt = resultcapture.Digest([]any{key, evidence})
	return e, &resultcapture.Write{Output: o, Key: key, Digest: e.Receipt, Payload: data, Count: e.Count}, nil
}

func recordResult(ctx context.Context, q *dbgen.Queries, k dbgen.LockPipelineResultParams, step string, e resultEvidence, data []byte) error {
	entry, err := json.Marshal(e)
	if err != nil {
		return resultcapture.ErrInvalid
	}
	n, err := q.RecordPipelineResult(ctx, dbgen.RecordPipelineResultParams{Org: k.Org, Project: k.Project, Environment: k.Environment, Pipeline: k.Pipeline, Attempt: k.Attempt, Output: step, Entry: entry, Stage: data != nil, RowsData: data})
	if err != nil || n != 1 {
		return xerror.Unexpected().Detail("could not record pipeline result evidence")
	}
	return nil
}

func (s sinkEffectLedgerService) PrepareResult(ctx context.Context, i *pipelineruntime.SinkRuntimeInput, empty bool) (*resultcapture.Write, error) {
	var w *resultcapture.Write
	k := resultScope(i)
	step := i.SinkStepSlug.String()
	err := authorization.RunQueuedPublication(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, tx postgres.DBTX) error {
		q := dbgen.New(tx)
		r, err := q.LockPipelineResult(ctx, k)
		if xerror.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return xerror.Unexpected().Detail("cannot check result policy")
		}
		var p resultcapture.Policy
		var entries map[string]resultEvidence
		if json.Unmarshal(r.Policy, &p) != nil || json.Unmarshal(r.Manifest, &entries) != nil {
			return resultcapture.ErrInvalid
		}
		if _, ok := p.Outputs[step]; !ok {
			return nil
		}
		if !r.VersionID.Valid || r.VersionID.Int64 != i.ResultVersion {
			return resultcapture.ErrInvalid
		}
		e, write, err := prepareProjection(i, p, empty)
		if err != nil {
			return err
		}
		if !validOrigin(ctx, q, k, step, e, write) {
			return resultcapture.ErrInvalid
		}
		w = write
		if w != nil {
			w.Project, w.Environment, w.Pipeline, w.Attempt = k.Project, k.Environment, k.Pipeline, k.Attempt
			w.Step, w.Source = step, i.SinkDataSourceSlug.String()
			w.Check = func(ctx context.Context) error { return s.checkResult(ctx, i, w, false) }
		}
		if prior, ok := entries[step]; ok {
			if w != nil && prior.State == "confirmed" {
				w.ReconcileOnly = true
			}
			if prior.Receipt != e.Receipt || prior.Effect != e.Effect {
				return resultcapture.ErrInvalid
			}
			return nil
		}
		count, size := e.Count, e.Bytes
		for _, other := range entries {
			count += other.Count
			size += other.Bytes
		}
		if count > p.MaxRows || size > p.MaxBytes {
			return resultcapture.ErrInvalid
		}
		var data []byte
		if w != nil {
			data = w.Payload
		}
		return recordResult(ctx, q, k, step, e, data)
	})
	return w, err
}

func (s sinkEffectLedgerService) ConfirmResult(ctx context.Context, i *pipelineruntime.SinkRuntimeInput, w *resultcapture.Write) error {
	return s.checkResult(ctx, i, w, true)
}

func (s sinkEffectLedgerService) checkResult(ctx context.Context, i *pipelineruntime.SinkRuntimeInput, w *resultcapture.Write, confirm bool) error {
	return authorization.RunQueuedPublication(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, tx postgres.DBTX) error {
		q := dbgen.New(tx)
		k := resultScope(i)
		r, err := q.LockPipelineResult(ctx, k)
		var entries map[string]resultEvidence
		if err != nil || json.Unmarshal(r.Manifest, &entries) != nil {
			return resultcapture.ErrInvalid
		}
		step := i.SinkStepSlug.String()
		e := entries[step]
		if e.Receipt == "" || e.Receipt != w.Digest || !validOrigin(ctx, q, k, step, e, nil) {
			return resultcapture.ErrInvalid
		}
		if !confirm || e.State == "confirmed" {
			return nil
		}
		if !w.Confirmed {
			return resultcapture.ErrInvalid
		}
		e.State = "confirmed"
		e.Reused = w.Reused
		return recordResult(ctx, q, k, step, e, nil)
	})
}

// A recovery may reach a required step for the first time. For a step already
// staged, the destination receipt must also match the original Core evidence.
func validOrigin(ctx context.Context, q *dbgen.Queries, k dbgen.LockPipelineResultParams, step string, e resultEvidence, w *resultcapture.Write) bool {
	if e.Effect == k.Attempt {
		return true
	}
	k.Attempt = e.Effect
	raw, err := q.LockPipelineResultOrigin(ctx, dbgen.LockPipelineResultOriginParams(k))
	var entries map[string]resultEvidence
	if err != nil || json.Unmarshal(raw, &entries) != nil {
		return false
	}
	prior, ok := entries[step]
	if w != nil && prior.State == "confirmed" {
		w.ReconcileOnly = true
	}
	return !ok || prior.Effect == e.Effect && prior.Receipt == e.Receipt
}
