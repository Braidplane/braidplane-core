package pipelinesvc

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// ResultSelection is a server-side pin, never a permission. The consumer must
// check the current publication and its projection against the locked manifest.
type ResultSelection struct {
	Organization, Project, Environment, Pipeline, Attempt slug.Slug
	ID                                                    uuid.UUID
	Schema                                                string
}
type ResultReader struct {
	Transactions postgres.TransactionManager
	Permissions  authorization.Service
	Resolve      func(context.Context, postgres.DBTX, ResultSelection, json.RawMessage, resultcapture.Policy) (authorization.ApplicationAccess, error)
}

// Release returns the private input to an authorized application evaluator.
// Tool and HTTP responses must use their own declared projections.
func (s ResultReader) Release(ctx context.Context, k ResultSelection) (json.RawMessage, error) {
	denied := authorization.ErrApplicationUnavailable
	if s.Transactions == nil || s.Resolve == nil || s.Permissions == nil || k.ID == uuid.Nil || k.Schema == "" {
		return nil, denied
	}
	key := dbgen.CurrentPipelineResultParams{Org: k.Organization.String(), Project: k.Project.String(), Environment: k.Environment.String(), Pipeline: k.Pipeline.String(), Attempt: k.Attempt.String(), ResultID: pgtype.UUID{Bytes: k.ID, Valid: true}}
	var data []byte
	ctx = postgres.ForkTransactionChecks(postgres.WithoutTransaction(ctx))
	err := s.Transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		q := dbgen.New(tx)
		pinned, err := q.CurrentPipelineResult(ctx, key)
		var policy resultcapture.Policy
		if err != nil || json.Unmarshal(pinned.Policy, &policy) != nil || policy.Validate() != nil || resultcapture.Digest(policy.Outputs) != k.Schema {
			return denied
		}
		access, err := s.Resolve(ctx, tx, k, pinned.Manifest, policy)
		if err != nil || !access.AllowsLiveRead() || access.Organization != k.Organization || access.Project.Target.Slug != k.Project || access.Environment.Target.EnvironmentSlug != k.Environment {
			return denied
		}
		found := false
		for _, a := range access.Attempts {
			if a.Run.Target.Slug == k.Attempt && a.Producer.Target.Slug == k.Pipeline && a.Mode == "ordinary" {
				found = coversResult(a, k, policy, pinned.Manifest)
			}
		}
		if !found || access.CheckCurrent(ctx, s.Transactions, s.Permissions) != nil {
			return denied
		}
		data, err = q.ReleasePipelineResult(ctx, dbgen.ReleasePipelineResultParams(key))
		if err != nil || !verifiedPayloads(data, policy, pinned.Manifest) {
			return denied
		}
		return nil
	})
	if err != nil || ctx.Err() != nil {
		return nil, denied
	}
	return data, nil
}

// A resolver cannot omit a saved operation or source from the current checks.
func coversResult(a authorization.ApplicationAttempt, k ResultSelection, p resultcapture.Policy, manifest []byte) bool {
	var entries map[string]resultEvidence
	if json.Unmarshal(manifest, &entries) != nil || len(entries) != len(p.Outputs) {
		return false
	}
	for step := range p.Outputs {
		e := entries[step]
		if e.State != "confirmed" || e.Attempt != k.Attempt.String() || e.Schema != k.Schema || len(e.Operations) == 0 {
			return false
		}
		for _, op := range e.Operations {
			if !slices.ContainsFunc(a.Bindings, func(b authorization.ApplicationBinding) bool {
				return b.Source.Target.Slug == op.Source && b.Query.Target.Slug == op.Operation
			}) {
				return false
			}
		}
		for _, target := range e.Bindings {
			if !slices.ContainsFunc(a.Bindings, func(b authorization.ApplicationBinding) bool { return b.Source.Target.Slug == target.DataSource }) && !slices.ContainsFunc(a.Sources, func(s authorization.ApplicationTarget) bool { return s.Target.Slug == target.DataSource }) {
				return false
			}
		}
	}
	return true
}

func verifiedPayloads(data []byte, p resultcapture.Policy, manifest []byte) bool {
	var entries map[string]resultEvidence
	var outputs map[string][]map[string]any
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if d.Decode(&outputs) != nil || len(outputs) != len(p.Outputs) || json.Unmarshal(manifest, &entries) != nil {
		return false
	}
	count, size := 0, 0
	for step, o := range p.Outputs {
		rows := outputs[step]
		b, err := o.Canonical(rows)
		e := entries[step]
		if err != nil || len(rows) != e.Count || resultcapture.Digest(json.RawMessage(b)) != e.Payload {
			return false
		}
		count += len(rows)
		size += len(b)
	}
	return count <= p.MaxRows && size <= p.MaxBytes
}
