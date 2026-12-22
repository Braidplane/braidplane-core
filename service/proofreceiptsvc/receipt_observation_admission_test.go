package proofreceiptsvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/proofobservations"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/proofevidencesvc"
)

type receiptPolicyRow struct {
	postgres.DBTX
	t      *testing.T
	worker string
	raw    []byte
}

func (r receiptPolicyRow) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	require.Equal(r.t, []any{slug.Slug("acme"), slug.Slug("data"), slug.Slug("prod")}, args)
	return r
}

func (r receiptPolicyRow) Scan(dest ...any) error {
	*dest[3].(*string) = "policy"
	*dest[4].(*bool) = true
	*dest[5].(*string) = r.worker
	*dest[6].(*[]byte) = r.raw
	return nil
}

func TestReceiptObservationRejectsInvalidReviewBeforeDispatch(t *testing.T) {
	t.Parallel()
	settings := ObservationPolicySettings{Enabled: true, TimeoutSeconds: 10, EvidenceTTLSeconds: 120, MaxRequests: 10, MaxRows: 100, MaxBytes: 4096}
	raw, err := json.Marshal(observationPolicy(settings, "policy"))
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	for _, stage := range []string{"worker", "candidate", "bindings", "step", "connector", "audit"} {
		t.Run(stage, func(t *testing.T) {
			s, repo, _, _, _ := newOperationalFixture(t)
			db := receiptPolicyRow{t: t, worker: proofevidencesvc.ManagedExecutorIdentity, raw: raw}
			step := slug.Slug("extract")
			target := proofevidence.MetadataPlan{ConnectorType: model.DataSourceTypePostgres}
			switch stage {
			case "worker":
				db.worker = "other"
			case "candidate":
				repo.target.CanonicalSpec = json.RawMessage("{")
			case "bindings":
				s.base.bindings = receiptInputFailure{}
			case "step":
				step = "missing"
			case "connector":
				target.ConnectorType = model.DataSourceTypeUnknown
			}
			audits := 0
			events := eventrecorder.New(observationAuditStore{create: func(_ context.Context, p eventssvc.CreateEventParams) (*model.Event, error) {
				audits++
				if stage == "audit" {
					return nil, xerror.Unexpected()
				}
				require.Equal(t, false, p.Metadata["accepted"])
				return &model.Event{Slug: p.Slug}, nil
			}})
			ledger, err := proofevidencesvc.NewLedger(testutil.FakeTransactionManager{Tx: db}, proofobservations.New(), cipher, events)
			require.NoError(t, err)
			live := &LiveCompiler{base: s.base, ledger: ledger, events: events}
			if stage == "audit" || stage == "worker" {
				view, err := live.GetObservationPolicy(t.Context(), receiptEvidenceScope, "reviewer")
				require.Nil(t, view)
				if stage == "audit" {
					require.ErrorIs(t, err, ErrObservationAuditUnavailable)
					require.Equal(t, 1, audits)
					return
				}
				require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
			}
			preview, err := live.PrepareObservationReview(t.Context(), receiptEvidenceScope, "reviewer", "candidate-1", step, target, json.RawMessage(`{}`))
			require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
			require.Nil(t, preview)
			require.Equal(t, 1, audits)
			require.Empty(t, repo.created)
		})
	}
}

func TestReceiptObservationRejectsUnboundMetadata(t *testing.T) {
	t.Parallel()
	s, repo, _, selection, now := newOperationalFixture(t)
	live := &LiveCompiler{base: s.base}
	preview, err := live.PrepareObservationReview(t.Context(), receiptEvidenceScope, "reviewer", "candidate-1", "extract", proofevidence.MetadataPlan{}, json.RawMessage("{"))
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
	require.Nil(t, preview)
	claims, err := live.evaluateCurrent(t.Context(), selection.Candidate, "candidate-1", []slug.Slug{"job"})
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
	require.Empty(t, claims)
	require.Empty(t, repo.created)
	claim, err := observationClaim(&proofevidencesvc.ReceiptObservation{}, now)
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
	require.Empty(t, claim.Evidence)
	source := &datasources.DataSource{Slug: "source", Type: model.DataSourceTypePostgres, Credential: &datasources.CredentialMetadata{Slug: "fixture", Status: "active", UpdatedAt: now}}
	require.False(t, credentialMatches(source, proofevidence.Request{ConnectorType: source.Type, DataSourceSlug: source.Slug, CredentialDataSourceSlug: source.Slug, CredentialVersion: "fixture/" + now.Format(time.RFC3339Nano)}, now))
	require.False(t, boundTargetMatches(nil, proofevidence.MetadataPlan{}))
	require.False(t, boundTargetMatches(source, proofevidence.MetadataPlan{}))
	_, err = buildObservationPreview(&proofobservations.Policy{}, receiptEvidenceScope, "reviewer", "candidate-1", selection.Candidate, "/steps/extract/source", source, proofevidence.MetadataPlan{})
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
}

func TestReceiptRejectsUnencodableInlineOperation(t *testing.T) {
	t.Parallel()
	s, _, _, selection, _ := newOperationalFixture(t)
	source := &datasources.DataSource{Slug: "warehouse", Type: model.DataSourceTypeBigQuery}
	live := &LiveCompiler{base: s.base, sources: observationSourceRepository{find: func(_, _ slug.Slug) (*datasources.DataSource, error) { return source, nil }}}
	pipeline := &pipelinespec.Pipeline{Steps: []pipelinespec.Step{{Slug: "load", Sink: &pipelinespec.SinkSpec{OperationType: "bigquery", DataSourceSlug: "source", OperationInline: map[string]any{"invalid": json.RawMessage("{")}}}}}
	bindings := []model.ResolvedPipelineDataSourceRef{{RefSlug: "source", DataSourceSlug: source.Slug, DataSourceType: source.Type}}
	_, _, _, _, path := selectedStep(pipeline.Steps[0], source.Type)
	require.NotEmpty(t, path)
	got, err := live.selectedSource(t.Context(), selection.Candidate, pipeline, bindings, path, proofevidence.MetadataPlan{ConnectorType: source.Type}, false)
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
	require.Nil(t, got)
	inputs, err := s.base.contractInputs(t.Context(), "acme", "data", pipeline)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, inputs)
}

func TestReceiptAdmissionRequiresAuditAndCompilerDependencies(t *testing.T) {
	t.Parallel()
	s, _, runs, _, _ := newOperationalFixture(t)
	err := AuditObservationAccessRejected(t.Context(), nil, receiptEvidenceScope, model.UserEventActor("reviewer"), model.Read, model.ResourcePipelines)
	require.ErrorIs(t, err, ErrObservationAuditUnavailable)
	op, err := NewOperationalCompiler(s.base, s.base, runs, nil)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, op)
	live, err := NewLiveCompiler(s.base, nil, nil, nil, nil, s.events, nil, true)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, live)
	base, err := New(s.base.txm, s.base.repo, s.base.validator, s.base.bindings, s.base.schemas, s.base.deployments, nil, noContractValidator{}, s.base.clock)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, base)
}
