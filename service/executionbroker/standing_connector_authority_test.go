package executionbroker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type connectorBindingRepository struct {
	fakeRequestRepo
	schema requestrepo.StandingSchemaAuthorization
	err    error
	bound  bool
}

func (r *connectorBindingRepository) ClaimedStandingSchemaAuthorization(_ context.Context, _ postgres.DBTX, _, _ uuid.UUID, scopes requestrepo.StandingSchemaScopes) (requestrepo.StandingSchemaAuthorization, error) {
	if scopes.MachineRefresh != authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, "refreshDataSourceSchema") {
		return requestrepo.StandingSchemaAuthorization{}, authorization.ErrQueuedAuthorityLost
	}
	return r.schema, r.err
}

func (r *connectorBindingRepository) BindDelegatedSchema(context.Context, postgres.DBTX, requestrepo.SchemaTarget) (bool, error) {
	return r.bound, r.err
}

func (r *connectorBindingRepository) BindDelegatedPipelineConnector(context.Context, postgres.DBTX, uuid.UUID, requestrepo.PipelineConnectorTarget) (bool, error) {
	return r.bound, r.err
}

func connectorMachineGrant(permissions ...string) model.AuthorizationFacts {
	return model.AuthorizationFacts{Valid: true, OrganizationID: "1", PrincipalID: "api_key:3", Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: permissions}}}
}

func TestStandingSchemaRequiresSourcePipelineAndMatchingTriggerGrant(t *testing.T) {
	id, claim := uuid.New(), uuid.New()
	b := &Broker{txm: fakeTXM{}, repo: &fakeRequestRepo{}}
	check := func() error { return b.checkStandingSchema(t.Context(), id, claim) }
	require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
	repo := &connectorBindingRepository{err: io.ErrClosedPipe}
	b.repo = repo
	require.ErrorIs(t, check(), io.ErrClosedPipe)
	repo.err = nil
	for _, operation := range []string{"createPipelineTrigger", "updatePipelineTrigger"} {
		t.Run(operation, func(t *testing.T) {
			facts := requestrepo.StandingSchemaAuthorization{Operation: operation, DataSource: connectorMachineGrant("datasources:update"), Pipeline: connectorMachineGrant("pipelines:execute")}
			if operation == "createPipelineTrigger" {
				facts.TriggerCreate = connectorMachineGrant("pipeline_triggers:create")
			} else {
				facts.TriggerUpdate = connectorMachineGrant("pipeline_triggers:update")
			}
			repo.schema = facts
			require.NoError(t, check())
			repo.schema.DataSource.Bindings = nil
			require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
			repo.schema = facts
			repo.schema.Pipeline.Bindings = nil
			require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
			repo.schema = facts
			repo.schema.TriggerCreate, repo.schema.TriggerUpdate = facts.TriggerUpdate, facts.TriggerCreate
			require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
			repo.schema = facts
			repo.schema.Operation = "executePipeline"
			require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
		})
	}
}

func TestCompletionConnectorRequiresBothPipelineReadsAndTriggerUpdate(t *testing.T) {
	repo := &fakeRequestRepo{}
	b := &Broker{txm: fakeTXM{}, repo: repo}
	id, claim := uuid.New(), uuid.New()
	check := func() error {
		return b.checkPipelineConnector(t.Context(), id, claim, requestrepo.PipelineConnectorTarget{StandingSchedule: true}, false)
	}
	facts := &repo.pipelineConnectorFacts
	facts.Pipeline = connectorMachineGrant("pipelines:execute")
	facts.StandingScope = authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, "createPipelineTrigger")
	facts.StandingCreate = connectorMachineGrant("pipeline_triggers:create")
	require.NoError(t, check())
	facts.StandingCreate = model.AuthorizationFacts{}
	facts.StandingCompletion = connectorMachineGrant("pipeline_triggers:create", "pipeline_triggers:update")
	facts.StandingCompletion.TargetID = "project_environments:4"
	facts.StandingCompletionUpstream = connectorMachineGrant("pipelines:read")
	facts.StandingCompletionDownstream = connectorMachineGrant("pipelines:read")
	require.NoError(t, check())
	for _, grant := range []*model.AuthorizationFacts{&facts.StandingCompletionUpstream, &facts.StandingCompletionDownstream} {
		saved := *grant
		grant.Bindings = nil
		require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
		*grant = saved
	}
	facts.StandingCompletion.Bindings = connectorMachineGrant("pipeline_triggers:create").Bindings
	require.ErrorIs(t, check(), authorization.ErrQueuedAuthorityLost)
}

func TestQueuedConnectorRejectsStaleOrConflictingBindings(t *testing.T) {
	config := []byte(`{"host":"db.example.test"}`)
	digest := fmt.Sprintf("%x", sha256.Sum256(config))
	for _, tc := range []struct {
		name   string
		change func(*queriessvc.ConnectorExecutionRequest)
	}{
		{"standing replay", func(r *queriessvc.ConnectorExecutionRequest) {
			r.QueuedSource.StandingSchedule = true
			r.QueuedSource.WebhookReplay = true
		}},
		{"missing BigQuery project", func(r *queriessvc.ConnectorExecutionRequest) {
			r.DataSourceType = model.DataSourceTypeBigQuery
			r.StatementJSON = json.RawMessage(`{"type":"bigquery","operation":"query","sql":"SELECT id FROM analytics.orders"}`)
		}},
		{"missing GitHub binding", func(r *queriessvc.ConnectorExecutionRequest) {
			r.DataSourceType = model.DataSourceTypeGithub
			r.StatementJSON = json.RawMessage(ordersCSVRead)
		}},
		{"empty GitLab account", func(r *queriessvc.ConnectorExecutionRequest) {
			r.DataSourceType = model.DataSourceTypeGitlab
			r.StatementJSON = json.RawMessage(ordersCSVRead)
			r.QueuedSource.GitLab = &datasourcessvc.GitLabFileRead{}
		}},
		{"foreign account", func(r *queriessvc.ConnectorExecutionRequest) { r.QueuedSource.BigQueryAccountID = "foreign" }},
		{"invalid credential revision", func(r *queriessvc.ConnectorExecutionRequest) { r.CredentialReference = "login/stale" }},
		{"changed config", func(r *queriessvc.ConnectorExecutionRequest) { r.ConfigJSON = []byte("{}") }},
		{"completion outside schedule", func(r *queriessvc.ConnectorExecutionRequest) {
			r.QueuedSource.CompletionClaim = &authorization.StandingCompletionClaim{Attempt: 1, AttemptedAt: time.Now()}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := queriessvc.ConnectorExecutionRequest{
				DataSourceType: model.DataSourceTypePostgres, DataSourceSlug: "orders", CredentialReference: "login/2026-01-01T00:00:00Z", ConfigJSON: config,
				QueuedSource: &queriessvc.QueuedConnectorSource{JobID: 3, SavedConfigDigest: digest},
			}
			_, err := pipelineConnectorTarget(r)
			require.NoError(t, err)
			tc.change(&r)
			target, err := pipelineConnectorTarget(r)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Zero(t, target)
		})
	}
}

func TestDelegatedConnectorBindingPreservesRepositoryFailures(t *testing.T) {
	repo := &connectorBindingRepository{err: io.ErrClosedPipe}
	b := &Broker{repo: repo}
	ctx, id := t.Context(), uuid.New()
	schema := datasourcessvc.SchemaIntrospectionRequest{DataSourceType: model.DataSourceTypePostgres, DelegatedJobID: 3, CredentialReference: "login/2026-01-01T00:00:00Z"}
	r := queriessvc.ConnectorExecutionRequest{
		DataSourceType: schema.DataSourceType, CredentialReference: schema.CredentialReference, ConfigJSON: []byte("{}"),
		QueuedSource: &queriessvc.QueuedConnectorSource{JobID: 3, SavedConfigDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("{}")))},
	}
	bindSchema := func() error { return b.bindDelegatedSchema(ctx, nil, id, schema) }
	bindPipeline := func() error { return b.bindPipelineConnector(ctx, nil, id, r) }
	for _, bind := range []func() error{bindSchema, bindPipeline} {
		require.ErrorIs(t, bind(), io.ErrClosedPipe)
	}
	repo.err = nil
	for _, bind := range []func() error{bindSchema, bindPipeline} {
		require.ErrorIs(t, bind(), authorization.ErrQueuedAuthorityLost)
	}
	repo.bound = true
	require.NoError(t, bindSchema())
	require.NoError(t, bindPipeline())
	schema.DataSourceType = model.DataSourceTypeGithub
	require.ErrorIs(t, bindSchema(), authorization.ErrQueuedAuthorityLost)
	schema.DataSourceType = model.DataSourceTypePostgres
	schema.DelegatedJobID = 0
	require.ErrorIs(t, bindSchema(), authorization.ErrQueuedAuthorityLost)
	r.QueuedSource = nil
	require.ErrorIs(t, bindPipeline(), authorization.ErrQueuedAuthorityLost)
	r.DelegatedQuery = &queriessvc.DelegatedSavedQuery{Slug: "orders", UpdatedAt: time.Now()}
	r.Limits.ReadOnly = true
	require.ErrorIs(t, b.bindDelegatedSavedQuery(ctx, nil, id, r), authorization.ErrQueuedDelegationDenied)
	r.CredentialReference = "login/broken"
	require.ErrorIs(t, b.bindDelegatedSavedQuery(ctx, nil, id, r), authorization.ErrQueuedAuthorityLost)
	r.DataSourceType = model.DataSourceTypeGoogleWorkspace
	require.False(t, validDelegatedSavedQuery(r))
	r.DataSourceType = model.DataSourceTypeGitlab
	r.DelegatedQuery.GitLab = &datasourcessvc.GitLabFileRead{}
	require.False(t, validDelegatedSavedQuery(r))
}
