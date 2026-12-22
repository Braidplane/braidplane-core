package queriessvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type preparationSource struct {
	datasourcessvc.Service
	t      *testing.T
	source *datasourcessvc.DataSource
	err    error
	calls  int
}

func (f *preparationSource) FindBySlug(_ context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
	require.Equal(f.t, slug.Slug("team"), org)
	require.Equal(f.t, slug.Slug("feed"), source)
	f.calls++
	return f.source, f.err
}

type preparationStore struct {
	queries.Repository
	t         *testing.T
	query     *queries.Query
	elsewhere bool
	lookupErr error
	checks    int
}

func (r *preparationStore) FindBySlug(_ context.Context, _ postgres.DBTX, org, source, operation slug.Slug) (*queries.Query, []*queries.QueryParameter, error) {
	require.Equal(r.t, []slug.Slug{"team", "feed", "daily"}, []slug.Slug{org, source, operation})
	if r.query == nil {
		return nil, nil, ErrQueryNotFound
	}
	return r.query, nil, nil
}

func (r *preparationStore) ExistsOnOtherDataSource(_ context.Context, _ postgres.DBTX, org, source, operation slug.Slug) (bool, error) {
	require.Equal(r.t, []slug.Slug{"team", "feed", "daily"}, []slug.Slug{org, source, operation})
	r.checks++
	return r.elsewhere, r.lookupErr
}

func TestSavedOperationReadinessScope(t *testing.T) {
	t.Parallel()
	failure := xerror.Unexpected().Detail("presence lookup failed")
	for _, tc := range []struct {
		name            string
		elsewhere       bool
		lookupErr, want error
	}{
		{"wrong source", true, nil, ErrOperationWrongDataSource},
		{"absent", false, nil, ErrQueryNotFound},
		{"lookup failed", false, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &preparationStore{t: t, elsewhere: tc.elsewhere, lookupErr: tc.lookupErr}
			s := service{txm: &testutil.FakeTransactionManager{}, repo: repo}
			q, err := s.FindForReadiness(t.Context(), "team", "feed", "daily")
			require.Nil(t, q)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 1, repo.checks)
			contract, err := s.GetExpectedInputContract(t.Context(), "team", "feed", "daily")
			require.Nil(t, contract)
			require.ErrorIs(t, err, ErrQueryNotFound)
			require.Equal(t, 1, repo.checks)
		})
	}
}

func TestSavedOperationPreparationBoundaries(t *testing.T) {
	t.Parallel()
	repo := &preparationStore{t: t, query: &queries.Query{Data: json.RawMessage(`{"statement":"SELECT 1","timeout_seconds":"bad","row_limit":[]}`)}}
	s := service{txm: &testutil.FakeTransactionManager{}, repo: repo, limits: ExecutionLimits{QueryTimeout: time.Minute, MaxResultRows: 20}}
	p, err := s.prepareSavedQueryExecution(t.Context(), "team", "feed", "daily")
	require.NoError(t, err)
	timeout, setting := s.effectiveTimeout(p)
	require.Equal(t, time.Minute, timeout)
	require.Equal(t, "execution_limits.query_timeout", setting)
	require.Equal(t, 20, s.effectiveConnectorLimits(p).MaxResultRows)
	repo.query.Data = json.RawMessage(`{}`)
	_, err = s.prepareSavedQueryExecution(t.Context(), "team", "feed", "daily")
	require.ErrorIs(t, err, ErrInvalidInput)
	repo.query.OutputContract = json.RawMessage(`{`)
	_, err = s.prepareSavedQueryExecution(t.Context(), "team", "feed", "daily")
	require.ErrorContains(t, err, "decode query for execution")
	repo.query = nil
	ds := &preparationSource{t: t, source: &datasourcessvc.DataSource{IsActive: true}}
	s.datasourcesSvc = ds
	_, err = s.prepareSavedQueryExecution(t.Context(), "team", "feed", "daily")
	require.ErrorIs(t, err, ErrQueryNotFound)
	require.Equal(t, 1, ds.calls)
}

func TestPreparedOperationRejectionBeforeCredentials(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	postgresType := model.DataSourceTypePostgres
	normal := &preparedExecution{statementJSON: []byte(`{"query":"SELECT 1"}`)}
	failure := xerror.Unexpected().Detail("source lookup failed")
	for _, tc := range []struct {
		name      string
		ctx       context.Context
		kind      model.DataSourceType
		lookupErr error
		prepared  *preparedExecution
		params    map[string]any
		want      error
		public    string
		lookups   int
	}{
		{"missing payload", ctx, postgresType, nil, nil, nil, ErrInvalidInput, "", 0},
		{"reserved reference", ctx, postgresType, nil, &preparedExecution{statementJSON: []byte(`"{{runtime.unknown}}"`)}, nil, ErrInvalidInput, "", 0},
		{"removed", ctx, postgresType, datasourcessvc.ErrDataSourceNotFound, normal, nil, ErrDataSourceUnavailable, "", 1},
		{"lookup failed", ctx, postgresType, failure, normal, nil, failure, "", 1},
		{"unknown connector", ctx, model.DataSourceTypeUnknown, nil, normal, nil, ErrUnsupportedDataSourceType, "", 1},
		{"foreign dispatch", deploymentplan.WithDispatch(ctx, "another", nil), postgresType, nil, normal, nil, deploymentplan.ErrInvalid, "", 1},
		{"stale digest", deploymentplan.WithDispatch(ctx, "team", []deploymentplan.Target{{DataSource: "feed", ConfigDigest: "old"}}), postgresType, nil, normal, nil, deploymentplan.ErrInvalid, "", 1},
		{"missing checkpoint", ctx, postgresType, nil, normal, map[string]any{"cursor": runtime.IncrementalValue{Template: "{{runtime.incremental.lower_bound.value}}"}}, ErrInvalidInput, "", 1},
		{"missing parameter", ctx, postgresType, nil, &preparedExecution{statementJSON: []byte(`{"query":"SELECT {{region}}"}`)}, nil, ErrInvalidInput, "Parameter region is required.", 1},
		{"registered on builtin", ctx, postgresType, nil, &preparedExecution{statementJSON: []byte(`{"type":"registered"}`)}, nil, ErrInvalidInput, "", 1},
		{"queued mongo without credential", authorization.WithQueuedPublication(ctx, authorization.QueuedPublication{}), model.DataSourceTypeMongoDB, nil, normal, nil, authorization.ErrQueuedAuthorityLost, "", 1},
		{"queued warehouse without credential", authorization.WithQueuedPublication(ctx, authorization.QueuedPublication{}), model.DataSourceTypeBigQuery, nil, normal, nil, authorization.ErrQueuedAuthorityLost, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := &preparationSource{t: t, source: &datasourcessvc.DataSource{Type: tc.kind, IsActive: true, Config: json.RawMessage(`{}`)}, err: tc.lookupErr}
			s := service{datasourcesSvc: ds, clock: &testutil.FakeClock{}}
			out, err := s.executePrepared(tc.ctx, "team", "feed", tc.params, tc.prepared, model.EventActor{})
			require.Nil(t, out)
			require.ErrorIs(t, err, tc.want)
			if tc.public != "" {
				require.Equal(t, tc.public, xerror.PublicDetail(err))
			}
			require.Equal(t, tc.lookups, ds.calls)
		})
	}
}

func TestRegisteredOperationSaveAndDispatch(t *testing.T) {
	t.Parallel()
	reg := connector.Registration{
		ID: "fixture/feed", Name: "Fixture feed",
		Config:     []connector.Field{{Key: "dataset", Label: "Dataset", Type: connector.FieldString, Required: true}},
		Token:      []connector.Field{{Key: "key", Label: "Key", Type: connector.FieldString, Required: true}},
		Operations: []connector.ReadOperation{{Key: "list", Label: "List", Columns: []connector.Field{{Key: "id", Label: "ID", Type: connector.FieldInteger}}}},
		New: func(context.Context, json.RawMessage, json.RawMessage) (connector.ReadAdapter, error) {
			panic("unexpected dispatch")
		},
	}
	registry, err := connector.NewRegistry([]string{reg.ID.String()}, nil, reg)
	require.NoError(t, err)
	ds := &preparationSource{t: t, source: &datasourcessvc.DataSource{Type: reg.ID, IsActive: true}}
	s := service{datasourcesSvc: ds, connectorRegistry: registry}
	ctx := t.Context()
	statement := `{"type":"registered","operation":"list","fields":{}}`
	data, err := json.Marshal(map[string]string{"statement": statement})
	require.NoError(t, err)
	validate := func(data []byte, params ...*QueryParameter) error {
		return s.validateSavedConnectorStatement(ctx, "team", "feed", data, params)
	}
	require.NoError(t, validate(data))
	require.ErrorIs(t, validate(data, &QueryParameter{Name: "region"}), ErrInvalidInput)
	require.ErrorIs(t, validate([]byte(`{}`)), ErrInvalidInput)
	require.Equal(t, 2, ds.calls)
	noRegistry := service{datasourcesSvc: ds}
	require.NoError(t, noRegistry.validateSavedConnectorStatement(ctx, "team", "feed", data, nil))
	require.NoError(t, noRegistry.validateSavedConnectorStatement(ctx, "team", "feed", []byte(`{}`), nil))
	require.Equal(t, 3, ds.calls)
	p := &preparedExecution{statementJSON: []byte(statement)}
	_, err = s.executePrepared(ctx, "team", "feed", map[string]any{"region": "east"}, p, model.EventActor{})
	require.ErrorContains(t, err, "unparameterized read")
	_, err = s.executePrepared(authorization.WithQueuedPublication(ctx, authorization.QueuedPublication{}), "team", "feed", nil, p, model.EventActor{})
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	p.statementJSON = []byte(`{"type":"registered","operation":"unknown","fields":{}}`)
	_, err = s.executePrepared(ctx, "team", "feed", nil, p, model.EventActor{})
	require.ErrorIs(t, err, ErrInvalidInput)
	ds.source.Type = "fixture/absent"
	require.ErrorIs(t, validate(data), connector.ErrConnectorUnavailable)
	_, err = s.executePrepared(ctx, "team", "feed", nil, p, model.EventActor{})
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	ds.source.Type = model.DataSourceTypeHTTP
	_, err = s.Create(ctx, "team", "feed", model.EventActor{}, &CreateParams{Name: "Daily", Data: data})
	require.ErrorContains(t, err, "registered operations require a registered connector")
	_, err = s.Update(ctx, "team", "feed", "daily", model.EventActor{}, &UpdateParams{Name: "Daily", Data: data})
	require.ErrorContains(t, err, "registered operations require a registered connector")
	require.ErrorIs(t, validate([]byte(`{"statement":"{\"acknowledgement\":{}}"}`)), ErrInvalidInput)
	ds.err = datasourcessvc.ErrDataSourceNotFound
	require.ErrorIs(t, validate(data), datasourcessvc.ErrDataSourceNotFound)
}

func TestSavedOperationCreationRechecksSourceForWrites(t *testing.T) {
	t.Parallel()
	failure := xerror.Unexpected().Detail("source recheck failed")
	for _, tc := range []struct{ cause, want error }{
		{datasourcessvc.ErrDataSourceNotFound, ErrDataSourceUnavailable},
		{failure, failure},
	} {
		ds := &writePreparationSource{preparationSource: &preparationSource{t: t, source: &datasourcessvc.DataSource{Type: model.DataSourceTypeHubSpot}}, failure: tc.cause}
		s := service{datasourcesSvc: ds}
		data := json.RawMessage(`{"statement":"{\"type\":\"hubspot\",\"operation\":\"upsert\"}"}`)
		q, err := s.Create(t.Context(), "team", "feed", model.EventActor{}, &CreateParams{Name: "Write", Data: data})
		require.Nil(t, q)
		require.ErrorIs(t, err, tc.want)
		require.Equal(t, 2, ds.calls)
	}
}

type writePreparationSource struct {
	*preparationSource
	failure error
}

func (ds *writePreparationSource) FindBySlug(ctx context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
	if ds.calls == 1 {
		ds.err = ds.failure
	}
	return ds.preparationSource.FindBySlug(ctx, org, source)
}
