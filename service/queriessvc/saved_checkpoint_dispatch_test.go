package queriessvc_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repoq "github.com/Braidplane/braidplane-core/postgres/queries"
)

func TestCheckpointObservationSavedDispatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, operation string
		corrupt, empty  bool
	}{
		{name: "truncated output contract", corrupt: true},
		{name: "company window requires inline source", operation: "hubspot"},
		{name: "invoice backfill requires bounds", operation: "stripe"},
		{name: "empty open batch", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := incrementalQueryRepo(t, "warehouse", "updates")
			if tc.corrupt {
				find := repo.FindBySlugFn
				repo.FindBySlugFn = func(ctx context.Context, db postgres.DBTX, org, source, query slug.Slug) (*repoq.Query, []*repoq.QueryParameter, error) {
					q, params, err := find(ctx, db, org, source, query)
					if err == nil {
						q.OutputContract = json.RawMessage(`{"fields":`)
					}
					return q, params, err
				}
			}
			dispatched := false
			factory := func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
				dispatched = true
				sql := testutil.NewFakeSQLConnector()
				sql.ExecuteFn = func(context.Context, json.RawMessage, map[string]types.TypedParam) (*result.ExecutionResult, error) {
					return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"id", "updated_at"}, Rows: []map[string]any{}}, 0, nil), nil
				}
				return sql, nil
			}
			svc, err := newTestServiceWithEvents(repo, incrementalDataSourceService(t, "warehouse", model.DataSourceTypePostgres), nil, factory, nil)
			require.NoError(t, err)
			cp := incrementalServiceCheckpointInput()
			cp.UpperBound = nil
			cp.Lookup.OperationType = tc.operation
			lower := string(cp.LowerBound)
			out, obs, err := svc.ExecuteIncremental(t.Context(), "acme", "warehouse", "updates", map[string]any{"status": "active"}, cp)
			require.Equal(t, lower, string(cp.LowerBound))
			require.Nil(t, cp.UpperBound)
			require.Equal(t, tc.empty, dispatched)
			if !tc.empty {
				require.Error(t, err)
				require.Nil(t, out)
				require.Nil(t, obs)
				return
			}
			require.NoError(t, err)
			rows, ok := out.SQL()
			require.True(t, ok)
			require.Empty(t, rows.Rows)
			require.NotNil(t, obs)
			require.JSONEq(t, lower, string(obs.ObservedUpperBound))
			require.JSONEq(t, `{"record_count":0}`, string(obs.DisplayMetadata))
		})
	}
}
