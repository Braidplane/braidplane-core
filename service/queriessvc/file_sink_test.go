package queriessvc

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSavedFileSinkValidatesOverwriteConfiguration(t *testing.T) {
	t.Parallel()

	for _, driver := range []struct {
		dataSource model.DataSourceType
		backend    model.SinkBackend
	}{
		{model.DataSourceTypeFTP, model.SinkBackendFTP},
		{model.DataSourceTypeGit, model.SinkBackendGit},
	} {
		t.Run(driver.backend.String(), func(t *testing.T) {
			for _, tc := range []struct {
				name              string
				statement, config any
				parameter         any
				conflict          bool
			}{
				{name: "create-only sink", statement: true, config: false, parameter: false, conflict: true},
				{name: "create-only operation", statement: false, config: true, parameter: true, conflict: true},
				{name: "matching create-only", statement: false, config: false, parameter: false},
				{name: "only sink config", config: false, parameter: false},
				{name: "only operation option", statement: false},
				{name: "operation option with parameter default", statement: false, parameter: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					statement := map[string]any{"operation": "write", "path": "out.bin", "format": "file"}
					if tc.statement != nil {
						statement["overwrite"] = tc.statement
					}
					data, err := json.Marshal(statement)
					require.NoError(t, err)
					params := map[string]types.TypedParam{sinkbinding.Input: {Value: []byte("synthetic")}}
					if tc.parameter != nil {
						params["overwrite"] = types.TypedParam{Value: tc.parameter}
					}
					claim := fileSinkClaim{backend: driver.backend}
					ctx := sinkbinding.WithSinkExecution(t.Context())
					err = claim.validate(ctx, &preparedExecution{statementJSON: data}, driver.dataSource, []byte(`{}`), params, tc.config)
					if tc.conflict {
						require.ErrorIs(t, err, writegate.ErrPreparationFailed)
						require.Equal(t, "Use the same overwrite value in the saved operation and sink.config.overwrite.", xerror.PublicDetail(err))
						return
					}
					require.NoError(t, err)
				})
			}
		})
	}
}
