package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type fileSinkClaimKey struct{}

type fileSinkClaim struct {
	backend model.SinkBackend
	claim   func(context.Context) error
}

// WithFileSinkClaim registers the effect claim for a prepared Git or FTP sink.
func WithFileSinkClaim(ctx context.Context, backend model.SinkBackend, claim func(context.Context) error) context.Context {
	return context.WithValue(ctx, fileSinkClaimKey{}, fileSinkClaim{backend: backend, claim: claim})
}

// ClaimFileSink runs the effect claim after execution admission. Broker callers
// use the submission transaction, so the claim and executable request commit together.
func ClaimFileSink(ctx context.Context) error {
	fileSink, ok := ctx.Value(fileSinkClaimKey{}).(fileSinkClaim)
	if !ok {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fileSink.claim(ctx)
}

func (c fileSinkClaim) validate(ctx context.Context, prepared *preparedExecution, dataSourceType model.DataSourceType, configJSON []byte, params map[string]types.TypedParam, configuredOverwrite any) error {
	invalid := writegate.ErrPreparationFailed
	descriptor, ok := catalog.DescriptorFor(dataSourceType)
	if !ok || !sinkbinding.IsSinkExecution(ctx) || !descriptor.SupportsPipelineSink || descriptor.SinkBackend != c.backend ||
		(prepared.inline && c.backend == model.SinkBackendGit && dataSourceType != model.DataSourceTypeGit) {
		return invalid.WithPublicDetail("The file sink requires a compatible data source.")
	}
	operationField, optionPrefix := "sink.operation_ref", "sink.config."
	if prepared.inline {
		operationField, optionPrefix = "sink.operation_inline", "sink.operation_inline."
	}
	pathField := optionPrefix + "path"
	stmt, err := remotefile.DecodeStatement(prepared.statementJSON)
	if err != nil || remotefile.OperationOrDefault(stmt.Operation) != remotefile.OperationWrite {
		return invalid.With(err).WithPublicDetail(operationField + " must select a file write.")
	}
	if overwrite, ok := configuredOverwrite.(bool); ok && stmt.Overwrite != nil && *stmt.Overwrite != overwrite {
		return invalid.WithPublicDetail("Use the same overwrite value in the saved operation and sink.config.overwrite.")
	}
	normalized, err := types.NormalizeParams(params)
	if err != nil {
		return invalid.With(err).WithPublicDetail("The file sink parameters could not be resolved.")
	}
	if c.backend == model.SinkBackendFTP {
		if err := ftp.ApplyWriteParamOverrides(&stmt, normalized); err != nil {
			return invalid.With(err).WithPublicDetail(pathField + " must name a relative FTP file.")
		}
	} else {
		git.ApplyWriteParamOverrides(&stmt, normalized)
	}
	// Dispatch retains the original statement and bindings so the connector can
	// enforce its own path checks without interpolating a resolved value again.
	if err := remotefile.SubstituteCommonParams(&stmt, normalized, "path"); err != nil {
		return invalid.With(err).WithPublicDetail("Check the parameters in " + pathField + " and the file write options.")
	}
	if prepared.inline {
		if err := pipelinevalidate.InlineFileSinkPath(c.backend.String(), stmt.Path); err != nil {
			return invalid.With(err).WithPublicDetail(xerror.PublicDetail(err))
		}
	}
	var target string
	if c.backend == model.SinkBackendGit {
		var config git.Config
		if err := json.Unmarshal(configJSON, &config); err != nil {
			return invalid.With(err).WithPublicDetail("The Git data source configuration is invalid.")
		}
		if prepared.inline && !config.MatchesSavedWriteBranch(stmt.Branch) {
			return invalid.WithPublicDetail("sink.operation_inline.branch must use the data source's saved branch.")
		}
		target, err = config.ResolveWritePath(stmt.Path)
	} else {
		var config ftp.Config
		if err := json.Unmarshal(configJSON, &config); err != nil {
			return invalid.With(err).WithPublicDetail("The FTP data source configuration is invalid.")
		}
		target, err = config.ResolveWritePath(stmt.Path)
	}
	if err != nil {
		return invalid.With(err).WithPublicDetail(pathField + " must name a file inside the data source's base path.")
	}
	adapter := remotefile.Adapter{ConnectorName: c.backend.String()}
	format, err := adapter.ResolveWriteFormat(stmt, target)
	if err != nil {
		return invalid.With(err).WithPublicDetail("Check the upstream payload and " + optionPrefix + "format for the selected write.")
	}
	return validateFileSinkFormatOptions(stmt, format, optionPrefix)
}

func validateFileSinkFormatOptions(stmt remotefile.Statement, format filedata.QueryFormat, prefix string) error {
	invalid := writegate.ErrPreparationFailed
	switch format {
	case filedata.QueryFormatCSV:
		if _, raw := stmt.Content.(string); !raw {
			if _, err := filedata.ResolveCSVWriteDelimiter(stmt.Delimiter); err != nil {
				return invalid.With(err).WithPublicDetail(prefix + "delimiter must be a single valid CSV delimiter.")
			}
		}
	case filedata.QueryFormatSpreadsheet:
		if _, err := filedata.ResolveSpreadsheetWriteSheet(stmt.Sheet); err != nil {
			return invalid.With(err).WithPublicDetail(prefix + "sheet must be a valid worksheet name.")
		}
		if _, _, err := filedata.ResolveSpreadsheetWriteStartCell(stmt.Range); err != nil {
			return invalid.With(err).WithPublicDetail(prefix + "range must be a valid A1 cell or range.")
		}
	default:
	}
	return nil
}
