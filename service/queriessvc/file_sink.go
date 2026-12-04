package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/remotefile"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type inlineFileSinkClaimKey struct{}

type inlineFileSinkClaim struct {
	backend string
	claim   func(context.Context) error
}

// WithInlineFileSinkClaim registers the effect claim for a prepared Git or FTP sink.
func WithInlineFileSinkClaim(ctx context.Context, backend string, claim func(context.Context) error) context.Context {
	return context.WithValue(ctx, inlineFileSinkClaimKey{}, inlineFileSinkClaim{backend: backend, claim: claim})
}

// ClaimInlineFileSink runs the effect claim after execution admission. Broker callers
// use the submission transaction, so the claim and executable request commit together.
func ClaimInlineFileSink(ctx context.Context) error {
	fileSink, ok := ctx.Value(inlineFileSinkClaimKey{}).(inlineFileSinkClaim)
	if !ok {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fileSink.claim(ctx)
}

func (c inlineFileSinkClaim) validate(ctx context.Context, prepared *preparedExecution, ds *datasourcessvc.DataSource, params map[string]types.TypedParam) error {
	invalid := writegate.ErrPreparationFailed
	if !prepared.inline || !sinkbinding.IsSinkExecution(ctx) || ds.Type.String() != c.backend {
		return invalid.WithPublicDetail("The inline file sink requires a matching Generic Git or FTP data source.")
	}
	stmt, err := remotefile.DecodeStatement(prepared.statementJSON)
	if err != nil || remotefile.OperationOrDefault(stmt.Operation) != remotefile.OperationWrite {
		return invalid.With(err).WithPublicDetail("sink.operation_inline must be a file write.")
	}
	normalized, err := types.NormalizeParams(params)
	if err != nil {
		return invalid.With(err).WithPublicDetail("The inline file sink parameters could not be resolved.")
	}
	if err := remotefile.SubstituteCommonParams(&stmt, normalized, "path"); err != nil {
		return invalid.With(err).WithPublicDetail("Check the parameters in sink.operation_inline.path, sheet, and range.")
	}
	if err := pipelinevalidate.InlineFileSinkPath(c.backend, stmt.Path); err != nil {
		return invalid.With(err).WithPublicDetail(xerror.PublicDetail(err))
	}
	if c.backend == "git" {
		var config git.Config
		if err := json.Unmarshal(ds.Config, &config); err != nil {
			return invalid.With(err).WithPublicDetail("The Git data source configuration is invalid.")
		}
		if !config.MatchesSavedWriteBranch(stmt.Branch) {
			return invalid.WithPublicDetail("sink.operation_inline.branch must use the data source's saved branch.")
		}
		if err := config.ValidateWritePath(stmt.Path); err != nil {
			return invalid.With(err).WithPublicDetail("sink.operation_inline.path must name a file inside the Git data source's base path.")
		}
	}
	return nil
}
