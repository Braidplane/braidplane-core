package views

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestGoogleTransferConfirmation(t *testing.T) {
	sheets := api.PipelineDeploymentTarget{Role: "read", DataSourceType: "google_workspace"}
	warehouse := api.PipelineDeploymentTarget{Role: "read", DataSourceType: "bigquery"}
	write := api.PipelineDeploymentTarget{Role: "write", DataSourceType: "postgres"}
	for _, tc := range []struct {
		name              string
		targets           []api.PipelineDeploymentTarget
		rollback, confirm bool
	}{
		{"Sheets transfer", []api.PipelineDeploymentTarget{sheets, write}, false, true},
		{"BigQuery rollback", []api.PipelineDeploymentTarget{write, warehouse}, true, true},
		{"no write", []api.PipelineDeploymentTarget{sheets}, false, false},
		{"Google destination only", []api.PipelineDeploymentTarget{{Role: "read", DataSourceType: "postgres"}, {Role: "write", DataSourceType: "bigquery"}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := PipelineDeployView{Org: "example", Project: "ops", Pipeline: "sales", Environment: "dev", Version: &api.PipelineVersion{SpecHash: "version"}, TargetEnabled: true, CanDeploy: true, Preview: &api.PipelineDeploymentPreview{CandidateTargets: tc.targets, PreviewDigest: "reviewed"}}
			if tc.rollback {
				data.ResolutionDigest = "previous"
			}
			var out bytes.Buffer
			require.NoError(t, pipelineDeployContent(data).Render(t.Context(), &out))
			html := out.String()
			require.Contains(t, html, `name="preview_digest" value="reviewed"`)
			if tc.confirm {
				require.Contains(t, html, "I agree to this use")
				require.Contains(t, html, "machine clients")
				require.Contains(t, html, `type="checkbox" class="checkbox checkbox-sm" required autocomplete="off" name="preview_digest" value="reviewed"`)
				require.NotContains(t, html, `type="hidden" name="preview_digest"`)
				require.Contains(t, html, `popover="manual" role="dialog"`)
				require.Contains(t, html, `>Cancel</a>`)
				require.NotContains(t, html, `checked="checked"`)
				require.NotContains(t, html, `type="checkbox" checked`)
			} else {
				require.Contains(t, html, `type="hidden" name="preview_digest" value="reviewed"`)
				require.NotContains(t, html, "I agree to this use")
				require.NotContains(t, html, `id="google-transfer"`)
			}
		})
	}
}
