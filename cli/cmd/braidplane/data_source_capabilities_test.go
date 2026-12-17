package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestDataSourceCapabilitiesWithoutServerOrCredentials(t *testing.T) {
	for _, format := range []string{"json", "yaml", "text"} {
		t.Run(format, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := runWithRuntime([]string{"braidplane", "data-source", "capabilities", "-o", format},
				&stdout, &stderr, cliRuntime{configPath: filepath.Join(t.TempDir(), "absent.toml")})
			require.NoError(t, err)
			require.Empty(t, stderr.String())
			require.NotContains(t, stdout.String(), "support_level")
			switch format {
			case "json":
				var result dataSourceCapabilitiesResult
				require.NoError(t, json.Unmarshal(stdout.Bytes(), &result))
				require.Equal(t, spec.AllConnectorCapabilities(), result.Connectors)
				require.Equal(t, "connectors/support-levels/", result.SupportGuide)
				require.Regexp(t, `"type"\s*:\s*"stripe"`, stdout.String())
				for _, capability := range result.Connectors {
					if capability.DataSourceType.String() == "stripe" {
						require.Equal(t, "Preview", capability.Maturity.Level)
						require.Equal(t, []string{"test", "live"}, capability.Maturity.ProviderModes)
					}
				}
			case "yaml":
				var result map[string]any
				require.NoError(t, yaml.Unmarshal(stdout.Bytes(), &result))
				require.Equal(t, "connectors/support-levels/", result["support_guide"])
				require.Len(t, result["connectors"], len(spec.AllConnectorCapabilities()))
			default:
				require.Contains(t, stdout.String(), "stripe: Preview")
				require.Contains(t, stdout.String(), "Provider modes: test, live")
				require.Contains(t, stdout.String(), "Stripe invoice sync to PostgreSQL (Preview)")
				require.Contains(t, stdout.String(), "Use a seeded event_created watermark with whole-second overlap")
				for _, capability := range spec.AllConnectorCapabilities() {
					require.Contains(t, stdout.String(), capability.DataSourceType.String()+": "+capability.SupportSummary())
					for _, detail := range capability.CapabilityDetails() {
						require.Contains(t, stdout.String(), detail)
					}
				}
			}
		})
	}
}
