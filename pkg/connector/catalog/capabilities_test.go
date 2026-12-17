package catalog

import (
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/stretchr/testify/require"
)

func TestEveryShippedConnectorDescribesItsCapabilityScope(t *testing.T) {
	for _, descriptor := range AllDescriptors() {
		t.Run(descriptor.Type.String(), func(t *testing.T) {
			d := descriptor.Capabilities
			require.NotEmpty(t, d.ReadOperations)
			require.Equal(t, descriptor.SupportsPipelineSink, len(d.WriteOperations) > 0)
			require.Equal(t, descriptor.SupportsPipelineSink, len(d.LoadModes) > 0)
			require.NotEmpty(t, d.SourcePayloads)
			require.Equal(t, descriptor.SupportsPipelineSink, len(d.SinkPayloads) > 0)
			require.NotEmpty(t, d.Pagination.Scope)
			require.NotEmpty(t, d.Pagination.Limitation)
			require.NotEmpty(t, d.Pagination.Throttling)
			require.NotEmpty(t, d.Authentication.Modes)
			require.NotEmpty(t, d.Authentication.Renewal)
			require.NotEmpty(t, d.Authentication.Recovery)
			require.NotEmpty(t, d.Limitations)
			seen := map[model.ContractRepresentation]bool{}
			for _, support := range d.SinkPayloads {
				require.NotEqual(t, model.ContractRepresentationUnknown, support.Representation)
				require.True(t, support.Representation.IsAContractRepresentation())
				require.NotEqual(t, model.ConnectorPayloadModeUnknown, support.Mode)
				require.True(t, support.Mode.IsAConnectorPayloadMode())
				require.NotEmpty(t, support.Limitation)
				require.False(t, seen[support.Representation], "payload support must have one unambiguous binding mode")
				seen[support.Representation] = true
			}
		})
	}
}

func TestCapabilityMetadataDoesNotAdvertiseUnavailableOperations(t *testing.T) {
	bigquery, _ := DescriptorFor(model.DataSourceTypeBigQuery)
	require.Equal(t, []string{"append"}, bigquery.Capabilities.LoadModes)
	require.Equal(t, []string{"insert_rows"}, bigquery.Capabilities.WriteOperations)
	mongo, _ := DescriptorFor(model.DataSourceTypeMongoDB)
	require.Equal(t, []model.ContractRepresentation{model.ContractRepresentationJSON}, mongo.Capabilities.SourcePayloads)
	require.Contains(t, mongo.Maturity().Qualification, "Keyed upserts are Beta")
	require.Contains(t, mongo.Capabilities.LoadModes, "upsert")
	require.Contains(t, mongo.Capabilities.WriteOperations, "upsert_many")
	require.NotContains(t, mongo.Capabilities.WriteOperations, "replace_one")
	require.NotContains(t, mongo.Capabilities.WriteOperations, "insert_many", "adapter-only operations must not bypass the public statement contract")
	s3, _ := DescriptorFor(model.DataSourceTypeS3)
	require.Contains(t, s3.Capabilities.Pagination.Scope, "introspection")
	for _, input := range s3.Capabilities.SinkPayloads {
		require.NotEqual(t, model.ContractRepresentationMultipartForm, input.Representation)
	}
	github, _ := DescriptorFor(model.DataSourceTypeGithub)
	require.Equal(t, []string{"github_app"}, github.Capabilities.Authentication.Modes)
	require.NotContains(t, github.Capabilities.ReadOperations, "issues")
	workspace, _ := DescriptorFor(model.DataSourceTypeGoogleWorkspace)
	require.Contains(t, workspace.Capabilities.WriteOperations, "spreadsheet.update")
	require.NotContains(t, workspace.Capabilities.WriteOperations, "spreadsheet.append")
}

func TestPublicMaturityUsesRecordedScope(t *testing.T) {
	for _, descriptor := range AllDescriptors() {
		maturity := descriptor.Maturity()
		require.NotEmpty(t, maturity.Qualification, descriptor.Type)
		require.Len(t, maturity.CredentialModes, len(descriptor.Capabilities.Authentication.Modes), descriptor.Type)
		require.Equal(t, model.ConnectorMaturityPreview, maturity.Level, descriptor.Type)
	}

	ftp, _ := DescriptorFor(model.DataSourceTypeFTP)
	require.Contains(t, ftp.Maturity().Qualification, "External servers remain unverified")
	stripe, _ := DescriptorFor(model.DataSourceTypeStripe)
	maturity := stripe.Maturity()
	require.Contains(t, maturity.Qualification, "synthetic restricted key")
	require.Equal(t, []string{"test", "live"}, maturity.ProviderModes)
	require.Contains(t, maturity.SourcePagination, "one page")
	require.Contains(t, maturity.Limitations[0], "seeded event_created watermark")
	require.Contains(t, maturity.Limitations[0], "after_run_slug")
	require.Equal(t, "Stripe invoice sync to PostgreSQL", maturity.SourceWorkflows[0].Name)
	require.Equal(t, "invoices", maturity.SourceWorkflows[0].ObjectType)
	require.Equal(t, model.ConnectorMaturityPreview, maturity.SourceWorkflows[0].Level)
	maturity.SourceWorkflows[0].Level = model.ConnectorMaturitySupported
	maturity.ProviderModes[0] = "changed"
	require.Equal(t, []string{"test", "live"}, stripe.Maturity().ProviderModes)
	require.Equal(t, model.ConnectorMaturityPreview, stripe.Maturity().SourceWorkflows[0].Level)

	snowflake, _ := DescriptorFor(model.DataSourceTypeSnowflake)
	require.Contains(t, snowflake.Maturity().Qualification, "Historical workload identity acceptance")
	workspace, _ := DescriptorFor(model.DataSourceTypeGoogleWorkspace)
	require.Contains(t, workspace.Maturity().Qualification, "Historical selected-file OAuth acceptance")

	unverified := Descriptor{publicMaturity: model.ConnectorMaturity{Level: model.ConnectorMaturitySupported}}
	require.Empty(t, unverified.Maturity().Level)
	qualified := Descriptor{
		publicMaturity: model.ConnectorMaturity{
			Level: model.ConnectorMaturitySupported, Qualification: "Synthetic reviewed qualification record.",
		},
	}
	require.Equal(t, model.ConnectorMaturitySupported, qualified.Maturity().Level)
}
