package views

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/a-h/templ"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
)

func registeredSecretDraftAttributes(connectorID, key string) templ.Attributes {
	if connectorID == "" {
		return nil
	}
	id := "registered-create-" + strings.ReplaceAll(connectorID, "/", "--") + "-token-" + key
	return templ.Attributes{"id": id, "hx-preserve": true}
}

func RegisteredFieldValue(value any) string {
	if number, ok := value.(float64); ok {
		return strconv.FormatFloat(number, 'f', -1, 64)
	}
	return fmt.Sprint(value)
}

type ConnectorChoice struct {
	ID, Name, Summary, Aliases string
}

var bundledConnectorChoices = []ConnectorChoice{
	{"postgres", "Postgres", "Connect to a PostgreSQL database.", "postgresql pg"},
	{"mysql", "MySQL", "Connect to a MySQL database.", ""},
	{"google_workspace", "Google Workspace", "Connect Google Drive files and Sheets ranges.", "gdrive spreadsheet"},
	{"bigquery", "BigQuery", "Connect to a Google BigQuery dataset.", "bq google cloud warehouse"},
	{"snowflake", "Snowflake", "Connect to a Snowflake data warehouse.", ""},
	{"mongodb", "MongoDB", "Read or write documents in MongoDB collections.", "mongo nosql"},
	{"s3", "S3-compatible storage", "Connect to files in an object storage bucket.", "amazon aws minio r2"},
	{"http", "HTTP", "Read from a web API, with optional OpenAPI import.", "https rest api swagger"},
	{"stripe", "Stripe", "Read customers, subscriptions, invoices, and payments.", "billing paymentintent"},
	{"hubspot", "HubSpot", "Connect to HubSpot CRM records.", "crm"},
	{"git", "Git", "Connect to a Git repository using HTTPS or SSH.", "generic git"},
	{"github", "GitHub", "Use your organization's GitHub App to connect a repository.", ""},
	{"gitlab", "GitLab", "Use your organization's GitLab connection to connect a repository.", ""},
	{"ftp", "FTP", "Connect to files on an FTP server.", "ftps file transfer"},
}

func (choice ConnectorChoice) SearchText() string {
	return strings.Join([]string{choice.Name, choice.ID, choice.Aliases}, " ")
}

var bundledConnectorMaturity = func() map[string]model.ConnectorMaturity {
	result := make(map[string]model.ConnectorMaturity)
	for _, capability := range spec.AllConnectorCapabilities() {
		result[capability.DataSourceType.String()] = capability.Maturity
	}
	return result
}()

func ConnectorMaturity(id string, descriptor *api.ConnectorDescriptor) model.ConnectorMaturity {
	if descriptor != nil && descriptor.Maturity != nil {
		metadata := descriptor.Maturity
		result := model.ConnectorMaturity{
			Level: string(ptr.Value(metadata.Level)), Qualification: metadata.Qualification,
			Limitations: metadata.Limitations, SourcePagination: metadata.SourcePagination, ProviderModes: metadata.ProviderModes,
			SinkLimitation: metadata.SinkLimitation, CredentialModes: metadata.CredentialModes,
		}
		for _, workflow := range metadata.SourceWorkflows {
			result.SourceWorkflows = append(result.SourceWorkflows, model.ConnectorSourceWorkflow{
				Name: workflow.Name, Level: string(workflow.Level), ObjectType: workflow.ObjectType, Limitation: workflow.Limitation,
			})
		}
		return result
	}
	if maturity, ok := bundledConnectorMaturity[id]; ok {
		return maturity
	}
	return model.ConnectorMaturity{Qualification: "Workflow qualification is unavailable for this connector."}
}

func (f DataSourceCreateFormData) Connector(id string) *api.ConnectorDescriptor {
	for i := range f.Connectors {
		if f.Connectors[i].Id == id {
			return &f.Connectors[i]
		}
	}
	return nil
}

func (f DataSourceCreateFormData) ConnectorChoices() []ConnectorChoice {
	if f.ConnectorError != "" {
		return nil
	}
	if f.Connectors == nil {
		return bundledConnectorChoices
	}
	choices := make([]ConnectorChoice, 0, len(f.Connectors))
	for _, choice := range bundledConnectorChoices {
		if f.Connector(choice.ID) != nil {
			choices = append(choices, choice)
		}
	}
	for _, descriptor := range f.Connectors {
		if strings.Contains(descriptor.Id, "/") {
			choices = append(choices, ConnectorChoice{
				ID: descriptor.Id, Name: descriptor.Name, Summary: "Connect using an adapter installed by your operator.",
			})
		}
	}
	return choices
}

func (f DataSourceCreateFormData) selectedConnector(choices []ConnectorChoice) *ConnectorChoice {
	index := slices.IndexFunc(choices, func(choice ConnectorChoice) bool { return choice.ID == f.Type })
	if index < 0 || f.connectorUnavailableReason(f.Type) != "" {
		return nil
	}
	return &choices[index]
}

func (f DataSourceCreateFormData) registeredValuesFor(id string) map[string]string {
	if f.Type == id {
		return f.RegisteredValues
	}
	return nil
}

func (f DataSourceCreateFormData) connectorCapability(id string) string {
	descriptor := f.Connector(id)
	if descriptor == nil {
		return ""
	}
	switch {
	case descriptor.SupportsPipelineSource && descriptor.SupportsPipelineSink && !descriptor.ForcedReadOnly:
		return "Can read and write in pipelines"
	case descriptor.SupportsPipelineSource:
		return "Can read in pipelines"
	case descriptor.SupportsPipelineSink && !descriptor.ForcedReadOnly:
		return "Can write in pipelines"
	default:
		return ""
	}
}

func (f DataSourceCreateFormData) TestConnectorTypes() string {
	types := []string{"postgres", "mysql", "snowflake", "mongodb", "http", "hubspot", "stripe", "ftp", "git", "s3"}
	for _, choice := range f.ConnectorChoices() {
		if strings.Contains(choice.ID, "/") {
			types = append(types, choice.ID)
		}
	}
	return strings.Join(types, ",")
}

func (f DataSourceCreateFormData) MethodAvailable(id, method string) bool {
	if f.Connectors == nil {
		return f.ConnectorError == ""
	}
	descriptor := f.Connector(id)
	return descriptor != nil && ConnectorAvailable(descriptor.Availability) && slices.ContainsFunc(descriptor.Methods, func(candidate api.ConnectorMethod) bool {
		return candidate.Id == method && ConnectorAvailable(candidate.Availability)
	})
}

func (f DataSourceCreateFormData) unavailableMethods(id string) []api.ConnectorMethod {
	descriptor := f.Connector(id)
	if descriptor == nil || descriptor.Availability.Code == api.ConnectorAvailabilityCodeOperatorDisabled {
		return nil
	}
	var methods []api.ConnectorMethod
	for _, method := range descriptor.Methods {
		if !ConnectorAvailable(method.Availability) {
			methods = append(methods, method)
		} else if id == "bigquery" && method.Id == "credentials" {
			reason := "Set up a service account through the API or CLI."
			method.Availability.Action = &reason
			methods = append(methods, method)
		}
	}
	return methods
}

func (f DataSourceCreateFormData) connectorUnavailableReason(id string) string {
	if descriptor := f.Connector(id); descriptor != nil && !ConnectorAvailable(descriptor.Availability) {
		if message := ConnectorAvailabilityMessage(descriptor.Availability); message != "" {
			return message
		}
		return "This connector is unavailable. Check the connector settings with your operator."
	}
	switch id {
	case "bigquery":
		if !f.MethodAvailable(id, "oauth") {
			return "Set up a service account through the API or ask the operator to configure Google OAuth for browser setup."
		}
	case "github":
		if !f.GitHubConnectionAvailable {
			return "Connect the organization GitHub App before creating a managed GitHub data source."
		}
		if len(f.GitHubRepositories) == 0 {
			return "Grant the organization GitHub App access to a repository before creating a GitHub data source."
		}
	case "gitlab":
		if f.GitLabRepositoryError != "" {
			return f.GitLabRepositoryError
		}
		if !f.GitLabConnectionAvailable {
			return "Connect GitLab in organization settings before selecting a managed repository. Use Generic Git for manual credentials."
		}
		if len(f.GitLabRepositories) == 0 {
			return "Grant the organization GitLab connection access to a repository before creating a GitLab data source."
		}
	}
	return ""
}

type ConnectorAffectedPipeline struct {
	Name string
	Href string
}

func ConnectorAvailable(availability api.ConnectorAvailability) bool {
	return availability.Code == api.ConnectorAvailabilityCodeAvailable
}

func DataSourceConnectorAvailable(source api.DataSource) bool {
	return source.Availability == nil || ConnectorAvailable(*source.Availability)
}

func ConnectorAvailabilityMessage(value api.ConnectorAvailability) string {
	var parts []string
	if value.Reason != nil {
		parts = append(parts, *value.Reason)
	}
	if value.Action != nil {
		parts = append(parts, *value.Action)
	}
	return strings.Join(parts, " ")
}

func connectorTypeName(kind api.DataSourceType, id *string) string {
	if kind == api.DataSourceTypeRegistered && id != nil {
		return *id
	}
	return string(kind)
}
