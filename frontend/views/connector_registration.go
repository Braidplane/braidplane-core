package views

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/a-h/templ"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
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
	ID   string
	Name string
}

var bundledConnectorChoices = []ConnectorChoice{
	{"postgres", "Postgres"},
	{"mysql", "MySQL"},
	{"google_workspace", "Google Workspace"},
	{"bigquery", "BigQuery"},
	{"snowflake", "Snowflake"},
	{"mongodb", "MongoDB"},
	{"s3", "S3-compatible storage"},
	{"http", "HTTP"},
	{"stripe", "Stripe"},
	{"hubspot", "HubSpot"},
	{"git", "Git"},
	{"github", "GitHub"},
	{"gitlab", "GitLab"},
	{"ftp", "FTP"},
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
		return bundledConnectorChoices[:len(bundledConnectorChoices)-1]
	}
	choices := make([]ConnectorChoice, 0, len(f.Connectors))
	for _, choice := range bundledConnectorChoices {
		if descriptor := f.Connector(choice.ID); descriptor != nil && ConnectorAvailable(descriptor.Availability) && f.setupChannelMessage(choice.ID) == "" {
			choices = append(choices, choice)
		}
	}
	for _, descriptor := range f.Connectors {
		if strings.Contains(descriptor.Id, "/") && ConnectorAvailable(descriptor.Availability) {
			choices = append(choices, ConnectorChoice{descriptor.Id, descriptor.Name})
		}
	}
	return choices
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

func (f DataSourceCreateFormData) HasUnavailableConnectors() bool {
	for _, descriptor := range f.Connectors {
		if !ConnectorAvailable(descriptor.Availability) || f.setupChannelMessage(descriptor.Id) != "" {
			return true
		}
		for _, method := range descriptor.Methods {
			if !ConnectorAvailable(method.Availability) {
				return true
			}
		}
	}
	return false
}

func (f DataSourceCreateFormData) setupChannelMessage(id string) string {
	switch id {
	case "ftp":
		return "Set up an FTP connection through the API or CLI."
	case "bigquery":
		if !f.MethodAvailable(id, "oauth") {
			return "Set up a service account through the API or ask the operator to configure Google OAuth for browser setup."
		}
	}
	return ""
}

func (f DataSourceCreateFormData) ConnectorName(descriptor api.ConnectorDescriptor) string {
	for _, choice := range bundledConnectorChoices {
		if choice.ID == descriptor.Id {
			return choice.Name
		}
	}
	return descriptor.Name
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
