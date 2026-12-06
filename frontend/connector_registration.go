package frontend

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (r *Router) connectorDescriptors(c fiber.Ctx, org string) ([]api.ConnectorDescriptor, error) {
	resp, err := r.apiClient.ListConnectorDescriptorsWithResponse(c.Context(), org, frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie)))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode() == http.StatusNotFound {
		// Older backends only expose bundled setup and operations.
		return nil, nil
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, unexpectedBackendAPIResponse("list connectors", resp.StatusCode())
	}
	if resp.JSON200.Connectors == nil {
		return []api.ConnectorDescriptor{}, nil
	}
	return resp.JSON200.Connectors, nil
}

func (r *Router) loadConnectorChoices(c fiber.Ctx, org string, form *views.DataSourceCreateFormData) {
	if form.Connectors != nil || form.ConnectorError != "" {
		return
	}
	descriptors, err := r.connectorDescriptors(c, org)
	var responseErr *backendAPIResponseError
	if xerror.As(err, &responseErr) && responseErr.status == http.StatusForbidden {
		setup, setupErr := r.apiClient.PrepareDataSourceSetupWithResponse(c.Context(), org, frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie)))
		if setupErr == nil && setup.JSON200 != nil && setup.JSON200.Connectors != nil {
			descriptors, err = *setup.JSON200.Connectors, nil
		}
	}
	if err != nil {
		form.ConnectorError = "Connector availability could not be loaded. Reload to try again."
		r.logRenderedBackendAPIFailure(c, "list connectors", err, org, "")
		return
	}
	form.Connectors = descriptors
	if form.Type == "hubspot" && !form.MethodAvailable("hubspot", "oauth") {
		form.HubSpotAuthType = "private_app"
	}
	if form.Type == "hubspot" && !form.MethodAvailable("hubspot", "token") {
		form.HubSpotAuthType = "oauth2"
	}
	if descriptor := form.Connector(form.Type); descriptor != nil && strings.Contains(form.Type, "/") {
		form.RegisteredValues = registeredPublicFormValues(c, "registered_config_", descriptor.Config)
	}
}

func (r *Router) registeredDescriptor(c fiber.Ctx, org, id string) (*api.ConnectorDescriptor, error) {
	descriptors, err := r.connectorDescriptors(c, org)
	if err != nil {
		return nil, err
	}
	for i := range descriptors {
		if descriptors[i].Id == id && descriptors[i].Availability.Code == api.ConnectorAvailabilityCodeAvailable {
			return &descriptors[i], nil
		}
	}
	return nil, xerror.Unavailable(xerror.DataSource).WithPublicDetail("This connector is unavailable. Check the connector settings with your operator.")
}

func registeredPublicFormValues(c fiber.Ctx, prefix string, fields *[]api.ConnectorField) map[string]string {
	if fields == nil {
		return nil
	}
	values := make(map[string]string, len(*fields))
	for _, field := range *fields {
		values[field.Key] = c.FormValue(prefix + field.Key)
	}
	return values
}

func registeredFormFields(c fiber.Ctx, prefix string, fields *[]api.ConnectorField) (map[string]any, string) {
	values := map[string]any{}
	if fields == nil {
		return values, ""
	}
	for _, field := range *fields {
		value := c.FormValue(prefix + field.Key)
		if value == "" {
			if field.Required {
				return nil, "Enter a value for " + field.Label + "."
			}
			continue
		}
		switch field.Type {
		case api.ConnectorFieldTypeInteger:
			integer, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, "Enter a whole number for " + field.Label + "."
			}
			values[field.Key] = integer
		case api.ConnectorFieldTypeBoolean:
			enabled, err := strconv.ParseBool(value)
			if err != nil {
				return nil, "Choose Yes or No for " + field.Label + "."
			}
			values[field.Key] = enabled
		default:
			values[field.Key] = value
		}
	}
	return values, ""
}

func registeredTokenFields(descriptor *api.ConnectorDescriptor) *[]api.ConnectorField {
	for _, method := range descriptor.Methods {
		if method.Id == "token" && method.Availability.Code == api.ConnectorAvailabilityCodeAvailable {
			return method.Secrets
		}
	}
	return nil
}

func (r *Router) createDataSourceFormPayload(c fiber.Ctx, org string, form *views.DataSourceCreateFormData) (api.CreateDataSourceBody, string) {
	var payload api.CreateDataSourceBody
	if c.FormValue("setup_only") == "true" && form.Type == "http" &&
		(form.HTTPAuth.Mode == "authorization_code" || form.HTTPAuth.Mode == "client_credentials") {
		return payload, "HTTP OAuth requires access to the saved data source settings to finish connecting."
	}
	if !strings.Contains(form.Type, "/") {
		typed, message := buildCreateDataSourcePayloadWithPrivateHosts(c, r.allowPrivateDataSourceHosts)
		if message != "" {
			return payload, message
		}
		if err := payload.FromCreateDataSourceRequest(typed); err != nil {
			return payload, "Could not prepare the data source."
		}
		return payload, ""
	}
	r.loadConnectorChoices(c, org, form)
	descriptor := form.Connector(form.Type)
	if descriptor == nil || descriptor.Availability.Code != api.ConnectorAvailabilityCodeAvailable {
		return payload, "This connector is unavailable. Check the connector settings with your operator."
	}
	if form.Name == "" {
		return payload, "Enter a data source name."
	}
	fields, fieldError := registeredFormFields(c, "registered_config_", descriptor.Config)
	if fieldError != "" {
		return payload, fieldError
	}
	credentials, fieldError := registeredFormFields(c, "registered_secret_", registeredTokenFields(descriptor))
	if fieldError != "" {
		return payload, fieldError
	}
	request := api.CreateRegisteredDataSourceRequest{
		ConnectorId: form.Type, Name: form.Name,
		Config:      api.RegisteredConnectorConfig{RegisteredFields: fields},
		Credentials: api.RegisteredConnectorCredentials{RegisteredSecrets: &credentials},
	}
	if form.Slug != "" {
		request.Slug = &form.Slug
	}
	if err := payload.FromCreateRegisteredDataSourceRequest(request); err != nil {
		return payload, "Could not prepare the registered data source."
	}
	return payload, ""
}

func toTestDataSourceConnectionBody(create api.CreateDataSourceBody) (api.TestDataSourceConnectionBody, error) {
	var payload api.TestDataSourceConnectionBody
	registered, err := create.AsCreateRegisteredDataSourceRequest()
	if err != nil {
		return payload, err
	}
	if registered.ConnectorId != "" {
		err = payload.FromTestRegisteredDataSourceConnectionRequest(api.TestRegisteredDataSourceConnectionRequest{
			ConnectorId: registered.ConnectorId, Config: registered.Config, Credentials: registered.Credentials,
		})
		return payload, err
	}
	typed, err := create.AsCreateDataSourceRequest()
	if err != nil {
		return payload, err
	}
	draft, err := toTestDataSourceConnectionPayload(typed)
	if err != nil {
		return payload, err
	}
	err = payload.FromTestDataSourceConnectionRequest(draft)
	return payload, err
}

func (r *Router) loadSourceConnectorContext(c fiber.Ctx, org string, ds *api.DataSource, form *views.DataSourceUpdateFormData) {
	if !views.DataSourceConnectorAvailable(*ds) {
		form.AffectedPipelines, form.AffectedPipelinesIncomplete = r.affectedConnectorPipelines(c, org, ds.Slug)
		return
	}
	if ds.ConnectorId == nil {
		return
	}
	descriptor, err := r.registeredDescriptor(c, org, *ds.ConnectorId)
	if err != nil {
		return
	}
	form.Registered = descriptor
	config, err := ds.Config.AsRegisteredConnectorConfig()
	if err != nil {
		return
	}
	form.RegisteredValues = make(map[string]string, len(config.RegisteredFields))
	for key, value := range config.RegisteredFields {
		form.RegisteredValues[key] = views.RegisteredFieldValue(value)
	}
	form.RegisteredSecrets = registeredTokenFields(descriptor)
}

func (r *Router) updateDataSourceFormPayload(c fiber.Ctx, org string) (api.UpdateDataSourceJSONRequestBody, string) {
	if c.FormValue("type") != string(api.DataSourceTypeRegistered) {
		return buildUpdateDataSourcePayloadWithPrivateHosts(c, r.allowPrivateDataSourceHosts)
	}
	name := strings.TrimSpace(c.FormValue("name"))
	if name == "" {
		return api.UpdateDataSourceJSONRequestBody{}, validationNameRequiredMessage
	}
	payload := api.UpdateDataSourceJSONRequestBody{Name: &name}
	id := c.FormValue("connector_id")
	if id == "" {
		return payload, ""
	}
	descriptor, err := r.registeredDescriptor(c, org, id)
	if err != nil {
		return payload, "Connection settings are unavailable for this connector."
	}
	fields, fieldError := registeredFormFields(c, "registered_config_", descriptor.Config)
	if fieldError != "" {
		return payload, fieldError
	}
	payload.Config = &api.DataSourceConfig{}
	if err := payload.Config.FromRegisteredConnectorConfig(api.RegisteredConnectorConfig{RegisteredFields: fields}); err != nil {
		return payload, "Could not prepare the registered connection settings."
	}
	return payload, ""
}

func (r *Router) updateDataSourceCredentialFormPayload(c fiber.Ctx, org string, source *api.DataSource) (api.UpdateDataSourceCredentialsJSONRequestBody, string) {
	if source.ConnectorId == nil {
		return buildUpdateDataSourceCredentialsPayloadForDataSource(c, source)
	}
	payload := api.UpdateDataSourceCredentialsJSONRequestBody{}
	descriptor, err := r.registeredDescriptor(c, org, *source.ConnectorId)
	if err != nil {
		return payload, "Credential rotation is unavailable for this connector."
	}
	credentials, fieldError := registeredFormFields(c, "registered_secret_", registeredTokenFields(descriptor))
	if fieldError != "" {
		return payload, fieldError
	}
	if err := payload.Credentials.FromRegisteredConnectorCredentials(api.RegisteredConnectorCredentials{RegisteredSecrets: &credentials}); err != nil {
		return payload, "Could not prepare the registered connection credentials."
	}
	return payload, ""
}

func (r *Router) queryConnectorDescriptor(c fiber.Ctx, org string, source *api.DataSource) *api.ConnectorDescriptor {
	if source == nil || source.ConnectorId == nil || !views.DataSourceConnectorAvailable(*source) {
		return nil
	}
	descriptor, _ := r.registeredDescriptor(c, org, *source.ConnectorId)
	return descriptor
}

func prepareRegisteredQueryForm(c fiber.Ctx, form *views.QueryEditorFormData, descriptor *api.ConnectorDescriptor) {
	form.StatementType = "registered"
	if descriptor == nil || descriptor.Operations == nil {
		return
	}
	form.RegisteredOperations = *descriptor.Operations
	if key := c.FormValue("registered_operation"); key != "" {
		form.RegisteredOperation = key
		for _, operation := range form.RegisteredOperations {
			if operation.Key == key {
				form.RegisteredValues = registeredPublicFormValues(c, "registered_operation_"+key+"_", operation.Fields)
				return
			}
		}
	}
	if form.RegisteredOperation == "" && len(form.RegisteredOperations) > 0 {
		form.RegisteredOperation = form.RegisteredOperations[0].Key
	}
}

func (r *Router) affectedConnectorPipelines(c fiber.Ctx, org, source string) ([]views.ConnectorAffectedPipeline, bool) {
	ctx, cookie := c.Context(), c.Get(fiber.HeaderCookie)
	projects, _, _, err := r.listAllProjectsViaAPI(ctx, cookie, org)
	if err != nil {
		return nil, true
	}
	var affected []views.ConnectorAffectedPipeline
	incomplete := false
	for _, project := range projects {
		environments, _, _, err := r.listProjectEnvironmentsViaAPI(ctx, cookie, org, project.Slug)
		if err != nil {
			incomplete = true
			continue
		}
		linked := map[string]string{}
		for _, environment := range environments.ProjectEnvironments {
			bindings, _, _, err := r.listDataSourceBindingsViaAPI(ctx, cookie, org, project.Slug, environment.EnvironmentSlug)
			if err != nil {
				incomplete = true
				continue
			}
			for _, binding := range bindings.DataSourceBindings {
				if binding.DataSourceSlug == source {
					linked[binding.PipelineSlug] = environment.EnvironmentSlug
				}
			}
		}
		if len(linked) == 0 {
			continue
		}
		pipelines, _, _, err := r.listAllPipelinesViaAPI(ctx, cookie, org, project.Slug)
		if err != nil {
			incomplete = true
			continue
		}
		for _, pipeline := range pipelines {
			if environment, ok := linked[pipeline.Slug]; ok {
				href := fmt.Sprintf("/orgs/%s/projects/%s/pipelines/%s?environment_slug=%s", org, project.Slug, pipeline.Slug, environment)
				affected = append(affected, views.ConnectorAffectedPipeline{Name: pipeline.Name, Href: href})
			}
		}
	}
	return affected, incomplete
}
