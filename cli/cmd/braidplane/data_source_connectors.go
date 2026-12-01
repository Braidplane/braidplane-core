package main

import (
	"context"
	"fmt"
	"io"
	"net/http"

	api "github.com/Braidplane/braidplane-core/cli/apiclient"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type listConnectorDescriptorsCommand struct {
	apiAuthFlags
	cliOutputOptions
}

func (c *listConnectorDescriptorsCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	response, err := client.openapi.ListConnectorDescriptorsWithResponse(context.Background(), client.organization)
	if err != nil {
		return xerror.Wrapf("list connector descriptors: %w", err)
	}
	if response.StatusCode() != http.StatusOK {
		return decodeAPIError(response.StatusCode(), response.Body)
	}
	if response.JSON200 == nil {
		return xerror.Unexpected().Detail("missing connector descriptors in API response")
	}
	return writeCLIOutput(output.stdout, connectedConnectors{Connectors: response.JSON200.Connectors}, c.Output)
}

type connectedConnectors struct {
	Connectors []api.ConnectorDescriptor `json:"connectors"`
}

func (r connectedConnectors) JSONValue() any { return r }

func (r connectedConnectors) WriteCLIText(writer io.Writer) error {
	for _, connector := range r.Connectors {
		if _, err := fmt.Fprintf(writer, "%s (%s)\n", connector.Id, connector.Availability.Code); err != nil {
			return xerror.Wrapf("write connector: %w", err)
		}
		for _, method := range connector.Methods {
			reason := ""
			if method.Availability.Reason != nil {
				reason = " " + *method.Availability.Reason
			}
			if method.Availability.Action != nil {
				reason += " " + *method.Availability.Action
			}
			if _, err := fmt.Fprintf(writer, "  %s (%s)%s\n", method.Name, method.Availability.Code, reason); err != nil {
				return xerror.Wrapf("write connector method: %w", err)
			}
		}
	}
	return nil
}
