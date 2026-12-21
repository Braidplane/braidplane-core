package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/cli/apiclient"
)

func newCLIClientWithStaticResponse(t *testing.T, status int, contentType, body string) *cliAPIClient {
	t.Helper()
	return newCLIClientWithResponseReader(t, status, contentType, strings.NewReader(body))
}

func newCLIClientWithResponseReader(t *testing.T, status int, contentType string, body io.Reader) *cliAPIClient {
	t.Helper()
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{Request: r, StatusCode: status, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(body)}, nil
	})
	client, err := api.NewClientWithResponses("https://example.invalid", api.WithHTTPClient(&http.Client{Transport: transport}))
	require.NoError(t, err)
	return &cliAPIClient{openapi: client, organization: "acme"}
}

func TestCLIClientRejectsProxyErrorsMissingPayloadsAndInterruptedReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	for _, op := range []struct {
		name    string
		success int
		call    func(c *cliAPIClient) (any, error)
	}{
		{"listPipelines", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listPipelines(ctx, "project", nil) }},
		{"getPipeline", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getPipeline(ctx, "project", "sample") }},
		{"updatePipeline", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.updatePipeline(ctx, "project", "sample", api.UpdatePipeline{})
		}},
		{"validatePipeline", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.validatePipeline(ctx, "project", "prod", api.PipelineValidationRequest{})
		}},
		{"formatPipelineSpec", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.formatPipelineSpec(ctx, api.PipelineSpecFormatRequest{}) }},
		{"getProofConfiguration", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getProofConfiguration(ctx, "source") }},
		{"setProofConfiguration", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.setProofConfiguration(ctx, "source", api.DataSourceProofSettings{})
		}},
		{"getProofReceipt", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getProofReceipt(ctx, "project", "prod", "receipt") }},
		{"listEvents", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listEvents(ctx, nil) }},
		{"listPipelineVersions", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listPipelineVersions(ctx, "project", "sample", nil) }},
		{"listPipelineRuns", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listPipelineRuns(ctx, "project", "prod", nil) }},
		{"listPipelineTriggers", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listPipelineTriggers(ctx, "project", "prod", nil) }},
		{"getPipelineTrigger", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getPipelineTrigger(ctx, "project", "prod", "sample") }},
		{"createPipelineTrigger", http.StatusCreated, func(c *cliAPIClient) (any, error) {
			return c.createPipelineTrigger(ctx, "project", "prod", api.NewPipelineTrigger{})
		}},
		{"updatePipelineTrigger", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.updatePipelineTrigger(ctx, "project", "prod", "sample", api.UpdatePipelineTrigger{})
		}},
		{"deletePipelineTrigger", http.StatusNoContent, func(c *cliAPIClient) (any, error) {
			return nil, c.deletePipelineTrigger(ctx, "project", "prod", "sample")
		}},
		{"rotatePipelineWebhookSecret", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.rotatePipelineWebhookSecret(ctx, "project", "prod", "sample")
		}},
		{"getPipelineRun", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getPipelineRun(ctx, "project", "prod", "sample") }},
		{"listPipelineRunTriggerRetryAttempts", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.listPipelineRunTriggerRetryAttempts(ctx, "project", "prod", "sample")
		}},
		{"executePipeline", http.StatusAccepted, func(c *cliAPIClient) (any, error) {
			return c.executePipeline(ctx, "project", "prod", "sample", api.ExecutePipelineRequest{})
		}},
		{"deployPipeline", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.deployPipeline(ctx, "project", "prod", "sample", api.PipelineDeploymentRequest{})
		}},
		{"getPipelineVersion", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getPipelineVersion(ctx, "project", "sample", "hash") }},
		{"getPipelineDraft", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getPipelineDraft(ctx, "project", "sample") }},
		{"deletePipelineDraft", http.StatusNoContent, func(c *cliAPIClient) (any, error) { return nil, c.deletePipelineDraft(ctx, "project", "sample") }},
		{"savePipelineDraft", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.savePipelineDraft(ctx, "project", "sample", api.SavePipelineDraftRequest{})
		}},
		{"publishPipelineDraft", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.publishPipelineDraft(ctx, "project", "sample", api.PublishPipelineDraftRequest{})
		}},
		{"applyPipelines", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.applyPipelines(ctx, "project", api.PipelineReconcileRequest{})
		}},
		{"bootstrapPipelineCheckpoints", http.StatusNoContent, func(c *cliAPIClient) (any, error) {
			return nil, c.bootstrapPipelineCheckpoints(ctx, "project", "prod", "sample", api.BootstrapPipelineCheckpointsRequest{})
		}},
		{"refreshPipelineDraftProposal", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.refreshPipelineDraftProposal(ctx, "project", "sample") }},
		{"getUserProfile", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getUserProfile(ctx) }},
		{"updateUserProfile", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.updateUserProfile(ctx, api.UpdateUserProfile{}) }},
		{"listOrganizations", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listOrganizations(ctx, nil) }},
		{"createOrganization", http.StatusCreated, func(c *cliAPIClient) (any, error) { return c.createOrganization(ctx, api.NewOrganization{}) }},
		{"getOrganization", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getOrganization(ctx, "acme") }},
		{"updateOrganization", http.StatusNoContent, func(c *cliAPIClient) (any, error) { return nil, c.updateOrganization(ctx, api.UpdateOrganization{}) }},
		{"listMyMemberInvitations", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listMyMemberInvitations(ctx, nil) }},
		{"acceptMyMemberInvitation", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.acceptMyMemberInvitation(ctx, "acme", "sample") }},
		{"declineMyMemberInvitation", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.declineMyMemberInvitation(ctx, "acme", "sample") }},
		{"listNotifications", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listNotifications(ctx, nil) }},
		{"getNotification", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getNotification(ctx, "sample") }},
		{"acknowledgeNotification", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.acknowledgeNotification(ctx, "sample") }},
		{"resolveNotification", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.resolveNotification(ctx, "sample") }},
		{"listNotificationConnections", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listNotificationConnections(ctx) }},
		{"createNotificationConnection", http.StatusCreated, func(c *cliAPIClient) (any, error) {
			return c.createNotificationConnection(ctx, api.NewNotificationConnection{})
		}},
		{"connectNotificationConnection", http.StatusCreated, func(c *cliAPIClient) (any, error) { return c.connectNotificationConnection(ctx, "sample") }},
		{"disconnectNotificationConnection", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.disconnectNotificationConnection(ctx, "sample") }},
		{"getOrganizationRetentionPolicy", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.getOrganizationRetentionPolicy(ctx) }},
		{"updateOrganizationRetentionPolicy", http.StatusOK, func(c *cliAPIClient) (any, error) {
			return c.updateOrganizationRetentionPolicy(ctx, api.OrganizationRetentionPolicy{})
		}},
		{"listOrganizationRetentionRuns", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listOrganizationRetentionRuns(ctx) }},
		{"listSecurityAuditEvents", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.listSecurityAuditEvents(ctx, nil) }},
		{"exportSecurityAuditEvents", http.StatusOK, func(c *cliAPIClient) (any, error) { return c.exportSecurityAuditEvents(ctx, nil) }},
	} {
		t.Run(op.name, func(t *testing.T) {
			c := newCLIClientWithStaticResponse(t, http.StatusBadGateway, "text/plain", "private proxy diagnostics")
			result, err := op.call(c)
			require.Nil(t, result)
			require.ErrorContains(t, err, "status 502")
			require.NotContains(t, err.Error(), "private proxy diagnostics")

			// A nominally successful HTML page must never become an empty resource.
			if op.success != http.StatusNoContent && op.name != "exportSecurityAuditEvents" {
				c = newCLIClientWithStaticResponse(t, op.success, "text/html", "<html>login</html>")
				result, err = op.call(c)
				require.Nil(t, result)
				require.ErrorContains(t, err, "missing")
			}

			c = newCLIClientWithResponseReader(t, op.success, "application/json", iotest.ErrReader(io.ErrUnexpectedEOF))
			result, err = op.call(c)
			require.Nil(t, result)
			require.ErrorContains(t, err, io.ErrUnexpectedEOF.Error())
		})
	}
}

func TestCLITriggerCreationRejectsMismatchedWebhookSecretIssuance(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := newCLIClientWithStaticResponse(t, http.StatusCreated, "application/json", "{}")
	_, err := c.createPipelineTrigger(ctx, "orders", "prod", api.NewPipelineTrigger{Type: api.PipelineTriggerTypeWebhook})
	require.ErrorContains(t, err, "missing webhook secret")
	c = newCLIClientWithStaticResponse(t, http.StatusCreated, "application/json", `{"webhook_secret":{"secret":"private-value"}}`)
	_, err = c.createPipelineTrigger(ctx, "orders", "prod", api.NewPipelineTrigger{Type: api.PipelineTriggerTypeSchedule})
	require.ErrorContains(t, err, "schedule trigger included a webhook secret")
	require.NotContains(t, err.Error(), "private-value")
}

func TestCLIAccountClientDecodesOrganizationsAndInvitations(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := newCLIClientWithStaticResponse(t, http.StatusOK, "application/json", `{"organizations":[{"slug":"acme"}],"next_cursor":"page-two"}`)
	orgs, err := client.listOrganizations(ctx, nil)
	require.NoError(t, err)
	require.Len(t, orgs.Organizations, 1)
	require.Equal(t, "acme", orgs.Organizations[0].Slug)
	require.NotNil(t, orgs.NextCursor)
	require.Equal(t, "page-two", *orgs.NextCursor)

	client = newCLIClientWithStaticResponse(t, http.StatusCreated, "application/json", `{"slug":"new-org"}`)
	org, err := client.createOrganization(ctx, api.NewOrganization{Name: "New org"})
	require.NoError(t, err)
	require.Equal(t, "new-org", org.Slug)
	client = newCLIClientWithStaticResponse(t, http.StatusNoContent, "", "")
	require.NoError(t, client.updateOrganization(ctx, api.UpdateOrganization{Name: "Renamed"}))

	client = newCLIClientWithStaticResponse(t, http.StatusOK, "application/json", `{"invitations":[{"slug":"invite"}]}`)
	invitations, err := client.listMyMemberInvitations(ctx, nil)
	require.NoError(t, err)
	require.Len(t, invitations.Invitations, 1)
	require.Equal(t, "invite", invitations.Invitations[0].Slug)

	client = newCLIClientWithStaticResponse(t, http.StatusOK, "application/json", `{"invitation":{"slug":"invite","organization_slug":"acme"}}`)
	accepted, err := client.acceptMyMemberInvitation(ctx, "acme", "invite")
	require.NoError(t, err)
	require.Equal(t, "acme", accepted.Invitation.OrganizationSlug)
	client = newCLIClientWithStaticResponse(t, http.StatusOK, "application/json", `{"slug":"other","organization_slug":"acme"}`)
	declined, err := client.declineMyMemberInvitation(ctx, "acme", "other")
	require.NoError(t, err)
	require.Equal(t, "other", declined.Slug)
}
