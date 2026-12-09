package http

import (
	"context"
	"encoding/json"
	"math"
	"math/big"
	"strconv"
	"strings"

	apischema "github.com/Braidplane/braidplane-core/api-schema"
	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

type mcpCoreTool struct {
	Name, Operation, SuccessStatus, Effect, Acceptance string
	Omissions                                          []apischema.MCPFieldOmission
}

// MCPPublicToolContract describes a Community tool without installation or grant filtering.
type MCPPublicToolContract struct {
	Name          string                         `json:"name"`
	Operation     string                         `json:"operation"`
	SuccessStatus string                         `json:"successStatus"`
	Effect        string                         `json:"effect"`
	Acceptance    string                         `json:"acceptance"`
	Contract      apischema.MCPOperationContract `json:"contract"`
}

func PublicMCPToolContracts() ([]MCPPublicToolContract, error) {
	tools := make([]MCPPublicToolContract, 0, len(mcpCoreToolDefinitions))
	for _, tool := range mcpCoreToolDefinitions {
		contract, err := coreMCPOperationSchema(tool)
		if err != nil {
			return nil, err
		}
		if tool.Operation == "createQuery" || tool.Operation == "updateQuery" {
			contract.OutputSchema, err = apischema.MCPObjectSchema("QueryWriteReceipt")
			if err != nil {
				return nil, err
			}
			contract.Description += " Returns the saved query and data source slugs."
		}
		if tool.Operation == "compilePipelineVersion" {
			contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineCompilationReceipt")
			if err != nil {
				return nil, err
			}
			contract.Description += " Returns the retained plan digest and authored version hash. Use get_pipeline_compiled_plan to inspect the retained identity."
		}
		if tool.Operation == "createPipelineTrigger" || tool.Operation == "updatePipelineTrigger" {
			contract.InputSchema, err = delegatedTriggerToolSchema(contract.InputSchema, tool.Operation)
			if err != nil {
				return nil, err
			}
		}
		if tool.Operation == "updateDataSource" {
			contract.InputSchema, err = delegatedDataSourceUpdateToolSchema(contract.InputSchema)
			if err != nil {
				return nil, err
			}
			contract.OutputSchema, err = apischema.MCPObjectSchema("DataSourceUpdateReceipt")
			if err != nil {
				return nil, err
			}
			contract.Description += " Returns the source slug, display name and read-only state, plus the active state when disabling Snowflake. Use get_data_source to read the retained configuration or cached schema."
			contract.Description += " Use prepare_data_source_configuration_edit to change connection settings in the signed-in Core browser."
			for i := range contract.Responses {
				if contract.Responses[i].Status == tool.SuccessStatus {
					contract.Responses[i].Example = dataSourceUpdateReceipt{
						DataSourceSlug: "prod-db", Name: "Production Database (Updated)", ReadOnly: false,
					}
					contract.Responses[i].Examples = nil
				}
			}
		}
		if tool.Operation == "createProjectRepository" {
			contract.Description = "Save one private GitHub or GitLab repository target and return its Core review URL. Requires organization update, project update, and data source create permissions. For GitLab, call provision_project_gitlab_repository_setup, bind_project_gitlab_repository_setup_source, attach_data_source_organization_gitlab_connection, then adopt_project_pipeline_backend with the exact repository and saved branch and directory. Provisioning and source binding require separate delegated consent. For GitHub, open the exact Core review URL in a browser to approve and attach the saved repository, then use get_project_repository_setup_attempt to read the outcome."
		}
		if tool.Operation == "deployPipeline" {
			contract.InputSchema, err = reviewedDeploymentToolSchema(contract.InputSchema)
			if err != nil {
				return nil, err
			}
		}
		if tool.Operation == "importODCSArtifacts" {
			contract.OutputSchema, err = apischema.MCPObjectSchema("ODCSArtifactImportMCPReceipt")
			if err != nil {
				return nil, err
			}
			contract.Description += " Requires projects:create on the project and datasources:read on its saved Git data source, along with delegated user change consent or an active machine scope. Start with a preview to get the commit, source fingerprint and artifact count. Read each artifact by its zero-based index and follow next_byte_offset for more original bytes. Apply must repeat the exact previewed commit."
		}
		if tool.Operation == "setProjectPipelineBackend" {
			contract.InputSchema, err = delegatedProjectBackendToolSchema(contract.InputSchema)
			if err != nil {
				return nil, err
			}
		}
		if tool.Operation == "reconcilePipelines" {
			contract.InputSchema, err = apischema.MCPObjectSchema("PipelineReconcileMCPArguments")
			if err != nil {
				return nil, err
			}
			contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineReconcileMCPToolResult")
			if err != nil {
				return nil, err
			}
			contract.Description += " Requires pipelines:update on the project and datasources:read on its saved Git data source. Delegated calls use the saved pipeline directory. Pass the complete preview source as expected_source and its pipeline_dir to apply. Saved ODCS references also require read access to each contract. If details_truncated is true, call this tool with report_chunk containing the returned report ID and a zero-based sequence. Decode and concatenate the bytes in sequence order and verify the receipt digest. The original grant and current read permissions are required for every chunk."
		}
		if tool.Operation == "executeQuery" {
			contract.Description += " The tool waits within the MCP request limit. If authorized to read query history, use the Core REST history endpoint for retained results that exceed the MCP result limit."
		}
		if authorization.DelegationScopeKey(authorization.SourceDelegatedInstance, tool.Operation) != "" {
			contract.Description = tool.Effect + " Requires current super-admin authority and separate browser approval for read-only instance inventory."
		}
		if tool.Operation == "refreshDataSourceSchema" {
			contract.Description += " Use get_data_source to check import status and get_cached_data_source_schema or get_cached_data_source_schema_page to read the cached data."
		}
		tools = append(tools, MCPPublicToolContract{tool.Name, tool.Operation, tool.SuccessStatus, tool.Effect, tool.Acceptance, contract})
	}
	return tools, nil
}

func coreMCPOperationSchema(tool mcpCoreTool) (apischema.MCPOperationContract, error) {
	if tool.Operation == "executePipeline" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineRunStartReceipt")
		contract.Description += " Pass a stable run_slug to recover its identity if the response is interrupted. With pipeline read permission, use read_run_progress or get_pipeline_run to follow the returned run."
		return contract, err
	}
	if tool.Operation == "exportSecurityAuditEvents" {
		contract, err := apischema.MCPTextOperationSchema(tool.Operation, tool.SuccessStatus, "text/csv", "csv", tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.Description += " The MCP tool returns the complete CSV in `csv` when it fits the 96 KiB encoded result limit. Narrow the date range or use the authorized REST CSV export for larger results."
		return contract, nil
	}
	if tool.Operation == "setDataSourceProofConfiguration" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus)
		if err != nil {
			return contract, err
		}
		source, err := apischema.MCPOperationSchema("getDataSourceProofConfiguration", "200")
		if err != nil {
			return contract, err
		}
		contract.InputSchema, contract.BodyExample = source.InputSchema, nil
		contract.OutputSchema, err = apischema.MCPObjectSchema("ProofDisableMCPReceipt")
		contract.Description = "Disable Proof assessments and check publication for one repository data source. Existing targets and history are retained. Requires update permission on the data source and organization-wide pipeline update permission. Use enable_data_source_proof to apply enabled settings. Inspect retained configuration with get_data_source_proof_configuration, which requires datasources:read on the selected source and organization-wide pipelines:read."
		for i := range contract.Responses {
			if contract.Responses[i].Status == tool.SuccessStatus {
				contract.Responses[i].Example = mcpProofDisableReceipt{DataSourceSlug: "orders-repo"}
				contract.Responses[i].Examples = nil
			}
		}
		return contract, err
	}
	if tool.Operation == "listProofConfigurations" {
		return apischema.MCPArrayOperationSchema(tool.Operation, tool.SuccessStatus, mcpProofConfigurationsField)
	}
	if tool.Operation == "publishPipelineDraft" || tool.Operation == "refreshPipelineDraftProposal" || tool.Operation == authorization.OperationUpdatePipeline {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineDraftProposalReceipt")
		contract.Description += " Use get_pipeline_draft to follow the proposal. If the draft exceeds the MCP result limit, use the authorized REST draft endpoint."
		return contract, err
	}
	if tool.Operation == "validatePipeline" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineValidationMCPResult")
		contract.Description += " Oversized results retain the validation verdict and any stored record identifiers, with details_truncated set. Use get_pipeline_validation_result or get_drift_impact_report to check the retained record when an identifier is present."
		return contract, err
	}
	if tool.Operation == "testAlertDestination" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("AlertDestinationTestMCPReceipt")
		contract.Description += " The MCP receipt includes the number of recipients without per-delivery job metadata."
		return contract, err
	}
	if tool.Operation == "listNotificationConnections" {
		return apischema.MCPArrayOperationSchema(tool.Operation, tool.SuccessStatus, "connections")
	}
	if tool.Operation == "getProjectRepositorySetup" {
		return apischema.MCPOptionalOperationResult(tool.Operation, tool.SuccessStatus, tool.Omissions...)
	}
	if tool.Operation == "savePipelineDraft" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineDraftSaveReceipt")
		contract.Description += " The MCP tool returns the pipeline slug and draft hash. Use `get_pipeline_draft` to read the draft, or the authorized REST draft endpoint if the draft exceeds the MCP result limit. On `PIPELINE_DRAFT_CONFLICT`, read the current pipeline version, reapply your edits to its spec, and retry with that version's hash."
		return contract, err
	}
	if tool.Operation == "createPipelineProposal" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineCreationMCPReceipt")
		contract.Description += " With pipeline read permission, use get_pipeline_creation_proposal and the returned creation_slug to follow the saved proposal. Use the authorized REST detail endpoint if the full definition exceeds the MCP result limit."
		return contract, err
	}
	if tool.Operation == "replayPipelineWebhookDelivery" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return apischema.MCPOperationContract{}, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("PipelineWebhookReplayReceipt")
		contract.Description += " Use get_pipeline_webhook_delivery with the returned delivery and trigger identifiers to follow the attempt."
		return contract, err
	}
	if tool.Operation == "getOrganizationGitHubAppConnection" || tool.Operation == "getOrganizationGitLabConnection" {
		contract, err := apischema.MCPOptionalOperationResult(tool.Operation, tool.SuccessStatus, tool.Omissions...)
		if err != nil {
			return contract, err
		}
		contract.Description += " An empty object means the organization has no saved connection."
		return contract, nil
	}
	if tool.Operation == "prepareProofObservation" {
		contract, err := apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus)
		if err != nil {
			return contract, err
		}
		contract.OutputSchema, err = apischema.MCPObjectSchema("ProofObservationReviewPreparation")
		return contract, err
	}
	return apischema.MCPOperationSchema(tool.Operation, tool.SuccessStatus, tool.Omissions...)
}

var mcpDelegatedProposalOmissions = []apischema.MCPFieldOmission{
	{Component: "PipelineCreationProposal", Property: "proposal_url"},
	{Component: "PipelineCreationProposal", Property: "proposal_provider"},
	{Component: "PipelineCreationProposal", Property: "proposal_state"},
	{Component: "PipelineCreationProposal", Property: "branch_name"},
	{Component: "PipelineCreationProposal", Property: "branch_head_sha"},
}

var mcpCoreToolDefinitions = []mcpCoreTool{
	{"list_alert_destinations", "listAlertDestinations", "200", "lists authorized alert destinations", "organization scope and legacy configuration redaction", nil},
	{"create_alert_destination", "createAlertDestination", "201", "creates an email or Slack alert destination without sending a delivery", "organization scope and selected Slack connection authority", nil},
	{"update_alert_destination", "updateAlertDestination", "200", "replaces the selected alert destination's non-secret settings", "destination update and selected Slack connection authority", nil},
	{"get_alert_destination", "getAlertDestination", "200", "reads one alert destination", "exact destination scope and legacy configuration redaction", nil},
	{"delete_alert_destination", "deleteAlertDestination", "204", "deletes an alert destination and removes its policy bindings", "exact target, change consent and required security audit", nil},
	{"test_alert_destination", "testAlertDestination", "202", "queues an ephemeral test notification to the selected saved destination", "exact destination update, shared organization rate limit and worker authorization", nil},
	{"list_alert_policies", "listAlertPolicies", "200", "lists authorized alert policies", "organization scope and page parity", nil},
	{"get_alert_policy", "getAlertPolicy", "200", "reads one alert policy", "exact policy scope", nil},
	{"update_alert_policy", "updateAlertPolicy", "200", "changes alert routing and its destination bindings", "exact existing policy, new parent on moves, and destination checks", nil},
	{"create_alert_policy", "createAlertPolicy", "201", "sets up alert routing for an authorized scope", "exact policy parent and destination bindings with audited actor", nil},
	{"delete_alert_policy", "deleteAlertPolicy", "204", "deletes an alert policy and its routing bindings", "exact target, change consent and required security audit", nil},
	{"list_alert_policy_source_metadata", "listAlertPolicySourceMetadata", "200", "lists source selector metadata for alert policies", "independent event read scope for observed source references", nil},
	{"list_notification_connections", "listNotificationConnections", "200", "lists safe metadata for managed notification connections", "organization scope and credentials omitted", nil},
	{"create_notification_connection", "createNotificationConnection", "201", "creates a pending Slack notification connection without provider contact", "organization scope and audit with no stored secret or install", nil},
	{"disconnect_notification_connection", "disconnectNotificationConnection", "200", "revokes the selected local Slack notification connection", "exact connection scope and required audit without provider contact", []apischema.MCPFieldOmission{{Component: "CredentialOAuthMetadata", Property: "failure_code"}, {Component: "CredentialOAuthMetadata", Property: "failure_message"}}},
	{"enable_data_source_proof", "enableDataSourceProof", "200", "enables recurring Proof assessments and optional provider checks for exact targets on a saved GitHub or GitLab repository", "current source and target authorization retained from the originating OAuth grant or machine registration", nil},
	{"disable_data_source_proof", "setDataSourceProofConfiguration", "200", "disables Proof and provider check publication without contacting the provider", "exact source scope, organization pipeline update permission and required audit", nil},
	{"get_data_source_proof_configuration", "getDataSourceProofConfiguration", "200", "reads saved Proof settings and available targets", "source scope and separate organization pipeline authority", nil},
	{"list_proof_configurations", "listProofConfigurations", "200", "lists saved Proof configurations in the organization", "organization scope for source and pipeline authority", nil},
	{"get_project_readiness", "getProjectReadiness", "200", "evaluates readiness of saved pipelines across a project’s environments", "project scope and independent access to related saved operations", nil},
	{"get_pipeline_readiness", "getPipelineReadiness", "200", "evaluates readiness of one saved pipeline across its project’s environments", "exact pipeline scope and independent access to related saved operations", nil},
	{"revalidate_pipeline", "revalidatePipeline", "200", "revalidates the saved pipeline and records diagnostics for the selected environment", "exact deployment target, saved input authorization, retained validation record and separately consented in-app, Slack and email alerts", nil},
	{"validate_pipeline", "validatePipeline", "200", "validates a candidate and may record failed validation or contract impact", "exact environment and saved input authority, with independent consent and policy for writes", nil},
	{"prepare_project_pipeline_backend_template", "prepareProjectPipelineBackendTemplateReview", "200", "opens browser review to create a private GitHub repository from the Braidplane template and set the project backend", "exact project and source policy, reviewed state and no provider calls during preparation", nil},
	{"adopt_project_pipeline_backend", "setProjectPipelineBackend", "200", "adopts an existing Git repository or replaces the backend and removes pipelines absent from the new source", "exact project and saved source authority, plus pipeline update permission for replacement; matching GitLab setup attaches in the same transaction", []apischema.MCPFieldOmission{
		{Component: "SetProjectPipelineBackendRequest", Property: "provider_owner", FromInput: true},
		{Component: "SetProjectPipelineBackendRequest", Property: "repository_name", FromInput: true},
		{Component: "SetProjectPipelineBackendRequest", Property: "template_review_digest", FromInput: true},
	}},
	{"reconcile_pipelines", "reconcilePipelines", "200", "previews or applies the saved project's inbound Git pipeline reconciliation", "exact project and saved data source authority, immutable preview source and isolated provider reads", nil},
	{"list_pipeline_validation_results", "listPipelineValidationResults", "200", "lists durable validation status for a project environment", "environment scope and independent data-source authority", nil},
	{"get_pipeline_validation_result", "getPipelineValidationResult", "200", "reads the status of one retained validation result", "exact result scope and redacted diagnostics", nil},
	{"list_drift_impact_reports", "listDriftImpactReports", "200", "lists persisted schema drift and contract impact reports", "exact project or pipeline-filter scope and separate data-source authorization", nil},
	{"get_drift_impact_report", "getDriftImpactReport", "200", "reads the status of one retained drift or impact report", "exact report target, tenant isolation and redacted report details", nil},
	{"list_events", "listEvents", "200", "lists durable organization events", "organization scope and event field redaction", nil},
	{"list_security_audit_events", "listSecurityAuditEvents", "200", "lists retained security audit events", "strict audit class and redaction", []apischema.MCPFieldOmission{{QueryParameter: "request_id"}}},
	{"export_security_audit_events", "exportSecurityAuditEvents", "200", "exports a complete matching set of retained security audit events as CSV", "organization scope, delegated redaction and bounded CSV parity", []apischema.MCPFieldOmission{{QueryParameter: "request_id"}}},
	{"list_proof_receipts", "listProofReceipts", "200", "lists audited retained Proof receipts in one environment", "environment scope and organization-wide data-source authority", nil},
	{"get_proof_receipt", "getProofReceipt", "200", "reads and audits one retained Proof receipt", "exact receipt and recorded repository source identity", nil},
	{"revoke_member_invitation", "revokeMemberInvitation", "200", "revokes one pending invitation or records that its deadline passed", "exact invitation scope and required audit without token material", nil},
	{"list_members", "listMembers", "200", "lists active organization membership", "organization scope and member field parity", nil},
	{"update_user_profile", "patchUsersProfile", "200", "updates the consenting user's profile details", "verify account change consent and profile update and clearing parity. Confirm email MFA through the matching first-party browser workflow with recent authentication", []apischema.MCPFieldOmission{
		{Component: "UpdateUserProfile", Property: "mfa_email_enabled", FromInput: true},
		{Component: "User", Property: "authentication_version"},
	}},
	{"prepare_email_mfa_change", "prepareUserEmailMFAReview", "200", "opens first-party review to enable or disable email MFA for the consenting account", "account change consent and independent recent browser authentication for confirmation", nil},
	{"get_user_profile", "getUsersProfile", "200", "reads the consenting user's profile", "account-only consent and self-profile REST parity", []apischema.MCPFieldOmission{{Component: "User", Property: "authentication_version"}}},
	{"decline_my_member_invitation", "declineMyMemberInvitation", "200", "declines an invitation addressed to the consenting account without creating membership", "account change consent, verified recipient, both invitation identifiers and no invitation token", nil},
	{"list_personal_access_tokens", "listPersonalAccessTokens", "200", "lists metadata for the consenting user's personal access tokens", "account-only consent, exact owner and paging parity with REST", nil},
	{"get_personal_access_token", "getPersonalAccessToken", "200", "reads metadata for one owned personal access token", "exact account and token identifier with no raw token or hash output", nil},
	{"revoke_personal_access_token", "deletePersonalAccessToken", "204", "revokes one owned personal access token and ends its authentication", "account change consent, owner and token identity, and retained revocation metadata", nil},
	{"list_my_pending_member_invitations", "listMyMemberInvitations", "200", "lists pending invitations addressed to the consenting user", "account-only consent, verified recipient and pagination without token material", nil},
	{"list_member_invitations", "listMemberInvitations", "200", "lists organization invitations with their effective expiration status", "organization scope and bidirectional pagination without token material", nil},
	{"get_member_invitation", "getMemberInvitation", "200", "reads the effective status of one invitation", "exact invitation scope and read-only expiration", nil},
	{"remove_member", "removeMember", "204", "removes an exact organization membership, revokes its delegated access, and deletes its pipeline drafts and creation proposal records", "exact member scope, consent, last administrator and audit", nil},
	{"list_notifications", "listNotifications", "200", "lists authorized notification records", "organization scope and page parity", nil},
	{"get_notification", "getNotification", "200", "reads one notification record", "exact notification scope", nil},
	{"list_notification_delivery_attempts", "listNotificationDeliveryAttempts", "200", "lists delivery status for one notification", "exact notification scope and provider diagnostic redaction", nil},
	{"list_alert_delivery_attempts", "listAlertDeliveryAttempts", "200", "lists recent delivery status for selected notifications", "organization scope, per-notification limits and provider diagnostic redaction", nil},
	{"acknowledge_notification", "acknowledgeNotification", "200", "marks a notification acknowledged", "write consent, notification scope and actor attribution", nil},
	{"resolve_notification", "resolveNotification", "200", "resolves a notification", "write consent, notification scope and actor attribution", nil},
	{"list_roles", "listRoles", "200", "lists one page of roles and their permissions", "organization scope and separate authorization for archived roles", nil},
	{"list_role_grants", "listRoleGrants", "200", "lists one page of additional role grants, optionally filtered by subject", "organization scope, subject filtering and paging parity", nil},
	{"list_api_keys", "listAPIKeys", "200", "lists redacted API key metadata", "organization scope and the opted-in machine’s current role", nil},
	{"revoke_api_key", "deleteAPIKey", "204", "revokes one API key and ends its authentication", "exact tenant and key scope, opted-in same-role machines, and audit attribution", nil},
	{"get_api_key", "getAPIKey", "200", "reads metadata for one API key", "exact tenant and key scope with opted-in machine role parity", nil},
	{"get_role", "getRole", "200", "reads a role and its assigned permissions", "exact role scope", nil},
	{"archive_role", "deleteRole", "204", "archives a custom role so its permissions no longer apply", "exact role scope with default role protection and a durable audit", nil},
	{"revoke_role_grant", "revokeRoleGrant", "204", "revokes one existing role grant", "delegated user with organization role authority and a durable audit", nil},
	{"list_role_permission_catalog", "listRolePermissionCatalog", "200", "lists permissions assignable to organization roles", "organization role scope", nil},
	{
		"get_project_repository_setup", "getProjectRepositorySetup", "200", "reads the current stored repository setup status or returns an empty object when inactive", "project scope and empty result when no setup is active",
		[]apischema.MCPFieldOmission{{Component: "ProjectRepositorySetup", Property: "authorization_url"}},
	},
	{
		"prepare_project_repository_setup", "createProjectRepository", "200", "saves one private repository target for first-party review without contacting the provider", "organization update, exact project update, and data source create", []apischema.MCPFieldOmission{
			{Component: "ProjectRepositorySetup", Property: "authorization_url"}, {QueryParameter: "more_time"}, {QueryParameter: "expected_setup_slug"},
		},
	},
	{
		"provision_project_gitlab_repository_setup", authorization.OperationProvisionProjectGitLabRepositorySetup, "200", "creates or initializes the selected saved private GitLab repository",
		"exact setup, project, organization and data source permissions with dedicated consent and a verified GitLab writer checked before each provider request",
		[]apischema.MCPFieldOmission{{Component: "ProjectRepositorySetup", Property: "authorization_url"}},
	},
	{
		"bind_project_gitlab_repository_setup_source", authorization.OperationBindProjectGitLabRepositorySetupSource, "200", "binds an inactive data source to the exact provisioned private GitLab repository",
		"exact setup, project, organization and data source create permissions, source admission and a verified shared GitLab writer. Activate the saved source with attach_data_source_organization_gitlab_connection",
		[]apischema.MCPFieldOmission{{Component: "ProjectRepositorySetup", Property: "authorization_url"}},
	},
	{
		"get_project_repository_setup_attempt", "getProjectRepositorySetupAttempt", "200", "reads one retained repository setup attempt", "exact setup scope and redacted provider URLs",
		[]apischema.MCPFieldOmission{{Component: "ProjectRepositorySetup", Property: "authorization_url"}},
	},
	{"create_pipeline_proposal", "createPipelineProposal", "200", "queues or resumes a proposal to create a Git-authored pipeline", "exact project scope, initiating user consent, original provider authority and bounded status receipt", nil},
	{
		"abandon_project_repository_setup", "abandonProjectRepositorySetup", "200", "archives an exact incomplete setup attempt and keeps existing repository resources", "organization, project and attempt update authority, preservation consent and redacted provider URLs",
		[]apischema.MCPFieldOmission{{Component: "ProjectRepositorySetup", Property: "authorization_url"}},
	},
	{"list_pipeline_creation_proposals", "listPipelineCreationProposals", "200", "lists the delegated user's retained creation proposals", "owner restriction applied before pagination", mcpDelegatedProposalOmissions},
	{"get_pipeline_creation_proposal", "getPipelineCreationProposal", "200", "reads one retained creation proposal initiated by the delegated user", "member isolation and redacted provider metadata", mcpDelegatedProposalOmissions},
	{"list_pipeline_triggers", "listPipelineTriggers", "200", "lists the selected environment's trigger definitions", "environment scope and read authority on both endpoints of completion triggers", nil},
	{"get_pipeline_trigger", "getPipelineTrigger", "200", "reads a trigger definition without issuing credentials", "exact trigger scope and read authority on both endpoints of completion triggers", nil},
	{
		"create_pipeline_trigger", "createPipelineTrigger", "201", "creates a schedule, completion trigger or disabled webhook. An artifact handoff requires dedicated consent, a pinned consumer and qualified storage. Use prepare_pipeline_webhook_secret_rotation to open first-party signing-key review before enabling a webhook", "exact environment and pipeline authority and a rechecked originating grant for enabled triggers",
		[]apischema.MCPFieldOmission{
			{Component: "PipelineTriggerIssuanceResponse", Property: "webhook_secret"},
		},
	},
	{"update_pipeline_trigger", "updatePipelineTrigger", "200", "replaces a trigger definition and can enable a schedule, keyed webhook or completion trigger under the originating authorization. A reviewed pin for a schedule or keyed webhook uses preview_deployment_targets and needs renewed consent. An artifact handoff requires dedicated consent, a pinned consumer and qualified storage", "exact trigger and pipeline authority and a rechecked originating grant", nil},
	{"delete_pipeline_trigger", "deletePipelineTrigger", "204", "deletes a trigger, its schedule fires, webhook deliveries and directly attached retries; revokes webhook credentials and retained completion revisions; fails if a retained run references a delivery", "exact trigger authority with write consent and required webhook audit", nil},
	{"list_pipeline_schedule_fires", "listPipelineScheduleFires", "200", "lists retained schedule outcomes and upcoming preflight status", "history scope and diagnostic redaction", nil},
	{"list_pipeline_webhook_deliveries", "listPipelineWebhookDeliveries", "200", "lists authorized webhook delivery diagnostics", "separate authority for deliveries from older trigger revisions", nil},
	{"get_pipeline_webhook_delivery", "getPipelineWebhookDelivery", "200", "reads one authorized webhook delivery diagnostic", "recorded revision scope and payload isolation", nil},
	{"prepare_pipeline_webhook_secret_rotation", "preparePipelineWebhookSecretRotation", "200", "returns a first-party review link to issue or replace the signing key for the selected webhook trigger", "exact trigger update and deployed pipeline execute scope with independent browser confirmation", nil},
	{"replay_pipeline_webhook_delivery", "replayPipelineWebhookDelivery", "200", "queues another attempt for the selected retained webhook delivery", "exact delivery and deployed pipeline checks with rechecked delegated retry and finalization", nil},
	{
		"get_pipeline_run", "getPipelineRun", "200", "reads retained run diagnostics and authorized artifact handoffs; diagnostics_truncated marks omitted details", "exact run scope and retained evidence redaction",
		[]apischema.MCPFieldOmission{{Component: "PipelineRunMetadata", Property: "source"}},
	},
	{"get_pipeline_run_completion", "getPipelineRunCompletion", "200", "reads completion and retry outcomes for a retained run within the MCP response limit", "exact attempt and stored trigger scopes", nil},
	{"prepare_pipeline_run_recovery", "preparePipelineRunRecovery", "200", "opens first-party review for a selected terminal run that may be recoverable", "exact run execute scope with independent browser confirmation", nil},
	{"get_pipeline_run_connected", "getPipelineRunConnected", "200", "reads the authorized connected run graph within the MCP response limit; a truncated result may contain only the selected run", "graph excludes unauthorized retained relationships", nil},
	{"list_pipeline_run_trigger_retry_attempts", "listPipelineRunTriggerRetryAttempts", "200", "lists durable trigger retry attempts for one run", "stored trigger revision and related run scope", nil},
	{"list_pipelines", "listPipelines", "200", "lists persisted pipelines in the selected project", "project catalog scope and page parity", nil},
	{"get_pipeline", "getPipeline", "200", "reads the authored pipeline and current member's own draft", "exact pipeline scope and draft isolation", nil},
	{"get_pipeline_draft", "getPipelineDraft", "200", "reads the delegated member's draft for one pipeline", "draft owner scope and redacted provider diagnostics", nil},
	{"delete_pipeline_draft", "deletePipelineDraft", "204", "discards the delegated member's draft for one pipeline", "exact pipeline update, change consent, owner isolation and mutation audit", nil},
	{"propose_pipeline_update", authorization.OperationUpdatePipeline, "200", "saves the caller’s draft and queues Git publication", "exact pipeline with separate draft and publish consent rechecked by the worker", nil},
	{"publish_pipeline_draft", "publishPipelineDraft", "200", "queues Git publication for the caller's saved draft", "exact pipeline update and draft owner with rechecked delegated publication", nil},
	{"refresh_pipeline_draft_proposal", "refreshPipelineDraftProposal", "200", "queues a status check for the proposal attached to the caller's saved draft", "exact draft owner, provider target and current originating grant", nil},
	{"list_pipeline_versions", "listPipelineVersions", "200", "lists retained immutable versions of one pipeline", "exact pipeline scope and version identity parity", nil},
	{"get_pipeline_version", "getPipelineVersion", "200", "reads a retained pipeline spec at an immutable version", "exact pipeline scope and spec parity", nil},
	{"list_pipeline_deployments", "listPipelineDeployments", "200", "lists deployment pointers for one project environment", "environment scope and tenant isolation", nil},
	{"get_pipeline_deployment", "getPipelineDeployment", "200", "reads the current deployment pointer and revision", "exact deployment target and prior version parity", nil},
	{"get_pipeline_execution_control", "getPipelineExecutionControl", "200", "reads pause and drain status for the selected deployment target", "exact deployment target and attempt state parity", nil},
	{"set_pipeline_execution_control", "setPipelineExecutionControl", "200", "pauses execution for the selected deployment target", "separate read and update checks with delegated resume denied", nil},
	{"get_pipeline_compiled_plan", "getPipelineCompiledPlan", "200", "reads the identity and status of a retained plan", "exact pipeline and plan digest with retained content redacted", nil},
	{"compile_pipeline_version", "compilePipelineVersion", "200", "compiles and retains a plan for an exact authored pipeline version", "exact version, write consent, and independently authorized persisted inputs", nil},
	{"get_successful_run_recency", "getSuccessfulRunRecency", "200", "reads recency status for the selected deployed pipeline", "exact deployment record and current expectation parity", nil},
	{"update_successful_run_recency", "updateSuccessfulRunRecency", "200", "sets or disables recency for the selected deployed pipeline", "exact deployed scope, expected revision, and REST parity", nil},
	{"save_pipeline_draft", "savePipelineDraft", "200", "saves the delegated member's pipeline draft", "exact pipeline update, change consent, owner isolation and stale-base rejection", nil},
	{"get_pipeline_operational_capabilities", "getPipelineOperationalCapabilities", "200", "reads operational capability metadata", "organization scope and installed capability parity", nil},
	{"format_pipeline_spec", "formatPipelineSpec", "200", "formats a supplied pipeline spec without deploying or executing it", "organization scope and REST formatting parity", nil},
	{"compare_deployment_candidate", "comparePipelineDeployment", "200", "compares candidate and deployed specs without deploying or executing", "deployed and authored pipeline checks and comparison digests", nil},
	{"compare_runtime_variables", "compareRuntimeVariables", "200", "compares non-secret definitions and overrides across an organization", "organization scope and used-key parity", nil},
	{"create_environment", "createEnvironment", "201", "creates an organization environment catalog entry", "organization scope and audited creation", nil},
	{"delete_environment", "deleteEnvironment", "204", "soft-deletes one environment and revokes its stored secret credentials", "exact environment delete scope, protected confirmation, and audit attribution", nil},
	{"delete_environment_secret", "deleteEnvironmentSecret", "204", "deletes one environment secret and revokes its stored credential", "exact secret scope, protected confirmation and audit attribution", nil},
	{"delete_environment_runtime_variable", "deleteEnvironmentRuntimeVariable", "204", "deletes a non-secret environment variable override", "variable scope and protected confirmation", nil},
	{"delete_runtime_variable_definition", "deleteRuntimeVariableDefinition", "204", "deletes an organization default and preserves environment overrides", "definition scope and confirmation of protected environments", nil},
	{"disable_project_environment", "disableProjectEnvironment", "204", "removes a project's opt-in to a runtime environment", "association scope and protected confirmation", nil},
	{"enable_project_environment", "enableProjectEnvironment", "200", "enables an environment for a project and can set the project default", "project scope and protected confirmation", nil},
	{"list_google_workspace_files", "listGoogleWorkspaceFiles", "200", "reads one page of selected Google Workspace file metadata", "exact source read permission, saved OAuth grant and bounded provider page", nil},
	{"get_google_workspace_file", "getGoogleWorkspaceFile", "200", "reads metadata for one selected Google Workspace file", "exact source read permission and saved OAuth grant without disclosing file contents", nil},
	{"get_google_workspace_worksheets", "getGoogleWorkspaceWorksheets", "200", "lists worksheet metadata without reading cells", "exact source read permission rechecked between Drive and Sheets", nil},
	{"verify_google_workspace_files", "verifyGoogleWorkspaceFiles", "200", "checks selected files against the saved source revision without changing it", "exact source update permission and saved OAuth grant rechecked for each file", nil},
	{"refresh_data_source_schema", "refreshDataSourceSchema", "202", "queues an authorized refresh for the selected saved source", "exact source write scope, shared organization rate limit and originating worker authority", nil},
	{"get_cached_data_source_schema", "introspectDataSourceSchema", "200", "reads the stored schema without contacting a provider", "exact source scope and cache-only redaction parity", nil},
	{"get_cached_data_source_schema_page", "getCachedDataSourceSchemaPage", "200", "reads a bounded fragment of the stored schema without contacting a provider", "exact source scope, cache-only redaction, bounded reconstruction, and cursor invalidation after a cache change", nil},
	{"prepare_data_source_provider_grant_revocation", "prepareDataSourceProviderGrantRevocation", "200", "opens first-party review for revoking the selected source's active OAuth grant", "exact data-source update scope and independent browser confirmation of the reviewed grant", nil},
	{"refresh_data_source_provider_grant", "refreshDataSourceProviderGrant", "200", "refreshes an authorized saved BigQuery, GitLab, Google Workspace, HTTP OAuth, HubSpot or Stripe grant", "exact source update and verified binding for the renewed grant", nil},
	{"prepare_data_source_configuration_edit", "prepareDataSourceConfigurationEdit", "200", "opens the saved connection settings in the Core browser", "exact source read and update authority and stored connector availability", nil},
	{"prepare_snowflake_data_source_activation", "prepareSnowflakeDataSourceActivation", "200", "opens browser review to request workload identity provisioning for the saved Snowflake connection", "exact source read and update authority with independent browser confirmation", nil},
	{"prepare_data_source_write_mode_restoration", "prepareDataSourceWriteModeRestoration", "200", "opens browser review to make the exact saved data source writable", "exact source read and update authority, revision-bound browser confirmation and no provider contact before confirmation", nil},
	{"prepare_stored_data_source_connection_test", "prepareStoredDataSourceConnectionTest", "200", "opens browser review to test the selected saved connection", "exact source update, no provider contact before independent browser confirmation", nil},
	{
		"update_data_source", "updateDataSource", "200", "renames a source, updates a supported connection timeout, makes an eligible source read-only, or disables Snowflake without a connection test", "exact source read and update permissions and durable audit",
		[]apischema.MCPFieldOmission{
			{Component: "UpdateDataSourceRequest", Property: "config", FromInput: true},
			{Component: "UpdateDataSourceRequest", Property: "write_mode_review_digest", FromInput: true},
		},
	},
	{"archive_data_source", "deleteDataSource", "204", "archives a data source after its project pipeline backend references are removed", "exact data source scope, write consent, admission, and audit actor parity", nil},
	{"restore_data_source", "restoreDataSource", "204", "restores a soft-deleted data source", "exact archived source scope, admission, and audit actor parity", nil},
	{"get_data_source", "getDataSource", "200", "reads data source metadata and cache-only schema with delegated redaction. If schema_included is false, use get_cached_data_source_schema_page", "exact source scope, public field parity, and metadata returned for large cached schemas", nil},
	{"get_snowflake_onboarding", "getSnowflakeOnboarding", "200", "reads saved Snowflake identity status and SQL for customer administrator review", "exact data source scope and configured workload identity without provider contact", nil},
	{"get_environment", "getEnvironment", "200", "reads metadata for one organization environment", "resource scope and tenant isolation", nil},
	{"get_environment_runtime_variable", "getEnvironmentRuntimeVariable", "200", "reads one non-secret runtime variable override", "resource scope and value parity", nil},
	{"prepare_environment_secret", "prepareEnvironmentSecret", "200", "opens the signed-in Core form for one exact environment secret key", "exact upsert authority and first-party-only secret input", nil},
	{"get_environment_secret_metadata", "getEnvironmentSecret", "200", "reads metadata for one secret without retrieving its value", "exact secret metadata scope and value isolation", nil},
	{"disconnect_organization_github_app_connection", "disconnectOrganizationGitHubAppConnection", "204", "disconnects the saved GitHub App installation in Braidplane", "organization user update with required audit and no provider call", nil},
	{"get_organization_github_app_connection", "getOrganizationGitHubAppConnection", "200", "reads the saved GitHub App installation and repository bindings", "organization user read without a provider call", []apischema.MCPFieldOmission{{Component: "GitHubAppConnection", Property: "repository_setup"}}},
	{"disconnect_organization_gitlab_connection", "disconnectOrganizationGitLabConnection", "200", "revokes the organization's shared GitLab connection and disables attached data sources", "organization user update, local audit, exact credential revision and provider authority at dispatch", []apischema.MCPFieldOmission{{Component: "CredentialOAuthMetadata", Property: "failure_code"}, {Component: "CredentialOAuthMetadata", Property: "failure_message"}}},
	{"attach_data_source_organization_gitlab_connection", "attachDataSourceOrganizationGitLabConnection", "204", "attaches the shared GitLab connection to an exact saved source after separately authorized renewal if needed", "guarded lookup and connection test under exact datasources:update authority", nil},
	{"select_data_source_provider_repository", "selectDataSourceProviderRepository", "200", "binds and verifies one saved provider repository selection", "delegated datasources:read and datasources:update on the exact source with a guarded worker connection test", nil},
	{"list_data_source_branches", "listDataSourceBranches", "200", "lists branches and the default branch on the saved Git repository", "exact source read authority and guarded provider dispatch on the isolated executor", nil},
	{"list_data_source_provider_repositories", "listDataSourceProviderRepositories", "200", "lists repositories available to the saved data source", "exact source update permission and saved provider authority", nil},
	{"refresh_organization_gitlab_connection", "refreshOrganizationGitLabConnection", "200", "refreshes the saved shared GitLab credential for its verified instance and account", "organization update with live delegation and unchanged GitLab account and scopes", nil},
	{"list_organization_gitlab_repositories", "listOrganizationGitLabRepositories", "200", "contacts GitLab to list repository metadata for the shared organization connection", "organization-wide data source read and live delegation, credential revision, issuer and account checks", nil},
	{"get_organization_gitlab_connection", "getOrganizationGitLabConnection", "200", "reads the saved GitLab authorization status", "organization user read without a provider call and with diagnostics omitted", []apischema.MCPFieldOmission{{Component: "CredentialOAuthMetadata", Property: "failure_code"}, {Component: "CredentialOAuthMetadata", Property: "failure_message"}}},
	{"get_organization_retention_policy", "getOrganizationRetentionPolicy", "200", "reads the organization's published data retention policy", "organization scope and policy parity", nil},
	{"list_organization_retention_runs", "listOrganizationRetentionRuns", "200", "lists retained maintenance outcomes and the next scheduled run", "organization scope with internal job IDs omitted", nil},
	{"update_organization_retention_policy", "updateOrganizationRetentionPolicy", "200", "updates the organization's policy for later scheduled maintenance", "write consent, organization scope and policy parity", nil},
	{"get_organization", "getOrganization", "200", "reads the organization bound to this grant", "bound tenant discovery and REST parity", nil},
	{"create_project", "createProject", "201", "creates a project with the installation's usual defaults", "organization scope, project admission and actor attribution", nil},
	{"delete_project", "deleteProject", "204", "permanently deletes a project and optionally queues removal of its tracked pipeline files from a saved static Git source, a GitHub App repository, or a GitLab repository with a verified organization connection", "exact project scope and audit. Optional remote cleanup requires separate consent, saved source read permission, and live authorization at worker dispatch", nil},
	{"update_project", "updateProject", "200", "updates the name of the selected project", "exact project scope, write consent and actor attribution", nil},
	{"get_project", "getProject", "200", "reads project metadata", "resource-scoped project read parity", nil},
	{"get_query_execution", "getQueryExecution", "200", "reads a retained execution using delegated result redaction", "exact execution scope and result parity", nil},
	{"get_query_execution_summary", "getQueryExecutionSummary", "200", "reads the latest successful saved-query execution identity", "organization scope and identity parity", nil},
	{"get_query", "getQuery", "200", "reads a stored query definition", "exact query scope and definition parity", nil},
	{"execute_query", "executeQuery", "200", "runs a supported saved read through its configured provider", "exact query execution, shared organization rate limit and live provider authorization", nil},
	{"archive_query", "deleteQuery", "204", "archives a saved query using Core soft deletion", "exact query scope, write consent and actor attribution", nil},
	{"purge_query", "purgeQuery", "204", "permanently deletes a soft-deleted query and its execution history", "exact query purge scope, write consent, soft-deleted state and actor attribution", nil},
	{"restore_query", "restoreQuery", "204", "restores a saved query and retains its execution history", "exact query scope, write consent and execution history", nil},
	{"get_proof_observation_policy", "getProofObservationPolicy", "200", "reads the observation policy for one project environment", "audited delegated user with exact environment scope", nil},
	{"set_proof_observation_policy", "setProofObservationPolicy", "200", "replaces the observation policy and cancels obsolete observations", "audited delegated user with update authority on the selected project environment", nil},
	{"preview_proof_observation", "prepareProofObservation", "200", "previews the exact observation and provides a same-account browser review link without contacting a provider or scheduling a job", "exact environment and data source authority with a separate browser confirmation", nil},
	{"get_proof_observation", "getProofObservation", "200", "reads retained observation job status", "audited delegated user with exact observation scope", nil},
	{"cancel_proof_observation", "cancelProofObservation", "200", "cancels a pending observation or requests cancellation of a running observation", "audited delegated user with execute authority on the selected observation", nil},
	{"compile_observed_proof_receipt", "compileObservedProofReceipt", "200", "compiles an immutable receipt and may queue its configured check publication", "exact environment and authorized evidence with rechecked delegated publication", nil},
	{"compile_operational_proof_receipt", "compileOperationalProofReceipt", "200", "stores a Proof receipt for a selected retained structural run check", "exact source receipt, run, repository and saved inputs with no provider dispatch", nil},
	{"create_query", "createQuery", "201", "saves a query definition for one data source", "exact source create authority and saved definition parity", nil},
	{"update_query", "updateQuery", "200", "replaces a saved query definition", "exact query update authority and replacement parity", nil},
	{"get_effective_permissions", effectivePermissionsOperation, "200", "lists the current delegated principal's usable permissions for a selected target", "self-only policy evaluation against verified scope and current bindings", nil},
	{"list_connector_descriptors", "listConnectorDescriptors", "200", "reads installation metadata without contacting connectors", "configured connector methods and optional registry", nil},
	{"create_data_source_ref", "createDataSourceRef", "201", "creates a logical reference in one pipeline", "pipeline scope and audited creation", nil},
	{"delete_data_source_binding", "deleteDataSourceBinding", "204", "removes a binding in one project environment", "binding scope and protected confirmation", nil},
	{"delete_data_source_ref", "deleteDataSourceRef", "204", "removes a logical reference and any unprotected bindings", "reference scope and protected cascade denial", nil},
	{"get_data_source_binding", "getDataSourceBinding", "200", "reads one binding and its concrete source identity", "exact binding scope and metadata parity", nil},
	{"get_data_source_ref", "getDataSourceRef", "200", "reads one logical reference", "exact reference scope and tenant isolation", nil},
	{"list_data_source_bindings", "listDataSourceBindings", "200", "lists bindings for one enabled project environment", "project environment scope and page parity", nil},
	{"list_data_source_refs", "listDataSourceRefs", "200", "lists references across one project's pipelines", "project scope and page parity", nil},
	{"update_data_source_ref", "updateDataSourceRef", "200", "replaces logical reference metadata while preserving binding compatibility", "reference scope and protected confirmation", nil},
	{"upsert_data_source_binding", "upsertDataSourceBinding", "200", "binds an organization-owned source to a logical pipeline reference in one environment", "binding write and concrete source read scope with protected confirmation", nil},
	{"list_data_sources", "listDataSources", "200", "lists organization data source metadata with delegated redaction", "organization scope and page parity", nil},
	{
		"prepare_data_source_setup", "prepareDataSourceSetup", "200", "returns the first-party form link without passing credentials", "organization create permission and an available connector with independent browser authentication",
		[]apischema.MCPFieldOmission{{Component: "DataSourceSetup", Property: "connectors"}},
	},
	{"list_environment_runtime_variables", "listEnvironmentRuntimeVariables", "200", "lists non-secret overrides for one environment", "environment scope and page parity", nil},
	{"list_environment_secret_metadata", "listEnvironmentSecrets", "200", "lists secret metadata without retrieving secret values", "environment scope and value isolation", nil},
	{"list_odcs_contracts", "listODCSContracts", "200", "lists recorded ODCS contracts in one project", "project catalog scope and page parity", nil},
	{"create_odcs_contract", "createODCSContract", "201", "creates an ODCS contract catalog identity", "project write scope and strict body validation", nil},
	{"get_odcs_contract", "getODCSContract", "200", "reads metadata for one recorded ODCS contract", "exact contract scope and tenant isolation", nil},
	{"update_odcs_contract", "updateODCSContract", "200", "updates a contract's display name and catalog status", "contract write scope and locking shared with revision creation", nil},
	{mcpListODCSRevisionsTool, "listODCSRevisions", "200", "lists recorded revision metadata for one contract", "exact contract scope and page parity", nil},
	{mcpCreateODCSRevisionTool, "createODCSRevision", "201", "records an immutable ODCS revision", "contract write scope and immutable version conflicts", nil},
	{mcpGetODCSRevisionTool, "getODCSRevision", "200", "reads an admitted stored ODCS revision", "exact contract scope and corrupted revision rejection", nil},
	{mcpInspectODCSRevisionTool, "inspectODCSRevision", "200", "inspects a stored revision and projects the selected schema object", "exact contract scope and projection parity", nil},
	{mcpGetODCSArtifactTool, "getODCSArtifact", "200", "reads a verified original Git artifact and its provenance", "exact contract and revision scope with original digest verification", nil},
	{"import_odcs_artifacts", "importODCSArtifacts", "200", "previews or applies ODCS artifacts from the saved project Git backend", "project create, exact saved data source read, isolated Git dispatch and immutable preview commit", nil},
	{"preview_odcs_revision_impact", "previewODCSRevisionImpact", "200", "compares retained revisions and their persisted pipeline consumers", "contract, project consumer inventory and selected pipeline read scope", nil},
	{"list_environments", "listEnvironments", "200", "lists the organization's paginated environment catalog", "organization scope and page parity", nil},
	{
		"list_pipeline_runs", "listPipelineRuns", "200", "lists retained runs in the selected project and environment", "failed-run discovery with an authorized environment",
		[]apischema.MCPFieldOmission{{Component: "PipelineRunMetadata", Property: "source"}},
	},
	{"list_project_environments", "listProjectEnvironments", "200", "lists environments enabled for one project", "project scope and environment discovery", nil},
	{"create_organization", "createOrganization", "201", "creates an organization and adds the consenting user as its administrator", "exact account change consent, native default roles and environments, required audit, and separate organization consent", nil},
	{"list_instance_users", "listInventoryUsers", "200", "List instance user metadata. Filter by exact slug or full email address.", "separate browser-approved read grant, live super-admin role, exact filters and redacted results", nil},
	{"list_instance_organizations", "listInventoryOrganizations", "200", "List organizations across the installation.", "separate browser-approved read grant, live super-admin role, cross-organization page parity", nil},
	{"list_instance_organization_projects", "listInventoryProjects", "200", "List projects in one selected organization.", "separate browser-approved read grant, live super-admin role, organization selection and page parity", nil},
	{"list_instance_organization_data_sources", "listInventoryDataSources", "200", "List redacted data source metadata in one selected organization.", "separate browser-approved read grant, live super-admin role, organization selection, redaction and page parity", nil},
	{"list_instance_organization_pipelines", "listInventoryPipelines", "200", "List pipelines in one selected organization.", "separate browser-approved read grant, live super-admin role, organization selection and composite cursor parity", nil},
	{"list_instance_organization_deployments", "listInventoryDeployments", "200", "List pipeline deployments in one selected organization.", "separate browser-approved read grant, live super-admin role, organization selection and composite cursor parity", nil},
	{"list_my_organizations", "listOrganizations", "200", "lists the account's current organization memberships", "account-only consent, exact membership and REST pagination", nil},
	{"list_projects", "listProjects", "200", "lists project metadata with organization-level project read authority", "pagination and tenant project inventory parity", nil},
	{"list_query_executions", "listQueryExecutions", "200", "lists retained executions using delegated result redaction", "query scope, pagination and result parity", nil},
	{"list_queries", "listQueries", "200", "lists saved query definitions for one source", "source scope and separate restore permission for deleted definitions", nil},
	{
		"preview_deployment_targets", "previewPipelineDeployment", "200", "resolves candidate targets and compares them with the current deployment", "resource-scoped deployment and source preview parity",
		nil,
	},
	{"confirm_pipeline_deployment", "deployPipeline", "200", "records the reviewed deployment without starting a run, supports reviewed flat Proof and qualified historical FTP rollback, and can expand references with exact confirmation for every affected protected environment", "exact target and input authorization, protected confirmation and stale preview rejection", []apischema.MCPFieldOmission{
		{Component: "PipelineDeploymentRequest", Property: "source_environment_slug", FromInput: true},
	}},
	{"bootstrap_pipeline_checkpoints", "bootstrapPipelineCheckpoints", "204", "initializes incremental source checkpoints without starting a run", "exact deployed pipeline, protected environment and initial-only commit", nil},
	{"execute_pipeline", "executePipeline", "202", "queues a manual run or backfill for the selected deployment. Manual FTP artifact publication requires dedicated consent and qualified storage", "exact deployment, protected-environment confirmation when required, and originating worker authority including the saved FTP write when present", nil},
	{
		"read_run_progress", "getPipelineRunProgress", "200", "reads a retained page of attempt progress", "bounded polling for one authorized attempt",
		[]apischema.MCPFieldOmission{{Component: "PipelineRunMetadata", Property: "source"}},
	},
	{"update_environment", "updateEnvironment", "200", "updates environment metadata while preserving its protection setting", "scoped metadata update, confirmation and protection invariants", nil},
	{"delete_organization", "deleteOrganization", "204", "permanently deletes the confirmed organization once deletion blockers are cleared", "exact organization consent and policy, typed slug confirmation and native deletion blockers", nil},
	{"update_organization", "updateOrganization", "204", "changes the organization display name", "delegated write scope and admission parity", nil},
	{"upsert_environment_runtime_variable", "upsertEnvironmentRuntimeVariable", "200", "sets a non-secret runtime variable override", "creation and existing variable scope with protected confirmation", nil},
	{"upsert_runtime_variable_definition", "upsertRuntimeVariableDefinition", "200", "sets an organization definition and optional non-secret default", "definition scope and confirmation of protected environments", nil},
}

func (s *server) coreMCPTools() ([]MCPToolRegistration, error) {
	orgsAvailable := func() bool { return s.orgService != nil }
	notificationsAvailable := func() bool { return s.notificationsService != nil }
	notificationsWritable := func() bool { return notificationsAvailable() && s.admissionService != nil }
	notificationConnectionCreationAvailable := func() bool {
		capability, ok := s.credentialsService.(interface{ SupportsNotificationConnectionCreation() bool })
		return ok && s.admissionService != nil && capability.SupportsNotificationConnectionCreation()
	}
	inventoryAvailable := func() bool { return s.inventoryService != nil }
	dataSourcesAvailable := func() bool { return s.datasourcesService != nil }
	workspaceDiscoveryAvailable := func() bool {
		return dataSourcesAvailable() && s.connectorRegistry != nil &&
			s.connectorRegistry.Availability(model.DataSourceTypeGoogleWorkspace, connector.MethodOAuth).Code == connector.Available
	}
	workspaceVerificationAvailable := func() bool { return workspaceDiscoveryAvailable() && s.admissionService != nil }
	bindingsAvailable := func() bool { return s.dataSourceRefsService != nil }
	bindingsWritable := func() bool { return bindingsAvailable() && s.admissionService != nil }
	odcsAvailable := func() bool { return s.odcsContractsService != nil }
	odcsWriteAdmissionAvailable := func() bool { return odcsAvailable() && s.admissionService != nil }
	odcsImportAvailable := func() bool {
		return s.admissionService != nil && s.odcsArtifactImporter.SupportsDelegatedProjectSource()
	}
	queriesAvailable := func() bool { return s.queriesService != nil }
	queryWritesAvailable := func() bool { return queriesAvailable() && s.admissionService != nil }
	repositorySetupAvailable := func() bool { return s.repositorySetupService != nil }
	pipelineCreationsAvailable := func() bool { return s.pipelineCreationsService != nil }
	pipelineCreationQueueAvailable := func() bool {
		_, available := s.pipelineCreationsService.(mcpPipelineCreationQueue)
		return available && s.admissionService != nil
	}
	triggersAvailable := func() bool { return s.pipelineTriggersService != nil }
	webhooksAvailable := func() bool { return s.pipelineWebhookService != nil }
	pipelinesAvailable := func() bool { return s.pipelinesService != nil }
	reconcileAvailable := func() bool {
		service, ok := s.pipelinesService.(interface{ SupportsDelegatedReconciliation() bool })
		return ok && s.admissionService != nil && s.reconciliationReportService != nil && service.SupportsDelegatedReconciliation()
	}
	readinessAvailable := func() bool {
		return pipelinesAvailable() && s.environmentsService != nil && s.dataSourceRefsService != nil && s.queriesService != nil
	}
	environmentsAvailable := func() bool { return s.environmentsService != nil }
	environmentsWritable := func() bool { return environmentsAvailable() && s.admissionService != nil }
	proofConfigurationAvailable := func() bool { return s.proofConfigurationService != nil }
	eventsAvailable := func() bool { return s.eventsService != nil }
	proofObservationsAvailable := func() bool { return eventsAvailable() && s.proofObservationService != nil }
	proofReceiptsAvailable := func() bool { return eventsAvailable() && s.proofReceiptService != nil }
	runEvidenceAvailable := func() bool { return pipelinesAvailable() && s.pipelineTriggersService != nil }
	projectWritesAvailable := func() bool { return s.projectsService != nil && s.admissionService != nil }
	adapters := map[string]struct {
		prepare   func(json.RawMessage) (MCPInvocation, error)
		available func() bool
	}{
		"enableDataSourceProof":               {s.prepareMCPEnableProofConfiguration, s.proofActivationAvailable},
		"setDataSourceProofConfiguration":     {s.prepareMCPDisableProofConfiguration, func() bool { return proofConfigurationAvailable() && s.admissionService != nil }},
		"getDataSourceProofConfiguration":     {s.prepareMCPGetProofConfiguration, proofConfigurationAvailable},
		"listProofConfigurations":             {s.prepareMCPListProofConfigurations, proofConfigurationAvailable},
		"listAlertDestinations":               {s.prepareMCPListAlertDestinations, notificationsAvailable},
		"createAlertDestination":              {s.prepareMCPCreateAlertDestination, notificationsWritable},
		"updateAlertDestination":              {s.prepareMCPUpdateAlertDestination, notificationsWritable},
		"getAlertDestination":                 {s.prepareMCPGetAlertDestination, notificationsAvailable},
		"deleteAlertDestination":              {s.prepareMCPDeleteAlertDestination, notificationsWritable},
		"testAlertDestination":                {s.prepareMCPTestAlertDestination, notificationsWritable},
		"listAlertPolicies":                   {s.prepareMCPListAlertPolicies, notificationsAvailable},
		"getAlertPolicy":                      {s.prepareMCPGetAlertPolicy, notificationsAvailable},
		"updateAlertPolicy":                   {s.prepareMCPUpdateAlertPolicy, notificationsWritable},
		"createAlertPolicy":                   {s.prepareMCPCreateAlertPolicy, notificationsWritable},
		"deleteAlertPolicy":                   {s.prepareMCPDeleteAlertPolicy, notificationsWritable},
		"listAlertPolicySourceMetadata":       {s.prepareMCPListAlertPolicySourceMetadata, func() bool { return s.eventsService != nil }},
		"listNotificationConnections":         {s.prepareMCPListNotificationConnections, func() bool { return s.credentialsService != nil }},
		"createNotificationConnection":        {s.prepareMCPCreateNotificationConnection, notificationConnectionCreationAvailable},
		"disconnectNotificationConnection":    {s.prepareMCPDisconnectNotificationConnection, func() bool { return s.credentialsService != nil && s.admissionService != nil }},
		"listEvents":                          {s.prepareMCPListEvents, eventsAvailable},
		"listSecurityAuditEvents":             {s.prepareMCPListSecurityAuditEvents, func() bool { return eventsAvailable() && s.orgService != nil }},
		"exportSecurityAuditEvents":           {s.prepareMCPExportSecurityAuditEvents, eventsAvailable},
		"listProofReceipts":                   {s.prepareMCPListProofReceipts, proofReceiptsAvailable},
		"getProofReceipt":                     {s.prepareMCPGetProofReceipt, proofReceiptsAvailable},
		"revokeMemberInvitation":              {s.prepareMCPRevokeMemberInvitation, func() bool { return s.membersService != nil && s.admissionService != nil }},
		"listPipelineTriggers":                {s.prepareMCPListPipelineTriggers, triggersAvailable},
		"getPipelineTrigger":                  {s.prepareMCPGetPipelineTrigger, triggersAvailable},
		"createPipelineTrigger":               {s.prepareMCPCreatePipelineTrigger, func() bool { return triggersAvailable() && s.admissionService != nil }},
		"updatePipelineTrigger":               {s.prepareMCPUpdatePipelineTrigger, func() bool { return triggersAvailable() && s.admissionService != nil }},
		"deletePipelineTrigger":               {s.prepareMCPDeletePipelineTrigger, func() bool { return triggersAvailable() && s.admissionService != nil }},
		"listPipelineScheduleFires":           {s.prepareMCPListPipelineScheduleFires, triggersAvailable},
		"listPipelineWebhookDeliveries":       {s.prepareMCPListPipelineWebhookDeliveries, webhooksAvailable},
		"getPipelineWebhookDelivery":          {s.prepareMCPGetPipelineWebhookDelivery, webhooksAvailable},
		"replayPipelineWebhookDelivery":       {s.prepareMCPReplayPipelineWebhookDelivery, func() bool { return webhooksAvailable() && s.admissionService != nil }},
		"getPipelineRun":                      {s.prepareMCPGetPipelineRun, runEvidenceAvailable},
		"getPipelineRunCompletion":            {s.prepareMCPGetPipelineRunCompletion, runEvidenceAvailable},
		"getPipelineRunConnected":             {s.prepareMCPGetPipelineRunConnected, runEvidenceAvailable},
		"listPipelineRunTriggerRetryAttempts": {s.prepareMCPListPipelineRunTriggerRetryAttempts, runEvidenceAvailable},
		"deleteDataSource":                    {s.prepareMCPArchiveDataSource, func() bool { return dataSourcesAvailable() && s.admissionService != nil }},
		"restoreDataSource":                   {s.prepareMCPRestoreDataSource, func() bool { return dataSourcesAvailable() && s.admissionService != nil }},
		"getDataSource":                       {s.prepareMCPGetDataSource, dataSourcesAvailable},
		"getSnowflakeOnboarding":              {s.prepareMCPGetSnowflakeOnboarding, s.snowflakeOnboardingAvailable},
		"updateDataSource":                    {s.prepareMCPUpdateDataSource, func() bool { return dataSourcesAvailable() && s.admissionService != nil }},
		"listGoogleWorkspaceFiles":            {s.prepareMCPListGoogleWorkspaceFiles, workspaceDiscoveryAvailable},
		"getGoogleWorkspaceFile":              {s.prepareMCPGetGoogleWorkspaceFile, workspaceDiscoveryAvailable},
		"getGoogleWorkspaceWorksheets":        {s.prepareMCPGetGoogleWorkspaceWorksheets, workspaceDiscoveryAvailable},
		"verifyGoogleWorkspaceFiles":          {s.prepareMCPVerifyGoogleWorkspaceFiles, workspaceVerificationAvailable},
		"refreshDataSourceSchema":             {s.prepareMCPRefreshDataSourceSchema, func() bool { return dataSourcesAvailable() && s.admissionService != nil }},
		"introspectDataSourceSchema":          {s.prepareMCPCachedDataSourceSchema, dataSourcesAvailable},
		"getCachedDataSourceSchemaPage":       {s.prepareMCPCachedDataSourceSchemaPage, dataSourcesAvailable},
		"createDataSourceRef":                 {s.prepareMCPCreateDataSourceRef, bindingsWritable},
		"deleteDataSourceBinding":             {s.prepareMCPDeleteDataSourceBinding, bindingsWritable},
		"deleteDataSourceRef":                 {s.prepareMCPDeleteDataSourceRef, bindingsWritable},
		"getDataSourceBinding":                {s.prepareMCPGetDataSourceBinding, bindingsAvailable},
		"getDataSourceRef":                    {s.prepareMCPGetDataSourceRef, bindingsAvailable},
		"listDataSourceBindings":              {s.prepareMCPListDataSourceBindings, bindingsAvailable},
		"listDataSourceRefs":                  {s.prepareMCPListDataSourceRefs, bindingsAvailable},
		"updateDataSourceRef":                 {s.prepareMCPUpdateDataSourceRef, bindingsWritable},
		"upsertDataSourceBinding":             {s.prepareMCPUpsertDataSourceBinding, bindingsWritable},
		"listDataSources":                     {s.prepareMCPListDataSources, dataSourcesAvailable},
		"getQueryExecution":                   {s.prepareMCPGetQueryExecution, queriesAvailable},
		"getQueryExecutionSummary":            {s.prepareMCPQueryExecutionSummary, queriesAvailable},
		"getQuery":                            {s.prepareMCPGetQuery, queriesAvailable},
		"executeQuery":                        {s.prepareMCPExecuteQuery, queryWritesAvailable},
		"deleteQuery":                         {s.prepareMCPArchiveQuery, queryWritesAvailable},
		"purgeQuery":                          {s.prepareMCPPurgeQuery, queryWritesAvailable},
		"restoreQuery":                        {s.prepareMCPRestoreQuery, queryWritesAvailable},
		"createQuery":                         {s.prepareMCPCreateQuery, queryWritesAvailable},
		"updateQuery":                         {s.prepareMCPUpdateQuery, queryWritesAvailable},
		"listQueryExecutions":                 {s.prepareMCPListQueryExecutions, queriesAvailable},
		"listQueries":                         {s.prepareMCPListQueries, queriesAvailable},

		"getProjectRepositorySetup": {s.prepareMCPRepositorySetupRead, repositorySetupAvailable},
		"createProjectRepository": {s.prepareMCPRepositorySetupCreate, func() bool {
			_, ok := s.repositorySetupReviewAuthority()
			return ok
		}},

		authorization.OperationProvisionProjectGitLabRepositorySetup: {s.prepareMCPGitLabRepositoryProvision, s.projectGitLabRepositoryProvisioningAvailable},

		authorization.OperationBindProjectGitLabRepositorySetupSource: {s.prepareMCPGitLabRepositorySetupSourceBinding, s.gitLabRepositorySetupSourceBindingAvailable},

		"getProjectRepositorySetupAttempt": {s.prepareMCPRepositorySetupRead, repositorySetupAvailable},
		"abandonProjectRepositorySetup":    {s.prepareMCPRepositorySetupAbandon, func() bool { return repositorySetupAvailable() && s.admissionService != nil }},
		"listDriftImpactReports":           {s.prepareMCPListDriftImpactReports, pipelinesAvailable},
		"getDriftImpactReport":             {s.prepareMCPGetDriftImpactReport, pipelinesAvailable},
		"reconcilePipelines":               {s.prepareMCPReconcilePipelines, reconcileAvailable},

		"prepareProjectPipelineBackendTemplateReview": {s.prepareMCPPipelineBackendTemplateReview, s.pipelineBackendTemplateReviewAvailable},

		"setProjectPipelineBackend":          {s.prepareMCPProjectPipelineBackend, s.delegatedProjectBackendAvailable},
		"revalidatePipeline":                 {s.prepareMCPRevalidatePipeline, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"validatePipeline":                   {s.prepareMCPValidatePipeline, func() bool { return pipelinesAvailable() && projectWritesAvailable() }},
		"listPipelineValidationResults":      {s.prepareMCPListPipelineValidationResults, pipelinesAvailable},
		"getPipelineValidationResult":        {s.prepareMCPGetPipelineValidationResult, pipelinesAvailable},
		"listPipelineCreationProposals":      {s.prepareMCPListPipelineCreationProposals, pipelineCreationsAvailable},
		"createPipelineProposal":             {s.prepareMCPCreatePipelineProposal, pipelineCreationQueueAvailable},
		"getPipelineCreationProposal":        {s.prepareMCPGetPipelineCreationProposal, pipelineCreationsAvailable},
		"listPipelines":                      {s.prepareMCPListPipelines, pipelinesAvailable},
		"getProjectReadiness":                {s.prepareMCPReadiness, func() bool { return readinessAvailable() && s.projectsService != nil }},
		"getPipelineReadiness":               {s.prepareMCPReadiness, readinessAvailable},
		"getPipeline":                        {s.prepareMCPGetPipeline, pipelinesAvailable},
		"getPipelineDraft":                   {s.prepareMCPGetPipelineDraft, pipelinesAvailable},
		"deletePipelineDraft":                {s.prepareMCPDeletePipelineDraft, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"updatePipeline":                     {s.prepareMCPProposePipelineUpdate, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"publishPipelineDraft":               {s.prepareMCPPublishPipelineDraft, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"refreshPipelineDraftProposal":       {s.prepareMCPRefreshPipelineDraftProposal, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"listPipelineVersions":               {s.prepareMCPListPipelineVersions, pipelinesAvailable},
		"getPipelineVersion":                 {s.prepareMCPGetPipelineVersion, pipelinesAvailable},
		"listPipelineDeployments":            {s.prepareMCPListPipelineDeployments, pipelinesAvailable},
		"getPipelineDeployment":              {s.prepareMCPGetPipelineDeployment, pipelinesAvailable},
		"getPipelineExecutionControl":        {s.prepareMCPGetExecutionControl, pipelinesAvailable},
		"setPipelineExecutionControl":        {s.prepareMCPSetExecutionControl, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"getPipelineCompiledPlan":            {s.prepareMCPGetCompiledPlan, func() bool { return s.compiledPlansService != nil }},
		"compilePipelineVersion":             {s.prepareMCPCompilePipelineVersion, func() bool { return s.compiledPlansService != nil && s.admissionService != nil }},
		"getSuccessfulRunRecency":            {s.prepareMCPGetSuccessfulRunRecency, func() bool { return s.runRecencyService != nil }},
		"updateSuccessfulRunRecency":         {s.prepareMCPUpdateSuccessfulRunRecency, func() bool { return pipelinesAvailable() && s.runRecencyService != nil && s.admissionService != nil }},
		"savePipelineDraft":                  {s.prepareMCPSavePipelineDraft, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"getPipelineOperationalCapabilities": {s.prepareMCPOperationalCapabilities, func() bool { return s.runRecencyService != nil }},
		"formatPipelineSpec":                 {s.prepareMCPFormatPipelineSpec, func() bool { return s.admissionService != nil }},
		"createProject":                      {s.prepareMCPCreateProject, projectWritesAvailable},
		"deleteProject":                      {s.prepareMCPDeleteProject, projectWritesAvailable},
		"updateProject":                      {s.prepareMCPUpdateProject, projectWritesAvailable},
		"getProject":                         {s.prepareMCPGetProject, func() bool { return s.projectsService != nil }},
		"listMembers":                        {s.prepareMCPListMembers, func() bool { return s.membersService != nil }},
		"patchUsersProfile":                  {s.prepareMCPPatchUserProfile, func() bool { return s.usersService != nil }},
		"prepareUserEmailMFAReview":          {s.prepareMCPUserEmailMFAReview, s.mcpEmailMFAReviewAvailable},
		"getUsersProfile":                    {s.prepareMCPGetUserProfile, func() bool { return s.usersService != nil }},
		"declineMyMemberInvitation":          {s.prepareMCPDeclineMyMemberInvitation, func() bool { return s.membersService != nil && s.usersService != nil }},
		"listPersonalAccessTokens":           {s.prepareMCPListPersonalAccessTokens, func() bool { return s.patsService != nil }},
		"getPersonalAccessToken":             {s.prepareMCPGetPersonalAccessToken, func() bool { return s.patsService != nil }},
		"deletePersonalAccessToken":          {s.prepareMCPRevokePersonalAccessToken, func() bool { return s.patsService != nil }},
		"listMyMemberInvitations":            {s.prepareMCPListMyMemberInvitations, func() bool { return s.membersService != nil && s.usersService != nil }},
		"listMemberInvitations":              {s.prepareMCPListMemberInvitations, func() bool { return s.membersService != nil }},
		"getMemberInvitation":                {s.prepareMCPGetMemberInvitation, func() bool { return s.membersService != nil }},
		"removeMember":                       {s.prepareMCPRemoveMember, func() bool { return s.membersService != nil && s.admissionService != nil }},
		"listNotifications":                  {s.prepareMCPListNotifications, notificationsAvailable},
		"getNotification":                    {s.prepareMCPGetNotification, notificationsAvailable},
		"listNotificationDeliveryAttempts":   {s.prepareMCPListNotificationDeliveryAttempts, notificationsAvailable},
		"listAlertDeliveryAttempts":          {s.prepareMCPListAlertDeliveryAttempts, notificationsAvailable},
		"acknowledgeNotification":            {s.prepareMCPAcknowledgeNotification, notificationsWritable},
		"resolveNotification":                {s.prepareMCPResolveNotification, notificationsWritable},
		"listRoles":                          {s.prepareMCPListRoles, func() bool { return s.rolesService != nil }},
		"listRoleGrants":                     {s.prepareMCPListRoleGrants, func() bool { return s.rolesService != nil }},
		"listAPIKeys":                        {s.prepareMCPListAPIKeys, func() bool { return s.apiKeysService != nil }},
		"deleteAPIKey":                       {s.prepareMCPRevokeAPIKey, func() bool { return s.apiKeysService != nil && s.admissionService != nil }},
		"getAPIKey":                          {s.prepareMCPGetAPIKey, func() bool { return s.apiKeysService != nil }},
		"getRole":                            {s.prepareMCPGetRole, func() bool { return s.rolesService != nil }},
		"deleteRole":                         {s.prepareMCPArchiveRole, func() bool { return s.rolesService != nil && s.admissionService != nil }},
		"revokeRoleGrant":                    {s.prepareMCPRevokeRoleGrant, func() bool { return s.rolesService != nil && s.admissionService != nil }},
		"listRolePermissionCatalog":          {s.prepareMCPListRolePermissionCatalog, func() bool { return s.rolesService != nil }},

		"disconnectOrganizationGitHubAppConnection":    {s.prepareMCPDisconnectOrganizationGitHubAppConnection, func() bool { return s.githubAppService != nil && s.admissionService != nil }},
		"getOrganizationGitHubAppConnection":           {s.prepareMCPGetOrganizationGitHubAppConnection, func() bool { return s.githubAppService != nil }},
		"attachDataSourceOrganizationGitLabConnection": {s.prepareMCPAttachDataSourceOrganizationGitLabConnection, s.mcpGitLabConnectionAttachmentAvailable},
		"selectDataSourceProviderRepository":           {s.prepareMCPSelectDataSourceProviderRepository, s.mcpProviderRepositorySelectionAvailable},
		"listDataSourceBranches":                       {s.prepareMCPListDataSourceBranches, s.mcpGitBranchListingAvailable},
		"listDataSourceProviderRepositories": {s.prepareMCPListDataSourceProviderRepositories, func() bool {
			return dataSourcesAvailable() && (s.githubAppService != nil || s.mcpGitLabRepositoryDiscoveryAvailable())
		}},
		"refreshOrganizationGitLabConnection":    {s.prepareMCPRefreshOrganizationGitLabConnection, s.mcpOrganizationGitLabRefreshAvailable},
		"listOrganizationGitLabRepositories":     {s.prepareMCPListOrganizationGitLabRepositories, s.mcpGitLabRepositoryDiscoveryAvailable},
		"getOrganizationGitLabConnection":        {s.prepareMCPGetOrganizationGitLabConnection, func() bool { return s.credentialsService != nil }},
		"disconnectOrganizationGitLabConnection": {s.prepareMCPDisconnectOrganizationGitLabConnection, func() bool { return s.credentialsService != nil && s.admissionService != nil }},

		"getOrganizationRetentionPolicy":    {s.prepareMCPGetOrganizationRetentionPolicy, orgsAvailable},
		"listOrganizationRetentionRuns":     {s.prepareMCPListOrganizationRetentionRuns, func() bool { return orgsAvailable() && s.retentionService != nil }},
		"updateOrganizationRetentionPolicy": {s.prepareMCPUpdateOrganizationRetentionPolicy, func() bool { return orgsAvailable() && s.admissionService != nil }},
		"getOrganization":                   {s.prepareMCPGetOrganization, func() bool { return s.orgService != nil }},
		"comparePipelineDeployment":         {s.prepareMCPCompareDeployment, func() bool { return s.pipelinesService != nil }},
		"listPipelineRuns":                  {s.prepareMCPListPipelineRuns, func() bool { return s.pipelinesService != nil }},
		"createOrganization":                {s.prepareMCPCreateOrganization, func() bool { return s.orgService != nil }},
		"listInventoryUsers":                {prepareMCPInventoryRead(s.mcpInventoryUsers), inventoryAvailable},
		"listInventoryOrganizations":        {prepareMCPInventoryRead(s.mcpInventoryOrganizations), inventoryAvailable},
		"listInventoryProjects":             {prepareMCPInventoryRead(s.mcpInventoryProjects), inventoryAvailable},
		"listInventoryDataSources":          {prepareMCPInventoryRead(s.mcpInventoryDataSources), inventoryAvailable},
		"listInventoryPipelines":            {prepareMCPInventoryRead(s.mcpInventoryPipelines), inventoryAvailable},
		"listInventoryDeployments":          {prepareMCPInventoryRead(s.mcpInventoryDeployments), inventoryAvailable},
		"listOrganizations":                 {s.prepareMCPListMyOrganizations, orgsAvailable},
		"listProjects":                      {s.prepareMCPListProjects, func() bool { return s.projectsService != nil }},
		"previewPipelineDeployment":         {s.prepareMCPPreviewDeployment, func() bool { return s.pipelinesService != nil }},
		"deployPipeline":                    {s.prepareMCPConfirmPipelineDeployment, func() bool { return s.pipelinesService != nil && s.admissionService != nil }},
		"getPipelineRunProgress":            {s.prepareMCPRunProgress, func() bool { return s.pipelinesService != nil }},
		"bootstrapPipelineCheckpoints":      {s.prepareMCPBootstrapPipelineCheckpoints, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"executePipeline":                   {s.prepareMCPExecutePipeline, func() bool { return pipelinesAvailable() && s.admissionService != nil }},
		"getProofObservationPolicy":         {s.prepareMCPGetProofObservationPolicy, proofObservationsAvailable},
		"setProofObservationPolicy":         {s.prepareMCPSetProofObservationPolicy, func() bool { return proofObservationsAvailable() && s.admissionService != nil }},
		"prepareProofObservation":           {s.prepareMCPPreviewProofObservation, s.mcpProofObservationReviewAvailable},
		"getProofObservation":               {s.prepareMCPGetProofObservation, proofObservationsAvailable},
		"cancelProofObservation":            {s.prepareMCPCancelProofObservation, func() bool { return proofObservationsAvailable() && s.admissionService != nil }},
		"compileObservedProofReceipt":       {s.prepareMCPCompileObservedProofReceipt, func() bool { return proofObservationsAvailable() && s.admissionService != nil }},
		"compileOperationalProofReceipt": {s.prepareMCPCompileOperationalProofReceipt, func() bool {
			operational, available := s.proofReceiptService.(proofreceiptsvc.DelegatedOperationalService)
			return available && operational.SupportsDelegatedOperational() && eventsAvailable() && s.admissionService != nil
		}},
		effectivePermissionsOperation: {prepareMCPEffectivePermissions, func() bool { return s.authorizationService != nil }},
		"listConnectorDescriptors":    {s.prepareMCPConnectorDescriptors, func() bool { return s.connectorRegistry != nil }},
		"prepareDataSourceSetup": {s.prepareMCPDataSourceSetup, func() bool {
			_, ok := s.dataSourceSetupAuthority()
			return ok
		}},
		"deleteOrganization":               {s.prepareMCPDeleteOrganization, func() bool { return orgsAvailable() && s.admissionService != nil }},
		"updateOrganization":               {s.prepareMCPUpdateOrganization, func() bool { return s.orgService != nil && s.admissionService != nil }},
		"createEnvironment":                {s.prepareMCPCreateEnvironment, environmentsWritable},
		"disableProjectEnvironment":        {s.prepareMCPDisableProjectEnvironment, environmentsWritable},
		"enableProjectEnvironment":         {s.prepareMCPEnableProjectEnvironment, environmentsWritable},
		"getEnvironment":                   {s.prepareMCPGetEnvironment, environmentsAvailable},
		"listODCSContracts":                {s.prepareMCPListODCSContracts, odcsAvailable},
		"createODCSContract":               {s.prepareMCPCreateODCSContract, odcsWriteAdmissionAvailable},
		"getODCSContract":                  {s.prepareMCPGetODCSContract, odcsAvailable},
		"updateODCSContract":               {s.prepareMCPUpdateODCSContract, odcsWriteAdmissionAvailable},
		"listODCSRevisions":                {s.prepareMCPListODCSRevisions, odcsAvailable},
		"createODCSRevision":               {s.prepareMCPCreateODCSRevision, odcsWriteAdmissionAvailable},
		"getODCSRevision":                  {s.prepareMCPGetODCSRevision, odcsAvailable},
		"inspectODCSRevision":              {s.prepareMCPInspectODCSRevision, odcsAvailable},
		"getODCSArtifact":                  {s.prepareMCPGetODCSArtifact, func() bool { return s.odcsArtifactImporter != nil }},
		"importODCSArtifacts":              {s.prepareMCPImportODCSArtifacts, odcsImportAvailable},
		"previewODCSRevisionImpact":        {s.prepareMCPPreviewODCSRevisionImpact, odcsWriteAdmissionAvailable},
		"listEnvironments":                 {s.prepareMCPListEnvironments, environmentsAvailable},
		"listProjectEnvironments":          {s.prepareMCPListProjectEnvironments, environmentsAvailable},
		"updateEnvironment":                {s.prepareMCPUpdateEnvironment, environmentsWritable},
		"deleteEnvironment":                {s.prepareMCPDeleteEnvironment, environmentsWritable},
		"deleteEnvironmentRuntimeVariable": {s.prepareMCPDeleteEnvironmentRuntimeVariable, environmentsWritable},
		"getEnvironmentRuntimeVariable":    {s.prepareMCPGetEnvironmentRuntimeVariable, environmentsAvailable},
		"prepareEnvironmentSecret":         {s.prepareMCPEnvironmentSecretReview, func() bool { _, ok := s.environmentSecretReviewAuthority(); return ok }},
		"deleteEnvironmentSecret":          {s.prepareMCPDeleteEnvironmentSecret, environmentsWritable},
		"getEnvironmentSecret":             {s.prepareMCPGetEnvironmentSecret, environmentsAvailable},
		"listEnvironmentRuntimeVariables":  {s.prepareMCPListEnvironmentRuntimeVariables, environmentsAvailable},
		"listEnvironmentSecrets":           {s.prepareMCPListEnvironmentSecrets, environmentsAvailable},
		"upsertEnvironmentRuntimeVariable": {s.prepareMCPUpsertEnvironmentRuntimeVariable, environmentsWritable},
		"compareRuntimeVariables":          {s.prepareMCPCompareRuntimeVariables, environmentsAvailable},
		"upsertRuntimeVariableDefinition":  {s.prepareMCPUpsertRuntimeVariableDefinition, environmentsWritable},
		"deleteRuntimeVariableDefinition":  {s.prepareMCPDeleteRuntimeVariableDefinition, environmentsWritable},

		"prepareDataSourceProviderGrantRevocation": {s.prepareMCPDataSourceProviderGrantRevocation, func() bool { _, ok := s.providerGrantRevocationOrigin(); return ok }},
		"refreshDataSourceProviderGrant":           {s.prepareMCPRefreshDataSourceProviderGrant, s.mcpDataSourceGrantRefreshAvailable},

		"prepareDataSourceConfigurationEdit":    {s.prepareMCPDataSourceConfigurationEdit, func() bool { _, ok := s.dataSourceSetupAuthority(); return ok }},
		"prepareSnowflakeDataSourceActivation":  {s.prepareMCPSnowflakeDataSourceActivation, func() bool { _, ok := s.snowflakeActivationAuthority(); return ok }},
		"prepareDataSourceWriteModeRestoration": {s.prepareMCPDataSourceWriteModeReview, func() bool { _, ok := s.dataSourceSetupAuthority(); return ok }},
		"prepareStoredDataSourceConnectionTest": {s.prepareMCPStoredDataSourceConnectionTest, func() bool { _, ok := s.dataSourceSetupAuthority(); return ok }},

		"preparePipelineRunRecovery": {s.prepareMCPPipelineRunRecovery, func() bool {
			_, ok := s.pipelineRunRecoveryReviewOrigin()
			return ok
		}},

		"preparePipelineWebhookSecretRotation": {s.prepareMCPWebhookSecretRotation, func() bool {
			_, ok := s.webhookSecretRotationAuthority()
			return triggersAvailable() && ok
		}},
	}
	contracts, err := PublicMCPToolContracts()
	if err != nil {
		return nil, err
	}
	tools := make([]MCPToolRegistration, 0, len(contracts))
	for _, tool := range contracts {
		adapter := adapters[tool.Operation]
		tools = append(tools, MCPToolRegistration{
			Name: tool.Name, PolicyOperation: tool.Operation, Description: tool.Contract.Description,
			InputSchema: tool.Contract.InputSchema, OutputSchema: tool.Contract.OutputSchema,
			Available: adapter.available, Prepare: adapter.prepare,
		})
	}
	return tools, nil
}

func (s *server) prepareMCPGetProject(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project string `json:"project_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getProject(ctx, org, project)
		},
	}, nil
}

func (s *server) prepareMCPGetOrganization(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getOrganization(ctx, org)
		},
	}, nil
}

func (s *server) prepareMCPListProjects(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListProjectsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListProjectsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProjects,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listProjects(ctx, org, args.Query.ListProjectsParams)
		},
	}, nil
}

func (s *server) prepareMCPDeleteOrganization(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.DeleteOrganizationJSONBody `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := validateOrganizationDeletionConfirmation(org, args.Body); err != nil {
				return nil, err
			}
			return struct{}{}, s.orgService.DeleteOrganization(ctx, org)
		},
	}, nil
}

func (s *server) prepareMCPUpdateOrganization(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.UpdateOrganization `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.updateOrganization(ctx, org, args.Body)
		},
	}, nil
}

func (s *server) prepareMCPConnectorDescriptors(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources,
		Execute: func(context.Context, slug.Slug) (any, error) {
			return s.listConnectorDescriptors(), nil
		},
	}, nil
}

type mcpInteger int64

func (i *mcpInteger) UnmarshalJSON(raw []byte) error {
	var number json.Number
	if len(raw) == 0 || raw[0] == '"' || json.Unmarshal(raw, &number) != nil {
		return xerror.ValidationFailed().Detail("expected a signed 64-bit integer")
	}
	if value, err := number.Int64(); err == nil {
		*i = mcpInteger(value)
		return nil
	}
	text := number.String()
	if exponentIndex := strings.IndexAny(text, "eE"); exponentIndex >= 0 {
		if strings.Trim(text[:exponentIndex], "-0.") == "" {
			*i = 0
			return nil
		}
		// Larger exponents cannot produce a nonzero int64 from these digits.
		exponent, err := strconv.Atoi(text[exponentIndex+1:])
		if err != nil || exponent < -len(raw) || exponent > len(raw)+19 {
			return xerror.ValidationFailed().Detail("expected a signed 64-bit integer")
		}
	}
	value, ok := new(big.Rat).SetString(text)
	if !ok || !value.IsInt() || !value.Num().IsInt64() {
		return xerror.ValidationFailed().Detail("expected a signed 64-bit integer")
	}
	*i = mcpInteger(value.Num().Int64())
	return nil
}

type mcpPageLimit int32

func (i *mcpPageLimit) UnmarshalJSON(raw []byte) error {
	var value mcpInteger
	if err := value.UnmarshalJSON(raw); err != nil {
		return err
	}
	if value < math.MinInt32 || value > math.MaxInt32 {
		return xerror.ValidationFailed().Detail("page limit is out of range")
	}
	*i = mcpPageLimit(value)
	return nil
}

func (s *server) prepareMCPRunProgress(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project     string `json:"project_slug"`
			Environment string `json:"environment_slug"`
			Run         string `json:"run_slug"`
		} `json:"path"`
		Query struct {
			AfterEvent *mcpInteger `json:"after_event"`
			Limit      *mcpInteger `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	var params api.GetPipelineRunProgressParams
	if args.Query.AfterEvent != nil {
		after := int64(*args.Query.AfterEvent)
		params.AfterEvent = &after
	}
	if args.Query.Limit != nil {
		limit := int(*args.Query.Limit)
		if int64(limit) != int64(*args.Query.Limit) {
			return MCPInvocation{}, xerror.ValidationFailed().Detail("run progress limit is out of range")
		}
		params.Limit = &limit
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	environment, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	run, err := slug.New(args.Path.Run)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "runs", ProjectSlug: project, EnvironmentSlug: environment, Slug: run},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getRunProgress(ctx, org, project, environment, run, params)
		},
	}, nil
}

func (s *server) prepareMCPListPipelineRuns(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project     string `json:"project_slug"`
			Environment string `json:"environment_slug"`
		} `json:"path"`
		Query struct {
			api.ListPipelineRunsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelineRunsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listPipelineRuns(ctx, org, project, env, args.Query.ListPipelineRunsParams)
		},
	}, nil
}

func (s *server) prepareMCPCompareDeployment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project     string `json:"project_slug"`
			Environment string `json:"environment_slug"`
			Pipeline    string `json:"pipeline_slug"`
		} `json:"path"`
		Body json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	pipeline, err := slug.New(args.Path.Pipeline)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: project, EnvironmentSlug: env, Slug: pipeline},
		AdditionalChecks: []MCPAdditionalCheck{
			{Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: pipeline}, Purpose: "authored_baseline"},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.compareDeployment(ctx, org, project, env, pipeline, args.Body)
		},
	}, nil
}

func (s *server) prepareMCPPreviewDeployment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project     string `json:"project_slug"`
			Environment string `json:"environment_slug"`
			Pipeline    string `json:"pipeline_slug"`
		} `json:"path"`
		Body api.PipelineDeploymentPreviewRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	pipeline, err := slug.New(args.Path.Pipeline)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "deployment_targets", ProjectSlug: project, EnvironmentSlug: env, Slug: pipeline},
		AdditionalChecks: []MCPAdditionalCheck{
			{Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: pipeline}, Purpose: "authored"},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal := ctx.Value(mcpPrincipalKey{}).(authorization.DelegatedPrincipal)
			actor := authorization.Input{
				OrgSlug: &org, Source: principal.Source(), UserSlug: principal.User, APIKeySlug: principal.APIKey,
				Operation: "previewPipelineDeployment", Action: model.Read,
			}
			return s.previewDeployment(ctx, org, project, env, pipeline, args.Body, s.deploymentPreviewAccessFor(actor))
		},
	}, nil
}
