package authorization

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strings"
)

var instanceInventoryRoutes = map[string]string{
	"listInventoryUsers":         "GET /admin/inventory/users",
	"listInventoryOrganizations": "GET /admin/inventory/organizations",
	"listInventoryProjects":      "GET /admin/inventory/organizations/:organization_slug/projects",
	"listInventoryDataSources":   "GET /admin/inventory/organizations/:organization_slug/data-sources",
	"listInventoryPipelines":     "GET /admin/inventory/organizations/:organization_slug/pipelines",
	"listInventoryDeployments":   "GET /admin/inventory/organizations/:organization_slug/deployments",
}

// OperationPublishPipelineFTPArtifact is the additional consent for producing an FTP handoff.
const OperationPublishPipelineFTPArtifact = "publishPipelineFTPArtifact"

// OperationPublishStandingProofChecks grants publication on behalf of a retained Proof mapping.
const OperationPublishStandingProofChecks = "publishStandingProofChecks"

// OperationSetupGitLabProofWebhook grants the provider mutation required by GitLab activation.
const OperationSetupGitLabProofWebhook = "setupGitLabProofWebhook"

// OperationProvisionProjectGitLabRepositorySetup grants remote initialization separately from saving a target.
const OperationProvisionProjectGitLabRepositorySetup = "provisionProjectGitLabRepositorySetup"

// OperationBindProjectGitLabRepositorySetupSource grants a source for an already provisioned setup.
const OperationBindProjectGitLabRepositorySetupSource = "bindProjectGitLabRepositorySetupSource"

var delegatedScopeKeys = func() map[Source]map[string]string {
	scopes := make(map[Source]map[string]string)
	for _, source := range []Source{SourceDelegatedUser, SourceDelegatedMachine, SourceDelegatedAccount, SourceDelegatedInstance} {
		scopes[source] = make(map[string]string)
		for id, op := range operationRules {
			if !slices.Contains(op.sources, string(source)) {
				continue
			}
			if source == SourceDelegatedAccount {
				profileRead := op.class == "self" && strings.HasPrefix(op.route, "GET ") &&
					slices.Equal(op.selectors["profile:read"], []string{"none"})
				accountOrganizations := op.class == "pre-tenant" && (id == "listOrganizations" &&
					op.route == "GET /organizations" && slices.Equal(op.selectors["organizations:read"], []string{"none"}) ||
					id == "createOrganization" && op.route == "POST /organizations" &&
						slices.Equal(op.selectors["organizations:create"], []string{"none"}))
				invitationDecline := id == "declineMyMemberInvitation" && op.class == "self" &&
					op.route == "POST /member-invitations/:slug/:invitation_slug/decline" && slices.Equal(op.selectors["profile:update"], []string{"none"})
				profileUpdate := id == "patchUsersProfile" && op.class == "self" && op.route == "PATCH /users/profile" &&
					len(op.selectors) == 2 && slices.Equal(op.selectors["profile:update"], []string{"none"}) &&
					slices.Equal(op.selectors["profile:update@mfa"], []string{"none"})
				prepareEmailMFAReview := id == "prepareUserEmailMFAReview" && op.class == "self" &&
					op.route == "POST /users/profile/mfa/review" && slices.Equal(op.selectors["profile:update"], []string{"none"})
				patRevoke := id == "deletePersonalAccessToken" && op.class == "self" &&
					op.route == "DELETE /users/profile/personal-access-tokens/:pat_slug" && slices.Equal(op.selectors["profile:update"], []string{"none"})
				if !profileUpdate && (len(op.selectors) != 1 || (!profileRead && !accountOrganizations && !invitationDecline && !patRevoke && !prepareEmailMFAReview)) {
					continue
				}
			} else if source == SourceDelegatedInstance {
				route, reviewed := instanceInventoryRoutes[id]
				if !reviewed || op.class != "global" || op.route != route ||
					len(op.selectors) != 1 || !slices.Equal(op.selectors["instance_inventory:read"], []string{"none"}) {
					continue
				}
			} else if !op.hasDelegatedTarget() {
				continue
			}
			scopes[source][id] = delegationScopeKey(source, id, op)
			if artifact := standingArtifactTriggerScopeOperation(id); artifact != "" {
				scopes[source][artifact] = delegationScopeKey(source, artifact, op)
			}
			if id == OperationEnableDataSourceProof {
				scopes[source][OperationPublishStandingProofChecks] = delegationScopeKey(source, OperationPublishStandingProofChecks, op)
				scopes[source][OperationSetupGitLabProofWebhook] = delegationScopeKey(source, OperationSetupGitLabProofWebhook, op)
			}
			if id == "executePipeline" {
				scopes[source][OperationPublishPipelineFTPArtifact] = delegationScopeKey(source, OperationPublishPipelineFTPArtifact, op)
			}
		}
	}
	return scopes
}()

func (op operation) hasDelegatedTarget() bool {
	const tenantRoute = "/organizations/:slug"
	_, route, found := strings.Cut(op.route, " ")
	return op.class == "tenant" && (len(op.selectors) != 0 || op.inspectOwnPermissions) && found &&
		(route == tenantRoute || strings.HasPrefix(route, tenantRoute+"/"))
}

func delegationScopeKey(source Source, id string, op operation) string {
	var value strings.Builder
	value.WriteString(strings.Join([]string{string(source), id, op.class, op.route}, "\n"))
	if op.inspectOwnPermissions {
		value.WriteByte('\n')
		value.WriteString(ownPermissionsSelector)
	}
	for _, permission := range slices.Sorted(maps.Keys(op.selectors)) {
		// FTP publication has its own consent revision. Keep the existing ordinary run key.
		if id == "executePipeline" && (permission == "datasources:read" || permission == "queries:execute") {
			continue
		}
		if id == "createProjectRepository" && permission == "projects:update@setup" {
			continue // Exact setup review uses a browser session.
		}
		if id == "setProjectPipelineBackend" && permission == "projects:read@backend_template_review" {
			continue // Template confirmation uses a browser session.
		}
		value.WriteByte('\n')
		value.WriteString(permission)
		value.WriteByte('=')
		value.WriteString(strings.Join(slices.Sorted(slices.Values(op.selectors[permission])), "|"))
	}
	// Changes to the supported issuer set require renewed consent.
	if id == "refreshDataSourceProviderGrant" {
		value.WriteString("\nprovider_effects=bigquery|gitlab|google_workspace|http|hubspot|stripe")
	}
	if id == "setProjectPipelineBackend" {
		value.WriteString("\nprovider_effects=git|gitlab|github_app_proposal_authority\nbackend_replacement=expected_project_updated_at|reconcile_and_remove_unmatched_pipelines")
	}
	digest := sha256.Sum256([]byte(value.String()))
	return id + ":" + hex.EncodeToString(digest[:])
}

// DelegationScopeKeys captures the current operation mappings for a newly authorized grant.
func DelegationScopeKeys(source Source) []string {
	return slices.Sorted(maps.Values(delegatedScopeKeys[source]))
}

// DelegationScopeKey returns the current mapping revision for an operation.
func DelegationScopeKey(source Source, operation string) string {
	return delegatedScopeKeys[source][operation]
}

func standingArtifactTriggerScopeOperation(operation string) string {
	switch operation {
	case "createPipelineTrigger":
		return "createPipelineArtifactCompletionTrigger"
	case "updatePipelineTrigger":
		return "updatePipelineArtifactCompletionTrigger"
	default:
		return ""
	}
}

// StandingArtifactTriggerScopeKey returns separate consent for an artifact-consuming completion revision.
func StandingArtifactTriggerScopeKey(source Source, operation string) string {
	return DelegationScopeKey(source, standingArtifactTriggerScopeOperation(operation))
}

// StandingReviewedTriggerPinScopeKey returns renewed consent for a reviewed schedule or webhook update.
func StandingReviewedTriggerPinScopeKey(source Source, operation string) string {
	if operation != "updatePipelineTrigger" {
		return ""
	}
	return DelegationScopeKey(source, OperationConfirmPipelineTriggerPin)
}

// ReadOnlyAccountDelegationScopeKeys returns the reviewed account reads.
func ReadOnlyAccountDelegationScopeKeys() []string {
	return slices.DeleteFunc(DelegationScopeKeys(SourceDelegatedAccount), func(key string) bool {
		operation, _, _ := strings.Cut(key, ":")
		return !strings.HasPrefix(operationRules[operation].route, "GET ")
	})
}

// ReadOnlyUserDelegationScopeKeys returns reviewed reads at their current mapping revision.
func ReadOnlyUserDelegationScopeKeys() []string {
	var keys []string
	// Only discovery and presentation belong in read-only consent.
	for _, id := range []string{"listApplications", "openApplication"} {
		op := operationRules[id]
		if len(op.selectors) == 1 && slices.Equal(op.selectors["applications:view"], []string{"applications"}) {
			if key := DelegationScopeKey(SourceDelegatedUser, id); key != "" {
				keys = append(keys, key)
			}
		}
	}
	for _, operationID := range []string{
		OperationGetEffectivePermissions,
		"listAPIKeys", "getAPIKey",
		"getOrganization", "getProject", "listProjects", "getDataSource", "listDataSources", "listConnectorDescriptors", "introspectDataSourceSchema",
		"getSnowflakeOnboarding",
		"getCachedDataSourceSchemaPage", "listDataSourceBranches",
		"getProjectRepositorySetup", "getProjectRepositorySetupAttempt",
		"getOrganizationGitHubAppConnection", "getOrganizationGitLabConnection", "listOrganizationGitLabRepositories",
		"getDataSourceProofConfiguration", "listProofConfigurations",
		"getProofObservationPolicy", "getProofObservation",
		"listProofReceipts", "getProofReceipt",
		"listODCSContracts", "getODCSContract", "listODCSRevisions", "getODCSRevision", "inspectODCSRevision",
		"getODCSArtifact", "previewODCSRevisionImpact",
		"listEnvironments", "getEnvironment", "listProjectEnvironments",
		"listEnvironmentRuntimeVariables", "getEnvironmentRuntimeVariable", "compareRuntimeVariables",
		"listEnvironmentSecrets", "getEnvironmentSecret",
		"listMembers", "getOrganizationRetentionPolicy", "listOrganizationRetentionRuns",
		"listMemberInvitations", "getMemberInvitation",
		"listEvents", "listSecurityAuditEvents", "exportSecurityAuditEvents",
		"listRolePermissionCatalog", "listRoleGrants", "listRoles", "getRole",
		"getPipelineOperationalCapabilities", "formatPipelineSpec", "listPipelines", "getPipeline", "getPipelineDraft", "listPipelineVersions", "getPipelineVersion",
		"getPipelineCompiledPlan",
		"listPipelineCreationProposals", "getPipelineCreationProposal",
		"listPipelineDeployments", "getPipelineDeployment", "comparePipelineDeployment", "previewPipelineDeployment", "getPipelineExecutionControl", "getSuccessfulRunRecency",
		"listPipelineRuns", "getPipelineRun", "getPipelineRunProgress",
		"getPipelineRunCompletion", "getPipelineRunConnected", "listPipelineRunTriggerRetryAttempts",
		"getProjectReadiness", "getPipelineReadiness",
		"listDriftImpactReports", "getDriftImpactReport",
		"validatePipeline", "listPipelineValidationResults", "getPipelineValidationResult",
		"listQueries", "getQuery", "getQueryExecutionSummary", "listQueryExecutions", "getQueryExecution",
		"listNotifications", "getNotification", "listAlertPolicies", "getAlertPolicy",
		"listAlertDeliveryAttempts", "listNotificationDeliveryAttempts",
		"listAlertDestinations", "getAlertDestination", "listNotificationConnections",
		"listAlertPolicySourceMetadata",
		"listDataSourceRefs", "getDataSourceRef", "listDataSourceBindings", "getDataSourceBinding",
		"listPipelineTriggers", "getPipelineTrigger", "listPipelineWebhookDeliveries", "getPipelineWebhookDelivery", "listPipelineScheduleFires",
	} {
		op := operationRules[operationID]
		key := delegatedScopeKeys[SourceDelegatedUser][operationID]
		readRoute := strings.HasPrefix(op.route, "GET ") ||
			(operationID == "formatPipelineSpec" && op.route == `POST /organizations/:slug/pipeline-spec\:format`) ||
			(operationID == "previewODCSRevisionImpact" && op.route == "POST /organizations/:slug/projects/:project_slug/contracts/:contract_slug/impact") ||
			(operationID == "comparePipelineDeployment" && op.route == `POST /organizations/:slug/projects/:project_slug/environments/:environment_slug/pipelines/:pipeline_slug/deployment\:compare`) ||
			(operationID == "previewPipelineDeployment" && op.route == `POST /organizations/:slug/projects/:project_slug/environments/:environment_slug/pipelines/:pipeline_slug/deployment\:preview`) ||
			(operationID == "validatePipeline" && op.route == "POST /organizations/:slug/projects/:project_slug/environments/:environment_slug/pipeline-validation")
		if key != "" && readRoute &&
			!slices.ContainsFunc(slices.Collect(maps.Keys(op.selectors)), func(check string) bool {
				permission, _, _ := strings.Cut(check, "@")
				// These filters read archived records using the separate restore permission.
				return !strings.HasSuffix(permission, ":read") &&
					(operationID != "listRoles" || permission != "roles:restore") &&
					(operationID != "listQueries" || permission != "queries:restore")
			}) {
			keys = append(keys, key)
		}
	}
	return keys
}

// DelegationScopeDescriptions describes the operation mappings offered during consent.
func DelegationScopeDescriptions(keys []string) []string {
	var descriptions []string
	for _, key := range keys {
		operation, _, _ := strings.Cut(key, ":")
		if rule, ok := applicationRules[operation]; ok {
			descriptions = append(descriptions, rule.description)
			continue
		}
		switch operation {
		case OperationGetEffectivePermissions:
			operation = "Inspect the current permissions available to this grant"
		case "getUsersProfile":
			operation = "View your profile, including your email address"
		case "patchUsersProfile":
			operation = "Edit your profile details"
		case "prepareUserEmailMFAReview":
			operation = "Open first-party review of your email MFA setting"
		case "listPersonalAccessTokens":
			operation = "List personal access token metadata"
		case "getPersonalAccessToken":
			operation = "View details of one of your personal access tokens"
		case "deletePersonalAccessToken":
			operation = "Revoke your personal access tokens"
		case "listMyMemberInvitations":
			operation = "List pending invitations addressed to your verified email"
		case "declineMyMemberInvitation":
			operation = "Decline pending invitations addressed to your verified email"
		case "listInventoryUsers":
			operation = "List instance user metadata"
		case "listInventoryOrganizations":
			operation = "List organizations across the installation"
		case "listInventoryProjects":
			operation = "List projects in one selected organization"
		case "listInventoryDataSources":
			operation = "List redacted data source metadata in one selected organization"
		case "listInventoryPipelines":
			operation = "List pipelines in one selected organization"
		case "listInventoryDeployments":
			operation = "List pipeline deployments in one selected organization"
		case "listOrganizations":
			operation = "List the organizations you belong to"
		case "createOrganization":
			operation = "Create organizations and become their administrator"
		case "getOrganization":
			operation = "View the organization"
		case "deleteOrganization":
			operation = "Permanently delete the authorized organization after confirming its slug"
		case "updateOrganization":
			operation = "Rename the organization"
		case "getOrganizationGitHubAppConnection":
			operation = "View the organization's saved GitHub App connection"
		case "disconnectOrganizationGitHubAppConnection":
			operation = "Disconnect the organization's saved GitHub App connection"
		case "getOrganizationGitLabConnection":
			operation = "View the organization's saved GitLab connection"
		case "selectDataSourceProviderRepository":
			operation = "Select and test a provider repository for a saved data source"
		case "listDataSourceProviderRepositories":
			operation = "List repositories available to a data source you can update"
		case "listDataSourceBranches":
			operation = "List saved Git repository branches for the selected data source"
		case "listOrganizationGitLabRepositories":
			operation = "List repositories visible to the shared GitLab connection"
		case "attachDataSourceOrganizationGitLabConnection":
			operation = "Attach the organization's shared GitLab connection to a saved data source"
		case "refreshOrganizationGitLabConnection":
			operation = "Refresh the verified shared GitLab connection"
		case "disconnectOrganizationGitLabConnection":
			operation = "Revoke the organization's shared GitLab connection and disable its attached data sources"
		case "revokeMemberInvitation":
			operation = "Revoke a pending member invitation"
		case "removeMember":
			operation = "Remove an organization member"
		case "createProjectRepository":
			operation = "Save a private project repository target for browser review"
		case OperationProvisionProjectGitLabRepositorySetup:
			operation = "Create or initialize the exact saved private GitLab repository"
		case OperationBindProjectGitLabRepositorySetupSource:
			operation = "Bind a data source to the exact provisioned private GitLab repository"
		case "listProjects":
			operation = "List projects"
		case "getProject":
			operation = "View projects"
		case "updateProject":
			operation = "Rename projects"
		case "prepareProjectPipelineBackendTemplateReview":
			operation = "Open browser review for creating a private repository from the template and setting the project backend"
		case "setProjectPipelineBackend":
			operation = "Adopt or replace a Git backend, save the verified GitHub App proposal identity, and remove pipelines absent from a replacement backend"
		case "createProject":
			operation = "Create projects and enable their default environment"
		case "deleteProject":
			operation = "Permanently delete projects and their Core resources"
		case OperationCleanupDeletedProjectRemoteFiles:
			operation = "Remove the saved Git pipeline files when deleting a project"
		case "listAPIKeys":
			operation = "List organization API key metadata"
		case "getAPIKey":
			operation = "View metadata for an organization API key"
		case "deleteAPIKey":
			operation = "Revoke organization API keys"
		case "getDataSource":
			operation = "View a data source and its connection settings"
		case "getSnowflakeOnboarding":
			operation = "View a saved Snowflake identity and its setup instructions"
		case "updateDataSource":
			operation = "Rename data sources, change a supported connection timeout, or make eligible sources read-only"
		case "deleteDataSource":
			operation = "Archive a data source"
		case "restoreDataSource":
			operation = "Restore an archived data source"
		case "refreshDataSourceProviderGrant":
			operation = "Refresh an authorized data source’s saved BigQuery, GitLab, Google Workspace, HTTP OAuth, HubSpot or Stripe grant"
		case "prepareDataSourceProviderGrantRevocation":
			operation = "Open browser review for revoking an authorized data source's provider grant"
		case "prepareDataSourceConfigurationEdit":
			operation = "Open connection settings for an authorized data source"
		case "prepareSnowflakeDataSourceActivation":
			operation = "Open browser review for enabling an authorized Snowflake connection"
		case "prepareDataSourceWriteModeRestoration":
			operation = "Open browser review for making an authorized source writable"
		case "prepareStoredDataSourceConnectionTest":
			operation = "Open browser review for testing an authorized saved connection"
		case "introspectDataSourceSchema":
			operation = "View a data source's cached schema"
		case "getCachedDataSourceSchemaPage":
			operation = "View a large cached data source schema in pages"
		case "listGoogleWorkspaceFiles":
			operation = "List selected Google Workspace file metadata"
		case "getGoogleWorkspaceFile":
			operation = "View metadata for a selected Google Workspace file"
		case "getGoogleWorkspaceWorksheets":
			operation = "List worksheet metadata for a selected Google spreadsheet"
		case "verifyGoogleWorkspaceFiles":
			operation = "Verify selected Google Workspace files using the saved source"
		case "refreshDataSourceSchema":
			operation = "Refresh a data source's cached schema from the provider"
		case "executeQuery":
			operation = "Run a supported saved read query against its configured data source"
		case "importODCSArtifacts":
			operation = "Preview or import data contract artifacts from the project's saved Git source"
		case "reconcilePipelines":
			operation = "Preview or reconcile pipeline files from the project's saved Git source"
		case "listODCSContracts":
			operation = "List data contracts in a project"
		case "getODCSContract":
			operation = "View a data contract"
		case "listODCSRevisions":
			operation = "List revisions of a data contract"
		case "getODCSRevision":
			operation = "View a data contract revision and its document"
		case "inspectODCSRevision":
			operation = "Inspect a data contract revision and its declaration coverage"
		case "getODCSArtifact":
			operation = "Download an original data contract file, including its comments"
		case "previewODCSRevisionImpact":
			operation = "Compare data contract revisions and inspect project pipeline impacts"
		case "createODCSContract":
			operation = "Create a data contract"
		case "updateODCSContract":
			operation = "Update or archive a data contract"
		case "createODCSRevision":
			operation = "Record a data contract revision"
		case "listDataSources":
			operation = "List data sources in the organization"
		case "listConnectorDescriptors":
			operation = "List connector methods available on this installation"
		case "listEnvironments":
			operation = "List environments in the organization"
		case "getEnvironment":
			operation = "View an environment"
		case "createEnvironment":
			operation = "Create environments"
		case "updateEnvironment":
			operation = "Edit environment metadata while preserving protection"
		case "deleteEnvironment":
			operation = "Delete environments and revoke their stored secret credentials"
		case "listProjectEnvironments":
			operation = "List environments enabled for a project"
		case "enableProjectEnvironment":
			operation = "Enable a project's environment or change its default assignment"
		case "disableProjectEnvironment":
			operation = "Disable a project's environment"
		case "listEnvironmentRuntimeVariables":
			operation = "List runtime variables and their values in an environment"
		case "getEnvironmentRuntimeVariable":
			operation = "View the value of an environment runtime variable"
		case "compareRuntimeVariables":
			operation = "Compare runtime variable values across the organization"
		case "upsertEnvironmentRuntimeVariable":
			operation = "Create or change non-secret environment variable values"
		case "deleteEnvironmentRuntimeVariable":
			operation = "Delete non-secret environment variable values"
		case "upsertRuntimeVariableDefinition":
			operation = "Create or change non-secret runtime variable definitions"
		case "deleteRuntimeVariableDefinition":
			operation = "Delete non-secret runtime variable definitions"
		case "listEnvironmentSecrets":
			operation = "List environment secret names and descriptions"
		case "prepareEnvironmentSecret":
			operation = "Open a signed-in Core form for one authorized environment secret key"
		case "getEnvironmentSecret":
			operation = "View the name and description of an environment secret"
		case "deleteEnvironmentSecret":
			operation = "Delete environment secrets and revoke their stored credentials"
		case "listMembers":
			operation = "List organization members, including their email addresses"
		case "listMemberInvitations":
			operation = "List organization invitations and recipients"
		case "getMemberInvitation":
			operation = "View a member invitation and its recipient"
		case "listEvents":
			operation = "View organization event history"
		case "listSecurityAuditEvents":
			operation = "View the organization's security audit history"
		case "exportSecurityAuditEvents":
			operation = "Download the organization's security audit history as CSV"
		case "getOrganizationRetentionPolicy":
			operation = "View the organization's retention policy"
		case "updateOrganizationRetentionPolicy":
			operation = "Change the organization's retention policy"
		case "listOrganizationRetentionRuns":
			operation = "List the organization's retention maintenance runs"
		case "listRolePermissionCatalog":
			operation = "View the permission catalog"
		case "listRoleGrants":
			operation = "List organization role grants"
		case "listRoles":
			operation = "List organization roles, including archived roles when authorized"
		case "deleteRole":
			operation = "Archive custom roles"
		case "revokeRoleGrant":
			operation = "Revoke existing role grants"
		case "getRole":
			operation = "View an organization role and its permissions"
		case "getPipelineOperationalCapabilities":
			operation = "View pipeline operational capabilities"
		case "prepareDataSourceSetup":
			operation = "Open browser setup for testing and creating a data source"
		case "formatPipelineSpec":
			operation = "Format a submitted pipeline specification"
		case "listPipelines":
			operation = "List pipelines in a project"
		case "getPipeline":
			operation = "Read an authored pipeline and your own draft"
		case "getPipelineDraft":
			operation = "Read your own pipeline draft"
		case "savePipelineDraft":
			operation = "Save changes to your own pipeline draft"
		case OperationUpdatePipeline:
			operation = "Save changes to your own pipeline draft and queue Git publication"
		case "deletePipelineDraft":
			operation = "Discard your own pipeline draft"
		case "publishPipelineDraft":
			operation = "Propose your own pipeline draft for review in the linked repository"
		case "refreshPipelineDraftProposal":
			operation = "Update your draft's proposal status from the linked repository"
		case "listPipelineVersions":
			operation = "List retained versions of a pipeline"
		case "getPipelineVersion":
			operation = "Read the authored specification of a retained pipeline version"
		case "getPipelineCompiledPlan":
			operation = "View the identity and status of a retained compiled pipeline plan"
		case "compilePipelineVersion":
			operation = "Compile and retain a plan for an existing pipeline version"
		case "listPipelineCreationProposals":
			operation = "List the pipeline creation proposals you initiated in a project"
		case "getPipelineCreationProposal":
			operation = "Read a pipeline creation proposal you initiated"
		case "createPipelineProposal":
			operation = "Propose a new pipeline for review in a project's linked repository"
		case "listPipelineDeployments":
			operation = "List deployments in a project environment"
		case "getPipelineDeployment":
			operation = "View a pipeline deployment and its active version"
		case "bootstrapPipelineCheckpoints":
			operation = "Initialize incremental source checkpoints for a deployed pipeline"
		case "executePipeline":
			operation = "Start a run or backfill of a deployed pipeline"
		case OperationPublishPipelineFTPArtifact:
			operation = "Publish an FTP handoff artifact from a manually started pipeline"
		case "comparePipelineDeployment":
			operation = "Compare a submitted specification with a deployed pipeline version"
		case "previewPipelineDeployment":
			operation = "Preview authorized targets for a pipeline version"
		case "deployPipeline":
			operation = "Deploy an exact reviewed pipeline version"
		case "getPipelineExecutionControl":
			operation = "View pipeline pause and execution attempt status"
		case "setPipelineExecutionControl":
			operation = "Pause new execution attempts for a deployed pipeline"
		case "getSuccessfulRunRecency":
			operation = "View successful run recency for a deployed pipeline"
		case "updateSuccessfulRunRecency":
			operation = "Set the successful-run recency expectation for a deployed pipeline"
		case "getDataSourceProofConfiguration":
			operation = "View Proof settings and assessment targets for a repository source"
		case "setDataSourceProofConfiguration":
			operation = "Disable Proof assessments and check publication for a repository source"
		case OperationEnableDataSourceProof:
			operation = "Enable recurring Proof assessments for exact repository targets"
		case OperationPublishStandingProofChecks:
			operation = "Publish future Proof checks for exact saved repository targets"
		case OperationSetupGitLabProofWebhook:
			operation = "Set up a GitLab project webhook for Proof assessments"
		case "listProofConfigurations":
			operation = "List repository Proof settings across the organization"
		case "getProofObservationPolicy":
			operation = "View Proof observation limits in a project environment"
		case "setProofObservationPolicy":
			operation = "Set Proof observation limits in a project environment"
		case "prepareProofObservation":
			operation = "Preview an exact read-only Proof observation without starting it"
		case "getProofObservation":
			operation = "View the status of a retained Proof observation"
		case "cancelProofObservation":
			operation = "Cancel a selected Proof observation"
		case "compileObservedProofReceipt":
			operation = "Compile a receipt from selected Proof observations and queue its check when enabled"
		case "compileOperationalProofReceipt":
			operation = "Compile an operational Proof receipt from a retained structural run check"
		case "listProofReceipts":
			operation = "List retained Proof receipts in a project environment"
		case "getProofReceipt":
			operation = "View a retained Proof receipt and its candidate verdict"
		case "listPipelineRuns":
			operation = "List run status in a project environment"
		case "listPipelineScheduleFires":
			operation = "View past and upcoming schedule status for a trigger"
		case "getPipelineRun":
			operation = "View retained run diagnostics and authorized artifact evidence"
		case "preparePipelineRunRecovery":
			operation = "Open browser review for recovery of an authorized pipeline run"
		case "getPipelineRunProgress":
			operation = "View progress and step status for one retained run"
		case "getPipelineRunCompletion":
			operation = "View the retained run group outcome and authorized completion decisions"
		case "getPipelineRunConnected":
			operation = "View authorized run relationships and completion decisions"
		case "listPipelineRunTriggerRetryAttempts":
			operation = "View retained retry status and authorized run identities"
		case "getProjectReadiness":
			operation = "Check readiness of the pipelines in one project"
		case "getProjectRepositorySetup":
			operation = "View the current repository setup for a project"
		case "getProjectRepositorySetupAttempt":
			operation = "View a retained repository setup attempt"
		case "abandonProjectRepositorySetup":
			operation = "Abandon an unfinished repository setup while preserving provider resources"
		case "getPipelineReadiness":
			operation = "Check the selected pipeline's readiness across project environments"
		case "listDriftImpactReports":
			operation = "List drift and impact report status for the selected project or pipeline"
		case "getDriftImpactReport":
			operation = "View status and severity for one retained drift or impact report"
		case "listPipelineValidationResults":
			operation = "List saved validation status in a project environment"
		case "revalidatePipeline":
			operation = "Revalidate the saved pipeline for an environment and record the outcome"
		case "validatePipeline":
			operation = "Validate a submitted pipeline against authorized inputs"
		case OperationRecordPipelineValidation:
			operation = "Save pipeline validation history and contract impact reports"
		case OperationPublishValidationNotification:
			operation = "Publish an in-app alert for a blocking saved pipeline validation result"
		case OperationDeliverValidationSlackNotification:
			operation = "Send blocking pipeline validation alerts to Slack destinations allowed by alert policy"
		case OperationDeliverValidationEmailNotification:
			operation = "Send blocking pipeline validation alerts to email recipients allowed by alert policy"
		case "getPipelineValidationResult":
			operation = "View the status of one retained validation result"
		case "listQueries":
			operation = "List saved query definitions on a data source"
		case "getQuery":
			operation = "Read a saved query statement and its parameter definitions"
		case "getQueryExecutionSummary":
			operation = "View the latest successful saved query execution identity"
		case "listQueryExecutions":
			operation = "List saved query executions, including retained result data"
		case "getQueryExecution":
			operation = "Read retained result data for one saved query execution"
		case "createQuery":
			operation = "Create saved query definitions"
		case "updateQuery":
			operation = "Change saved query definitions"
		case "deleteQuery":
			operation = "Archive saved query definitions"
		case "purgeQuery":
			operation = "Permanently delete an archived query and its execution history"
		case "restoreQuery":
			operation = "Restore archived query definitions"
		case "listNotifications":
			operation = "List organization notifications"
		case "getNotification":
			operation = "View one notification and its display metadata"
		case "listAlertDeliveryAttempts":
			operation = "List delivery status for notifications across the organization"
		case "listNotificationDeliveryAttempts":
			operation = "List delivery status for one notification"
		case "listAlertDestinations":
			operation = "List alert destinations and their routing settings"
		case "createAlertDestination":
			operation = "Create an email or Slack alert destination"
		case "updateAlertDestination":
			operation = "Change the selected alert destination and its routing settings"
		case "getAlertDestination":
			operation = "View routing settings for the selected alert destination"
		case "deleteAlertDestination":
			operation = "Delete an alert destination and remove its policy bindings"
		case "testAlertDestination":
			operation = "Send a test notification to the selected alert destination"
		case "listNotificationConnections":
			operation = "List notification connection status and workspace and channel metadata"
		case "createNotificationConnection":
			operation = "Create a pending Slack notification connection"
		case "disconnectNotificationConnection":
			operation = "Disconnect the selected Slack notification connection in Core"
		case "listAlertPolicySourceMetadata":
			operation = "List alert policy source choices and authorized event references"
		case "acknowledgeNotification":
			operation = "Acknowledge a notification"
		case "resolveNotification":
			operation = "Resolve a notification"
		case "listAlertPolicies":
			operation = "List organization alert policies"
		case "getAlertPolicy":
			operation = "View one alert policy and its routing rules"
		case "createAlertPolicy":
			operation = "Create an alert policy and bind its destinations"
		case "updateAlertPolicy":
			operation = "Change an alert policy and its destination bindings"
		case "deleteAlertPolicy":
			operation = "Delete an alert policy and remove its destination bindings"
		case "listDataSourceRefs":
			operation = "List project pipeline data source references"
		case "getDataSourceRef":
			operation = "View a pipeline data source reference"
		case "createDataSourceRef":
			operation = "Create a pipeline data source reference"
		case "updateDataSourceRef":
			operation = "Change a pipeline data source reference"
		case "deleteDataSourceRef":
			operation = "Delete a pipeline data source reference"
		case "listDataSourceBindings":
			operation = "List the concrete data source bindings for a project environment"
		case "getDataSourceBinding":
			operation = "View which data source a pipeline reference uses"
		case "upsertDataSourceBinding":
			operation = "Bind a pipeline reference to a data source"
		case "deleteDataSourceBinding":
			operation = "Remove a pipeline data source binding"
		case "listPipelineTriggers":
			operation = "List pipeline triggers in a project environment"
		case "getPipelineTrigger":
			operation = "View one pipeline trigger definition"
		case "createPipelineTrigger":
			operation = "Create a disabled schedule or completion trigger"
		case "updatePipelineTrigger":
			operation = "Update a pipeline trigger under the originating authorization"
		case OperationConfirmPipelineTriggerPin:
			operation = "Enable a schedule or keyed webhook using a reviewed compiled pipeline version"
		case "createPipelineArtifactCompletionTrigger":
			operation = "Create and enable a completion trigger that reads an authorized FTP artifact"
		case "updatePipelineArtifactCompletionTrigger":
			operation = "Update and enable a completion trigger that reads an authorized FTP artifact"
		case "deletePipelineTrigger":
			operation = "Delete a pipeline trigger and revoke its webhook credentials"
		case "listPipelineWebhookDeliveries":
			operation = "List webhook delivery status for a pipeline trigger"
		case "getPipelineWebhookDelivery":
			operation = "View a pipeline webhook delivery and its status"
		case "preparePipelineWebhookSecretRotation":
			operation = "Open browser review for webhook secret rotation on an authorized pipeline"
		case "replayPipelineWebhookDelivery":
			operation = "Replay a retained pipeline webhook delivery"
		}
		descriptions = append(descriptions, operation)
	}
	return descriptions
}
