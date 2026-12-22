package authorization

import (
	"context"
	_ "embed"
	"encoding/csv"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

// Source is established by authentication, before constructing an authorization input.
type Source string

const (
	OperationGetEffectivePermissions        = "getEffectivePermissions"
	SourceSession                    Source = "session"
	SourcePAT                        Source = "PAT"
	SourceManagingPAT                Source = "management-enabled PAT"
	SourceAPIKey                     Source = "API key"
	SourceQueuedMember               Source = "queued member"
	SourceDelegatedUser              Source = "delegated user"
	SourceDelegatedAccount           Source = "delegated account"
	SourceDelegatedInstance          Source = "delegated instance operator"
	SourceDelegatedMachine           Source = "delegated machine"
)

const (
	OperationRegisterMCPMachineClient           = "registerMCPMachineClient"
	OperationDisconnectMCPMachineClient         = "disconnectMCPMachineClient"
	OperationRecordPipelineValidation           = "recordPipelineValidation"
	OperationConfirmPipelineTriggerPin          = "confirmPipelineTriggerPin"
	OperationPublishValidationNotification      = "publishValidationNotification"
	OperationDeliverValidationSlackNotification = "deliverValidationSlackNotification"
	OperationDeliverValidationEmailNotification = "deliverValidationEmailNotification"
	OperationUpdatePipeline                     = "updatePipeline"
	OperationEnableDataSourceProof              = "enableDataSourceProof"
	OperationCleanupDeletedProjectRemoteFiles   = "cleanupDeletedProjectRemoteFiles"
)

type operation struct {
	class                 string
	sources               []string
	selectors             map[string][]string
	route                 string
	inspectOwnPermissions bool
}

const ownPermissionsSelector = "self=granted_operations"

//go:embed operations.csv
var operationMatrix string

var operationRoutes, operationRules = func() (map[string]string, map[string]operation) {
	rows, err := csv.NewReader(strings.NewReader(operationMatrix)).ReadAll()
	if err != nil {
		panic(err)
	}
	routes := make(map[string]string, len(rows)-1)
	rules := map[string]operation{
		"instanceUserAdministration":        {class: "global", sources: []string{"session", "PAT"}, selectors: parseSelectors("users:read=none users:update=none")},
		"authorizeQueuedProposalUpdate":     {class: "tenant", sources: []string{"queued member"}, selectors: parseSelectors("pipelines:update=pipelines")},
		"authorizeQueuedProposalCreate":     {class: "tenant", sources: []string{"queued member"}, selectors: parseSelectors("pipelines:create=projects")},
		OperationRegisterMCPMachineClient:   {class: "tenant", sources: []string{string(SourceSession)}, selectors: parseSelectors("api_keys:update=api_keys")},
		OperationDisconnectMCPMachineClient: {class: "tenant", sources: []string{string(SourceSession)}, selectors: parseSelectors("api_keys:delete=api_keys")},
	}
	for _, row := range rows[1:] {
		id, route := row[0], row[1]+" "+row[2]
		if _, duplicate := rules[id]; duplicate || routes[route] != "" {
			panic("duplicate authorization operation " + id)
		}
		routes[route] = id
		var selectors map[string][]string
		inspectOwnPermissions := row[7] == ownPermissionsSelector
		if inspectOwnPermissions {
			if id != OperationGetEffectivePermissions || route != "GET /organizations/:slug/authorization/permissions" || row[5] != "" {
				panic("invalid permission discovery operation " + id)
			}
		} else {
			selectors = parseSelectors(row[7])
		}
		permissions := strings.Fields(row[5])
		for _, permission := range permissions {
			if len(selectors[permission]) == 0 {
				panic("missing authorization selector: " + id + " " + permission)
			}
		}
		for check := range selectors {
			permission, _, _ := strings.Cut(check, "@")
			if !slices.Contains(permissions, permission) {
				panic("unlisted authorization permission: " + id + " " + permission)
			}
		}
		rules[id] = operation{class: row[3], sources: strings.Split(row[4], ", "), selectors: selectors, route: route, inspectOwnPermissions: inspectOwnPermissions}
	}
	if _, duplicate := rules[OperationRecordPipelineValidation]; duplicate {
		panic("duplicate authorization operation " + OperationRecordPipelineValidation)
	}
	rules[OperationRecordPipelineValidation] = operation{
		class: "tenant", route: rules["validatePipeline"].route,
		sources:   []string{string(SourceSession), string(SourcePAT), string(SourceAPIKey), string(SourceDelegatedUser), string(SourceDelegatedMachine)},
		selectors: parseSelectors("pipelines:update=project_environments pipelines:update@contract_impact=pipelines"),
	}
	if _, duplicate := rules[OperationPublishValidationNotification]; duplicate {
		panic("duplicate authorization operation " + OperationPublishValidationNotification)
	}
	rules[OperationPublishValidationNotification] = operation{
		class: "tenant", route: rules["revalidatePipeline"].route,
		sources:   []string{string(SourceDelegatedUser)},
		selectors: parseSelectors("pipelines:update=deployment_targets pipelines:read=pipelines environments:read=project_environments datasources:read=organization"),
	}
	if _, duplicate := rules[OperationDeliverValidationSlackNotification]; duplicate {
		panic("duplicate authorization operation " + OperationDeliverValidationSlackNotification)
	}
	rules[OperationDeliverValidationSlackNotification] = operation{
		class: "tenant", route: rules["revalidatePipeline"].route,
		sources:   []string{string(SourceDelegatedUser)},
		selectors: parseSelectors("pipelines:update=deployment_targets pipelines:read=pipelines environments:read=project_environments datasources:read=organization alert_policies:read=alert_policies alert_destinations:read=alert_destinations"),
	}
	if _, duplicate := rules[OperationDeliverValidationEmailNotification]; duplicate {
		panic("duplicate authorization operation " + OperationDeliverValidationEmailNotification)
	}
	rules[OperationDeliverValidationEmailNotification] = rules[OperationDeliverValidationSlackNotification]
	rules[OperationCleanupDeletedProjectRemoteFiles] = operation{
		class: "tenant", route: rules["deleteProject"].route,
		sources:   []string{string(SourceDelegatedUser), string(SourceDelegatedMachine)},
		selectors: parseSelectors("projects:delete=projects datasources:read=datasources"),
	}
	rules[OperationConfirmPipelineTriggerPin] = operation{
		class: "tenant", route: rules["updatePipelineTrigger"].route,
		sources:   []string{string(SourceDelegatedUser), string(SourceDelegatedMachine)},
		selectors: parseSelectors("pipeline_triggers:update=pipeline_triggers pipelines:execute=deployed_pipelines pipelines:read=pipelines environments:read=project_environments environments:read@runtime_input=environment_runtime_variables|runtime_variable_definitions datasources:read=datasources|binding.data_source_bindings queries:read=queries projects:read=contracts"),
	}
	registerApplications(rules)
	rules["managePipelineResult"] = operation{class: "tenant", sources: []string{string(SourceSession), string(SourcePAT), string(SourceDelegatedUser)}, selectors: map[string][]string{
		"projects:update": {"projects"}, "environments:update": {"project_environments"}, "pipelines:update": {"pipelines"},
	}}
	return routes, rules
}()

func OperationForRoute(method, path string) string {
	return operationRoutes[method+" "+path]
}

func (source Source) matchesPrincipal(input Input) bool {
	switch source {
	case SourceAPIKey, SourceDelegatedMachine:
		return input.APIKeySlug != "" && input.UserSlug == ""
	case SourceSession, SourcePAT, SourceManagingPAT, SourceQueuedMember, SourceDelegatedUser, SourceDelegatedAccount, SourceDelegatedInstance:
		return input.UserSlug != "" && input.APIKeySlug == ""
	default:
		return false
	}
}

func (op operation) accepts(source Source, permission string, tenant, keyManager bool) bool {
	if tenant != (op.class == "tenant") || len(op.selectors[permission]) == 0 {
		return false
	}
	if source == SourceManagingPAT && slices.Contains(op.sources, string(SourcePAT)) {
		return true
	}
	if slices.Contains(op.sources, "key-management-enabled API key") {
		if source == SourceAPIKey && keyManager {
			return true
		}
		if source == SourceDelegatedMachine && !keyManager {
			return false
		}
	}
	return slices.Contains(op.sources, string(source))
}

func (input Input) keyManagementAllowed(facts model.AuthorizationFacts) bool {
	if input.Source == SourceDelegatedMachine {
		return facts.CanManageAPIKeys && facts.APIKeyRoleSlug != ""
	}
	// The request carries the role used to filter keys or select a child key's role.
	return facts.CanManageAPIKeys && input.APIKeyRoleSlug != "" && input.APIKeyRoleSlug == facts.APIKeyRoleSlug
}

// RecentSessionAuthentication is required to change a profile's MFA settings.
func RecentSessionAuthentication(authenticatedAt time.Time) bool {
	age := time.Since(authenticatedAt)
	return age >= 0 && age <= 5*time.Minute
}

func permitsOperation(input Input, facts model.AuthorizationFacts) bool {
	if !input.validPermission() || !input.Source.matchesPrincipal(input) {
		return false
	}
	if (input.ExpectedOrganizationID != "" && facts.OrganizationID != input.ExpectedOrganizationID) || (input.ExpectedPrincipalID != "" && facts.PrincipalID != input.ExpectedPrincipalID) {
		return false
	}
	if (input.ExpectedProjectID != "" && facts.ProjectID != input.ExpectedProjectID) ||
		(input.ExpectedEnvironmentID != "" && facts.EnvironmentID != input.ExpectedEnvironmentID) ||
		(input.ExpectedAncestorID != "" && !slices.Contains(facts.AncestorIDs, input.ExpectedAncestorID)) {
		return false
	}
	if input.ExpectedTargetID != "" && input.ExpectedTargetID != facts.TargetID {
		return false
	}
	if applicationRules[input.Operation].evidence && input.Resource == model.ResourcePipelineTriggers && input.CheckPurpose != "trigger_history" {
		return false
	}
	if input.Operation == "patchUsersProfile" && input.CheckPurpose == "mfa" &&
		(input.Source != SourceSession || !RecentSessionAuthentication(input.SessionAuthenticatedAt)) {
		return false
	}
	op, ok := operationRules[input.Operation]
	permission := input.Resource.String() + ":" + input.Action.String()
	return ok && op.accepts(input.Source, permission, input.OrgSlug != nil, input.keyManagementAllowed(facts)) && op.permitsSelector(input, permission)
}

func sourceCanUsePermission(ctx context.Context, input Input, permission string, facts model.AuthorizationFacts) (bool, error) {
	// The binding selector changes the meaning of data-source permissions only.
	if !strings.HasPrefix(permission, "datasources:") {
		input.ProjectDataSourceBindings = false
	}
	for id, op := range operationRules {
		if input.Source.delegated() && !DelegatedOperationInScope(ctx, id) {
			continue
		}
		if !op.accepts(input.Source, permission, true, input.keyManagementAllowed(facts)) {
			continue
		}
		if input.Source.delegated() && id == "listPipelineScheduleFires" {
			check := input
			check.Operation = id
			check.CheckPurpose = "schedule_history"
			check.Action, check.Resource = model.Read, model.ResourcePipelineTriggers
			if op.permitsSelector(check, permission) {
				allowed, err := evaluateTenant(ctx, check, facts)
				if err != nil || allowed {
					return allowed, err
				}
			}
			continue
		}
		if (!input.Source.delegated() && input.Target == (model.AuthorizationTarget{})) || op.permitsSelector(input, permission) {
			return true, nil
		}
		// Existing keyed objects may be updated through their PUT upsert mapping.
		if strings.HasPrefix(facts.TargetID, input.Target.Kind+":") {
			update := input
			update.Target.Kind += "_upsert"
			if op.permitsSelector(update, permission) {
				return true, nil
			}
		}
	}
	return false, nil
}
