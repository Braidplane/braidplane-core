package notificationsvc

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func TestAlertWriteContractsRequireScope(t *testing.T) {
	candidate := validationQueueCandidate().Candidate
	require.NoError(t, ValidateCandidate(candidate))
	candidate.LifecycleState = model.NotificationLifecycleStateAcknowledged
	require.ErrorIs(t, ValidateCandidate(candidate), ErrInvalidInput)
	candidate.LifecycleState = model.NotificationLifecycleStateOpen
	candidate.OrgSlug = ""
	for name, err := range map[string]error{
		"create destination":  validateCreateAlertDestinationInput(CreateAlertDestinationParams{Name: "Ops", Type: model.AlertDestinationTypeEmail, NonSecretConfig: map[string]any{"recipients": []string{"ops@example.com"}}}),
		"update destination":  validateUpdateAlertDestinationInput(UpdateAlertDestinationParams{OrgSlug: "org", Name: "Ops", Type: model.AlertDestinationTypeSlack, NonSecretConfig: map[string]any{"connection_slug": "ops"}}),
		"test destination":    validateTestAlertDestinationInput(TestAlertDestinationParams{OrgSlug: "org"}),
		"create policy":       validateCreateAlertPolicyInput(CreateAlertPolicyParams{Name: "Failures", Scope: model.AlertPolicyScopeOrganization, NotificationType: &candidate.NotificationType, DestinationSlugs: []slug.Slug{"alerts"}}),
		"update policy":       validateUpdateAlertPolicyInput(UpdateAlertPolicyParams{OrgSlug: "org", Name: "Failures", Scope: model.AlertPolicyScopeOrganization, NotificationType: &candidate.NotificationType, DestinationSlugs: []slug.Slug{"alerts"}}),
		"record":              validateUpsertRecordInput(UpsertRecordParams{OrgSlug: "org", NotificationType: candidate.NotificationType, Severity: candidate.Severity, DedupeFingerprint: "notice", SourceEntityType: candidate.SourceEntityType, SourceAction: candidate.SourceAction}),
		"candidate":           ValidateCandidate(candidate),
		"missing tenant":      validateNotificationLifecycleActionInput("", "notice"),
		"missing record":      validateNotificationLifecycleActionInput("org", ""),
		"unsupported scope":   validateAlertPolicyScopeFields(model.AlertPolicyScopeUnknown, nil, nil),
		"unsupported route":   validateAlertDestinationConfig(model.AlertDestinationTypeUnknown, nil),
		"non JSON recipients": validateAlertDestinationConfig(model.AlertDestinationTypeEmail, map[string]any{"recipients": make(chan string)}),
		"invalid connection":  validateUpdateAlertDestinationInput(UpdateAlertDestinationParams{OrgSlug: "org", Slug: "alerts", Name: "Ops", Type: model.AlertDestinationTypeSlack, NonSecretConfig: map[string]any{"connection_slug": "bad slug"}}),
	} {
		t.Run(name, func(t *testing.T) { require.ErrorIs(t, err, ErrInvalidInput) })
	}
}

func TestAlertWriteContractsPolicySelectors(t *testing.T) {
	kind := model.EventEntityTypePipeline
	base := UpdateAlertPolicyParams{OrgSlug: "org", Slug: "failures", Name: "Failures", Scope: model.AlertPolicyScopeOrganization, SourceKind: &kind, DestinationSlugs: []slug.Slug{"alerts"}}
	require.NoError(t, validateUpdateAlertPolicyInput(base))
	for name, change := range map[string]func(*UpdateAlertPolicyParams){
		"missing selector":    func(p *UpdateAlertPolicyParams) { p.SourceKind = nil },
		"missing project":     func(p *UpdateAlertPolicyParams) { p.Scope = model.AlertPolicyScopeProject },
		"duplicate binding":   func(p *UpdateAlertPolicyParams) { p.DestinationSlugs = []slug.Slug{"alerts", "alerts"} },
		"oversized reference": func(p *UpdateAlertPolicyParams) { p.SourceRef = testSlugPtr(slug.Slug(strings.Repeat("a", 101))) },
	} {
		t.Run(name, func(t *testing.T) {
			p := base
			change(&p)
			require.ErrorIs(t, validateUpdateAlertPolicyInput(p), ErrInvalidInput)
		})
	}
	blank := slug.Slug("  ")
	base.SourceRef = &blank
	require.Nil(t, normalizeUpdateAlertPolicyParams(base).SourceRef)
	require.NoError(t, validateUpdateAlertPolicyInput(base))
	require.ErrorIs(t, validateAlertPolicySourceSelectors(&kind, nil, &blank), ErrInvalidInput)
}
