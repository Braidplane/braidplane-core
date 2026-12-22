package notificationsvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// Simulate the three single-row queries outside the notification repository.
type validationPinDB struct {
	postgres.DBTX
	t                 *testing.T
	observed          time.Time
	missingCredential bool
	bindingErr        error
}

type validationPinRow func(...any) error

func (r validationPinRow) Scan(fields ...any) error { return r(fields...) }

func (db validationPinDB) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	return validationPinRow(func(fields ...any) error {
		switch len(args) {
		case 4:
			require.Contains(db.t, query, "FindPipelineValidationResultBySlug")
			require.Equal(db.t, []any{slug.Slug("org"), slug.Slug("project"), slug.Slug("dev"), "result"}, args)
			*fields[5].(*string) = "pipeline"
			*fields[6].(*string) = "revalidate"
			*fields[11].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: db.observed, Valid: true}
		case 2:
			require.Contains(db.t, query, "FindNotificationConnectionCredential")
			require.Equal(db.t, []any{slug.Slug("org"), slug.Slug("ops")}, args)
			if db.missingCredential {
				return pgx.ErrNoRows
			}
			*fields[2].(*slug.Slug) = "credential"
			*fields[3].(*string) = "oauth2_grant"
			*fields[5].(*string) = "active"
			*fields[12].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: db.observed, Valid: true}
			*fields[14].(*string) = "slack"
		default:
			require.Contains(db.t, query, "FindQueuedDelegatedAuthorization")
			require.Equal(db.t, []any{int64(42)}, args)
			if db.bindingErr != nil {
				return db.bindingErr
			}
			return pgx.ErrNoRows
		}
		return nil
	})
}

func pinnedValidationDelivery() jobs.NotificationDeliveryArgs {
	return jobs.NotificationDeliveryArgs{
		Delegated: true, OrganizationSlug: "org", RecordSlug: "notice", DestinationSlug: "alerts", AlertPolicySlug: "failures",
		ValidationSlack: &jobs.ValidationSlackDelivery{CredentialRevision: "revision", ValidationAlertDelivery: jobs.ValidationAlertDelivery{
			ProjectSlug: "project", EnvironmentSlug: "dev", PipelineSlug: "pipeline", ValidationSlug: "result", ObservedAt: time.Unix(100, 0).UTC(),
			PolicyRevision: 1, ObservationDigest: "observation", DestinationDigest: "destination",
		}},
	}
}

func TestValidationSlackRechecksRetainedPins(t *testing.T) {
	args := pinnedValidationDelivery()
	source := args.ValidationSlack
	db := validationPinDB{t: t, observed: source.ObservedAt}
	work := &repo.DeliveryWork{
		DestinationType: model.AlertDestinationTypeSlack, NotificationType: model.NotificationTypePipelineContractFailure,
		SourceEntityType: model.EventEntityTypePipeline, SourceAction: model.EventActionValidate,
		SourceRefs: []byte(`{"project_slug":"project","environment_slug":"dev","pipeline_slug":"pipeline","validation_result_slug":"result"}`), SafeMetadata: []byte(`{}`),
	}
	dest := &repo.AlertDestination{OrgSlug: "org", Slug: "alerts", Enabled: true, Type: model.AlertDestinationTypeSlack, NonSecretConfig: []byte(`{"connection_slug":"ops"}`)}
	policy := &repo.AlertPolicy{Enabled: true, DestinationSlugs: []slug.Slug{"alerts"}, UpdatedAt: db.observed}
	var err error
	source.DestinationDigest, err = alertTestDestinationHash(dest)
	require.NoError(t, err)
	source.PolicyRevision = policy.UpdatedAt.UnixNano()
	source.ObservationDigest = validationObservationDigest(work.SourceRefs, work.SafeMetadata)
	source.CredentialRevision = credentialssvc.AuditCredentialVersion("credential", db.observed)
	var workErr, destErr, policyErr error
	svc := &service{repo: &fakeNotificationsRepo{
		findDeliveryWorkFn: func(_ context.Context, _ postgres.DBTX, p repo.FindDeliveryWorkParams) (*repo.DeliveryWork, error) {
			require.Equal(db.t, repo.FindDeliveryWorkParams{OrgSlug: "org", RecordSlug: "notice", DestinationSlug: "alerts", AlertPolicySlug: "failures"}, p)
			return work, workErr
		},
		findAlertDestinationBySlugFn: func(_ context.Context, _ postgres.DBTX, org, id slug.Slug) (*repo.AlertDestination, error) {
			require.Equal(db.t, args.OrganizationSlug, org)
			require.Equal(db.t, args.DestinationSlug, id)
			return dest, destErr
		},
		findAlertPolicyBySlugFn: func(_ context.Context, _ postgres.DBTX, org, id slug.Slug) (*repo.AlertPolicy, error) {
			require.Equal(db.t, args.OrganizationSlug, org)
			require.Equal(db.t, args.AlertPolicySlug, id)
			return policy, policyErr
		},
	}}
	loaded, err := svc.loadValidationSlackWork(t.Context(), db, args)
	require.NoError(t, err)
	require.Same(t, work, loaded.work)
	require.Equal(t, slug.Slug("ops"), loaded.connection)
	require.Equal(t, credentialssvc.RuntimeCredentialVersion("credential", db.observed), loaded.credentialVersion)

	lost := authorization.ErrQueuedAuthorityLost
	failure := errUnexpectedNotificationsRepoCall
	for _, tc := range []struct {
		name   string
		change func()
		want   error
	}{
		{"observation time", func() { source.ObservedAt = source.ObservedAt.Add(time.Second) }, lost},
		{"missing work", func() { workErr = repo.ErrDeliveryNotFound }, lost},
		{"work lookup", func() { workErr = failure }, failure},
		{"changed metadata", func() { work.SafeMetadata = []byte(`{"summary":"changed"}`) }, lost},
		{"invalid references", func() {
			work.SourceRefs = []byte(`[]`)
			source.ObservationDigest = validationObservationDigest(work.SourceRefs, work.SafeMetadata)
		}, xerror.Unexpected()},
		{"different validation", func() {
			work.SourceRefs = []byte(`{"project_slug":"project","environment_slug":"dev","pipeline_slug":"pipeline","validation_result_slug":"other"}`)
			source.ObservationDigest = validationObservationDigest(work.SourceRefs, work.SafeMetadata)
		}, lost},
		{"missing destination", func() { destErr = ErrDestinationNotFound }, lost},
		{"destination lookup", func() { destErr = failure }, failure},
		{"missing policy", func() { policyErr = ErrAlertPolicyNotFound }, lost},
		{"policy lookup", func() { policyErr = failure }, failure},
		{"corrupt destination", func() { dest.NonSecretConfig = []byte("{") }, xerror.Unexpected()},
		{"renamed destination", func() { dest.Name = "changed" }, lost},
		{"policy revision", func() { policy.UpdatedAt = policy.UpdatedAt.Add(time.Nanosecond) }, lost},
		{"unbound destination", func() { policy.DestinationSlugs = nil }, lost},
		{"removed credential", func() { db.missingCredential = true }, lost},
		{"rotated credential", func() { source.CredentialRevision = "old" }, lost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalWork, originalDest, originalPolicy, originalSource := *work, *dest, *policy, *source
			defer func() {
				*work, *dest, *policy, *source = originalWork, originalDest, originalPolicy, originalSource
				workErr, destErr, policyErr = nil, nil, nil
				db.missingCredential = false
			}()
			db.t = t
			tc.change()
			rejected, err := svc.loadValidationSlackWork(t.Context(), db, args)
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, rejected)
		})
	}
}

func TestValidationDeliveryRequiresBoundJob(t *testing.T) {
	ctx := t.Context()
	svc := &service{clk: testutil.FakeClock{NowFn: func() time.Time { return time.Unix(100, 0) }}, txm: testutil.FakeTransactionManager{Tx: validationPinDB{t: t}}}
	args := pinnedValidationDelivery()
	denied := authorization.ErrQueuedDelegationDenied
	require.ErrorIs(t, svc.ProcessQueuedDelivery(ctx, 42, args), authorization.ErrQueuedAuthorityLost)
	svc.connectionProviders = ConnectionProviders{model.AlertDestinationTypeSlack: pinnedAlertSender{}}
	require.ErrorIs(t, svc.ProcessQueuedDelivery(ctx, 42, args), denied)
	malformed := &service{}
	args.Test = true
	require.ErrorIs(t, malformed.ProcessQueuedDelivery(ctx, 42, args), denied)
	args.Test = false
	args.ValidationSlack.CredentialRevision = ""
	require.ErrorIs(t, malformed.ProcessQueuedDelivery(ctx, 42, args), denied)
	require.ErrorIs(t, svc.ProcessQueuedDelivery(ctx, 42, jobs.NotificationDeliveryArgs{}), ErrInvalidInput)
	email := jobs.EmailSendArgs{
		Delegated: true, OrganizationSlug: "org", Type: jobs.EmailTypeNotification, AlertDeliveryAttemptSlug: "attempt",
		ValidationEmail: &jobs.ValidationEmailDelivery{
			ValidationAlertDelivery: args.ValidationSlack.ValidationAlertDelivery,
			RecordSlug:              "notice", AlertPolicySlug: "failures", DestinationSlug: "alerts",
		},
	}
	require.ErrorIs(t, svc.ProcessQueuedValidationEmail(ctx, 42, email, nil), denied)
	email.ValidationEmail.RecipientIndex = -1
	require.ErrorIs(t, malformed.ProcessQueuedValidationEmail(ctx, 42, email, nil), denied)
	require.NoError(t, svc.ProcessQueuedValidationEmail(ctx, 42, jobs.EmailSendArgs{}, nil))
	svc.txm = testutil.FakeTransactionManager{Tx: validationPinDB{t: t, bindingErr: errUnexpectedNotificationsRepoCall}}
	require.ErrorIs(t, svc.ProcessQueuedDelivery(ctx, 42, jobs.NotificationDeliveryArgs{}), errUnexpectedNotificationsRepoCall)
	require.ErrorIs(t, svc.DeliverDelegatedAlertTest(ctx, 42, jobs.AlertTestArgs{}, nil), denied)
}

func validationQueueCandidate() jobs.NotificationCandidateArgs {
	actor := model.UserEventActor("operator")
	return jobs.NotificationCandidateArgs{
		Delegated: true, DelegatedActor: &actor, AllowSlack: true, OrganizationSlug: "org", ObservationSlug: "notice",
		Candidate: model.NotificationCandidate{
			OrgSlug: "org", RecordSlug: testSlugPtr("notice"), DedupeFingerprint: "notice", ProjectSlug: testSlugPtr("project"), EnvironmentSlug: testSlugPtr("dev"),
			NotificationType: model.NotificationTypePipelineContractFailure, Severity: model.NotificationSeverityInfo, SourceEntityType: model.EventEntityTypePipeline, SourceAction: model.EventActionValidate,
			SourceRefs: map[string]string{"project_slug": "project", "environment_slug": "dev", "pipeline_slug": "pipeline", "validation_result_slug": "result"},
		},
	}
}

func TestValidationCandidateScopeMustMatchObservation(t *testing.T) {
	input, reads, err := ValidationCandidateAuthorization(validationQueueCandidate())
	require.NoError(t, err)
	require.Equal(t, authorization.OperationPublishValidationNotification, input.Operation)
	require.Equal(t, slug.Slug("operator"), input.UserSlug)
	require.Equal(t, model.AuthorizationTarget{Kind: "deployment_targets", ProjectSlug: "project", EnvironmentSlug: "dev", Slug: "pipeline"}, input.Target)
	require.Len(t, reads, 3)
	for name, change := range map[string]func(*jobs.NotificationCandidateArgs){
		"tenant":                            func(a *jobs.NotificationCandidateArgs) { a.OrganizationSlug = "other" },
		"environment":                       func(a *jobs.NotificationCandidateArgs) { a.Candidate.SourceRefs["environment_slug"] = "other" },
		"runtime event":                     func(a *jobs.NotificationCandidateArgs) { a.Candidate.SourceRefs["run_slug"] = "run" },
		"observation":                       func(a *jobs.NotificationCandidateArgs) { a.ObservationSlug = "other" },
		"actor":                             func(a *jobs.NotificationCandidateArgs) { a.DelegatedActor = nil },
		"external route without delegation": func(a *jobs.NotificationCandidateArgs) { a.Delegated = false; a.DelegatedActor = nil },
	} {
		t.Run(name, func(t *testing.T) {
			args := validationQueueCandidate()
			change(&args)
			require.ErrorIs(t, (&service{}).ProcessQueuedCandidate(t.Context(), 42, args), authorization.ErrQueuedDelegationDenied)
		})
	}
}

func TestValidationTargetAdmissionRequiresParent(t *testing.T) {
	args := validationQueueCandidate()
	svc := &service{}
	ctx := t.Context()
	require.NoError(t, svc.enqueueValidationDeliveries(ctx, nil, args, "notice"))
	svc.connectionProviders = ConnectionProviders{model.AlertDestinationTypeSlack: pinnedAlertSender{}}
	var lookupErr error
	svc.repo = &fakeNotificationsRepo{listDeliveryTargetsForRecordFn: func(_ context.Context, _ postgres.DBTX, org, record slug.Slug) ([]repo.DeliveryTarget, error) {
		require.Equal(t, args.OrganizationSlug, org)
		require.Equal(t, args.ObservationSlug, record)
		return []repo.DeliveryTarget{{DestinationType: model.AlertDestinationTypeSlack, DestinationSlug: "alerts", AlertPolicySlug: "failures"}}, lookupErr
	}}
	require.ErrorIs(t, svc.enqueueValidationDeliveries(ctx, nil, args, "notice"), authorization.ErrQueuedDelegationDenied)
	lookupErr = errUnexpectedNotificationsRepoCall
	require.ErrorIs(t, svc.enqueueValidationDeliveries(ctx, nil, args, "notice"), lookupErr)
}
