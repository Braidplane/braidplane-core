package pipelinetriggersvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

type artifactAdmissionDB struct {
	postgres.DBTX
	rows []pgx.Row
}

func (d *artifactAdmissionDB) QueryRow(context.Context, string, ...any) pgx.Row {
	row := d.rows[0]
	d.rows = d.rows[1:]
	return row
}

type artifactAdmissionRow func(...any) error

func (r artifactAdmissionRow) Scan(dest ...any) error { return r(dest...) }

func TestArtifactAdmissionUnavailablePlans(t *testing.T) {
	t.Parallel()
	config := artifactAdmissionConfig()
	policy := model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: ptrString("pinned")}
	validate := func(db postgres.DBTX, actor model.EventActor) error {
		return validateArtifactCompletionEndpoints(t.Context(), db, "org", "project", "dev", "child", config, policy, actor)
	}
	require.ErrorIs(t, validate(nil, model.SystemEventActor()), ErrInvalidPipelineTriggerInput)
	for _, tc := range []struct {
		name    string
		err     error
		invalid bool
	}{
		{"absent", pgx.ErrNoRows, true},
		{"invalid materialization", nil, true},
		{"lookup failed", xerror.New(xerror.KindUnavailable, "TEST_PLANS_UNAVAILABLE", "plans unavailable"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &artifactAdmissionDB{rows: []pgx.Row{artifactAdmissionRow(func(...any) error { return tc.err })}}
			err := validate(db, model.UserEventActor("author"))
			if tc.invalid {
				require.ErrorIs(t, err, ErrInvalidPipelineTriggerInput)
			} else {
				require.ErrorIs(t, err, tc.err)
				require.NotErrorIs(t, err, ErrInvalidPipelineTriggerInput)
			}
			require.Empty(t, db.rows)
		})
	}
	plan := &deploymentplan.Plan{Pipeline: &pipelinespec.Pipeline{}}
	require.Empty(t, artifactEndpoint(plan, "send", "sink"))
	_, err := ftpArtifactEndpointOperation(plan, deploymentplan.Target{Step: "send", Role: "sink"})
	require.Error(t, err)
}

func TestArtifactAdmissionStorageQualification(t *testing.T) {
	t.Parallel()
	target := deploymentplan.Target{DataSource: "ftp", BindingRevision: fixedTestTime().Format(time.RFC3339Nano), ConfigDigest: "config"}
	binding := artifactAdmissionRow(func(dest ...any) error {
		*dest[2].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: fixedTestTime(), Valid: true}
		*dest[3].(*slug.Slug) = "ftp"
		return nil
	})
	storage := func(directory string) pgx.Row {
		return artifactAdmissionRow(func(dest ...any) error {
			*dest[2].(*pgtype.Text) = pgtype.Text{String: "config", Valid: true}
			*dest[3].(*pgtype.Text) = pgtype.Text{String: "synthetic", Valid: true}
			*dest[4].(*pgtype.Text) = pgtype.Text{String: directory, Valid: true}
			return nil
		})
	}
	missing := artifactAdmissionRow(func(...any) error { return pgx.ErrNoRows })
	failure := xerror.New(xerror.KindUnavailable, "TEST_STORAGE_UNAVAILABLE", "storage unavailable")
	unavailable := artifactAdmissionRow(func(...any) error { return failure })
	refused := ErrInvalidPipelineTriggerInput
	for _, tc := range []struct {
		name string
		rows []pgx.Row
		want error
	}{
		{"producer unbound", []pgx.Row{missing}, refused},
		{"binding failure", []pgx.Row{unavailable}, failure},
		{"qualification missing", []pgx.Row{binding, missing}, refused},
		{"qualification failure", []pgx.Row{binding, unavailable}, failure},
		{"consumer unbound", []pgx.Row{binding, storage("out"), missing}, refused},
		{"different directories", []pgx.Row{binding, storage("out"), binding, storage("other")}, refused},
		{"same storage", []pgx.Row{binding, storage("out"), binding, storage("out")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &artifactAdmissionDB{rows: tc.rows}
			err := validateFTPArtifactStoragePair(t.Context(), db, "org", "project", "dev", "producer", "child", target, target, refused)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, db.rows)
		})
	}
}

func TestArtifactAdmissionRequiresActiveHandoffAndUniqueSink(t *testing.T) {
	t.Parallel()
	config := artifactAdmissionConfig()
	repo := &fakeTriggerRepository{pipelineExists: true, edges: []pipelinetriggers.CompletionEdge{{Enabled: true, TriggerSlug: "other", PipelineSlug: "consumer", Config: *config}}}
	svc := &service{repo: repo, completionTriggersEnabled: true, txm: testutil.FakeTransactionManager{}}
	failure := xerror.New(xerror.KindUnavailable, "TEST_HANDOFF_LOOKUP_UNAVAILABLE", "handoff lookup unavailable")
	for _, tc := range []struct {
		name   string
		active bool
		err    error
		want   string
	}{
		{"disabled", false, nil, "artifact handoff is not enabled"},
		{"unavailable", false, failure, failure.Error()},
		{"duplicate", true, nil, "already has an enabled artifact completion trigger"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &artifactAdmissionDB{rows: []pgx.Row{artifactAdmissionRow(func(dest ...any) error { *dest[0].(*bool) = tc.active; return tc.err })}}
			err := svc.validateCompletionTarget(t.Context(), db, "org", "project", "dev", "daily", "child", true, config)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, db.rows)
		})
	}
	in := validScheduleTriggerInput()
	in.Type = model.PipelineTriggerTypeCompletion
	in.ScheduleConfig = nil
	in.CompletionConfig = config
	_, err := svc.CreatePipelineTrigger(t.Context(), "org", "project", "dev", in, model.SystemEventActor())
	require.ErrorContains(t, err, "artifact handoffs require")
	require.False(t, repo.createCalled)
}

func TestArtifactAdmissionRetainedPinUnavailable(t *testing.T) {
	t.Parallel()
	target := authorization.StandingTriggerTarget{Org: "org", Project: "project", Environment: "dev", Pipeline: "child"}
	for _, lookup := range []error{pgx.ErrNoRows, xerror.New(xerror.KindUnavailable, "TEST_RESOLUTION_UNAVAILABLE", "resolution unavailable"), nil} {
		db := &artifactAdmissionDB{rows: []pgx.Row{artifactAdmissionRow(func(...any) error { return lookup })}}
		err := validateRetainedCompletionPin(t.Context(), db, target, "pinned")
		if lookup == nil || xerror.Is(lookup, pgx.ErrNoRows) {
			require.ErrorIs(t, err, ErrDelegatedTriggerActivation)
		} else {
			require.ErrorIs(t, err, lookup)
		}
		require.Empty(t, db.rows)
	}
}
