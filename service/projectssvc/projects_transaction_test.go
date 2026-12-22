package projectssvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/environments"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestProjectTransactionRequiresAudit(t *testing.T) {
	actor := model.UserEventActor("operator")
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "audit unavailable")
	events := &recoveryEvents{err: fault}
	project := &projects.Project{Slug: "project", Name: "Project"}
	repo := &fakeProjectsRepo{
		createFn: func(context.Context, postgres.DBTX, *projects.CreateParams) (*projects.Project, error) {
			return project, nil
		},
		updateFn: func(context.Context, postgres.DBTX, *projects.UpdateParams) error { return nil },
		findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
			return project, nil
		},
	}
	svc := &service{txm: fakeSetupTXM{}, projectsRepo: repo, eventProducer: events}
	created, err := svc.CreateProject(t.Context(), "acme", model.NewProject{Name: "Project", Slug: "project"}, actor)
	require.ErrorIs(t, err, fault)
	require.Nil(t, created)
	updated, err := svc.UpdateProject(t.Context(), "acme", "project", model.UpdateProject{Name: "Project"}, actor)
	require.ErrorIs(t, err, fault)
	require.Nil(t, updated)
	require.ErrorIs(t, svc.recordProjectEvent(t.Context(), nil, "acme", actor, "project", model.EventAction(0)), xerror.InvalidInput(xerror.Event))
	require.Equal(t, []model.EventAction{model.EventActionCreate, model.EventActionUpdate}, events.actions)
}

func TestProjectTransactionStopsBeforeAuditOnReadFailure(t *testing.T) {
	actor := model.UserEventActor("operator")
	events := &recoveryEvents{}
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "read unavailable")
	repo := &fakeProjectsRepo{
		createFn: func(context.Context, postgres.DBTX, *projects.CreateParams) (*projects.Project, error) {
			return &projects.Project{Slug: "project"}, nil
		},
		updateFn: func(context.Context, postgres.DBTX, *projects.UpdateParams) error { return nil },
		findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
			return nil, fault
		},
	}
	env := &fakeDefaultProjectEnvironmentRepo{findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*environments.Environment, error) {
		return nil, fault
	}}
	svc := New(fakeSetupTXM{}, repo, nil, env, nil, nil, nil, nil, events)
	_, err := svc.UpdateProject(t.Context(), "acme", "project", model.UpdateProject{Name: "Project"}, actor)
	require.ErrorIs(t, err, fault)
	request := model.NewProject{Name: "Project", Slug: "invalid slug"}
	_, err = svc.CreateProject(t.Context(), "acme", request, actor)
	require.ErrorIs(t, err, ErrInvalidProjectSlug)
	request.Slug = "project"
	_, err = svc.CreateProject(t.Context(), "acme", request, actor)
	require.ErrorIs(t, err, fault)
	env.findBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*environments.Environment, error) {
		return &environments.Environment{}, nil
	}
	var enableErr error = fault
	env.enableFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, *environments.EnableProjectParams) (*environments.ProjectEnvironment, error) {
		return nil, enableErr
	}
	_, err = svc.CreateProject(t.Context(), "acme", request, actor)
	require.ErrorIs(t, err, fault)
	require.Empty(t, events.actions)
	enableErr = environments.ErrProjectEnvironmentNotFound
	created, err := svc.CreateProject(t.Context(), "acme", request, actor)
	require.NoError(t, err)
	require.Equal(t, request.Slug, created.Slug)
	require.Equal(t, []model.EventAction{model.EventActionCreate}, events.actions)
}

func TestProjectTransactionListCursorUsesSelectedBoundary(t *testing.T) {
	first := &projects.Project{Slug: "orders", Name: "Orders", UpdatedAt: time.Unix(100, 123).UTC()}
	repo := &fakeProjectsRepo{listByOrgFn: func(context.Context, postgres.DBTX, slug.Slug, model.ListRequest) ([]*projects.Project, error) {
		return []*projects.Project{first, {Slug: "stock", Name: "Stock", UpdatedAt: first.UpdatedAt.Add(time.Hour)}}, nil
	}}
	for sortBy, value := range map[string]string{model.ListSortName: first.Name, model.ListSortUpdatedAt: first.UpdatedAt.Format(time.RFC3339Nano)} {
		page, err := newTestService(repo, fakeSetupEvents{}).ListProjects(t.Context(), "acme", model.ListRequest{Limit: 1, Order: "asc", SortBy: sortBy})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.Equal(t, model.EncodeCursor(value, "orders"), page.NextCursor)
	}
}

type recoveryEvents struct {
	fakeSetupEvents
	actions []model.EventAction
	err     error
}

func (e *recoveryEvents) EnqueueRequired(_ context.Context, _ postgres.DBTX, _ slug.Slug, _ model.EventActor, event eventrecorder.Event) (workerproducer.EventRecordJob, error) {
	e.actions = append(e.actions, event.(projectEvent).action)
	return workerproducer.EventRecordJob{}, e.err
}
