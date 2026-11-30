// Package inventorysvc reads the metadata exposed through instance inventory.
package inventorysvc

import (
	"context"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/validate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type Service struct {
	txm postgres.TransactionManager
}

func New(txm postgres.TransactionManager) *Service {
	return &Service{txm: txm}
}

type Page[T any] struct {
	Items      []T
	NextCursor *string
}

func (s *Service) Users(ctx context.Context, limit int32, after, user slug.Slug, email *string) (Page[dbgen.ListInventoryUsersRow], error) {
	params := dbgen.ListInventoryUsersParams{AfterSlug: after.String(), FilterSlug: user.String()}
	if email != nil {
		if err := validate.Default().Var(*email, "required,email,max=255"); err != nil {
			return Page[dbgen.ListInventoryUsersRow]{}, xerror.ValidationFailed().Detail("email must be a full email address")
		}
		if user != "" {
			return Page[dbgen.ListInventoryUsersRow]{}, xerror.ValidationFailed().Detail("select either slug or email")
		}
		params.ExactEmail = *email
	}
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryUsersRow, error) {
		params.PageLimit = pageLimit
		return q.ListInventoryUsers(ctx, params)
	}, func(row dbgen.ListInventoryUsersRow) string { return row.Slug.String() })
}

func (s *Service) Organizations(ctx context.Context, limit int32, after slug.Slug) (Page[dbgen.ListInventoryOrganizationsRow], error) {
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryOrganizationsRow, error) {
		return q.ListInventoryOrganizations(ctx, dbgen.ListInventoryOrganizationsParams{AfterSlug: after.String(), PageLimit: pageLimit})
	}, func(row dbgen.ListInventoryOrganizationsRow) string { return row.Slug.String() })
}

func (s *Service) Projects(ctx context.Context, org slug.Slug, limit int32, after slug.Slug) (Page[dbgen.ListInventoryProjectsRow], error) {
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryProjectsRow, error) {
		return q.ListInventoryProjects(ctx, dbgen.ListInventoryProjectsParams{OrgSlug: org, AfterSlug: after.String(), PageLimit: pageLimit})
	}, func(row dbgen.ListInventoryProjectsRow) string { return row.Slug.String() })
}

func (s *Service) DataSources(ctx context.Context, org slug.Slug, limit int32, after slug.Slug) (Page[dbgen.ListInventoryDataSourcesRow], error) {
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryDataSourcesRow, error) {
		return q.ListInventoryDataSources(ctx, dbgen.ListInventoryDataSourcesParams{OrgSlug: org, AfterSlug: after.String(), PageLimit: pageLimit})
	}, func(row dbgen.ListInventoryDataSourcesRow) string { return row.Slug.String() })
}

func (s *Service) Pipelines(ctx context.Context, org slug.Slug, limit int32, afterProject, afterPipeline slug.Slug) (Page[dbgen.ListInventoryPipelinesRow], error) {
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryPipelinesRow, error) {
		return q.ListInventoryPipelines(ctx, dbgen.ListInventoryPipelinesParams{
			OrgSlug: org, AfterProject: afterProject.String(), AfterSlug: afterPipeline.String(), PageLimit: pageLimit,
		})
	}, func(row dbgen.ListInventoryPipelinesRow) string {
		return row.ProjectSlug.String() + ":" + row.Slug.String()
	})
}

func (s *Service) Deployments(ctx context.Context, org slug.Slug, limit int32, afterProject, afterEnvironment, afterPipeline slug.Slug) (Page[dbgen.ListInventoryDeploymentsRow], error) {
	return readPage(ctx, s, limit, func(ctx context.Context, q *dbgen.Queries, pageLimit int32) ([]dbgen.ListInventoryDeploymentsRow, error) {
		return q.ListInventoryDeployments(ctx, dbgen.ListInventoryDeploymentsParams{
			OrgSlug: org, AfterProject: afterProject.String(), AfterEnvironment: afterEnvironment.String(),
			AfterPipeline: afterPipeline.String(), PageLimit: pageLimit,
		})
	}, func(row dbgen.ListInventoryDeploymentsRow) string {
		return strings.Join([]string{row.ProjectSlug.String(), row.EnvironmentSlug.String(), row.PipelineSlug}, ":")
	})
}

func readPage[T any](ctx context.Context, s *Service, limit int32, read func(context.Context, *dbgen.Queries, int32) ([]T, error), cursor func(T) string) (Page[T], error) {
	if limit < 1 || limit > 100 {
		return Page[T]{}, xerror.ValidationFailed().Detail("limit must be between 1 and 100")
	}
	items, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) ([]T, error) {
		return read(ctx, dbgen.New(db), limit+1)
	})
	if err != nil {
		var typed *xerror.Error
		if !xerror.As(err, &typed) {
			return Page[T]{}, xerror.Unexpected().With(err)
		}
		return Page[T]{}, xerror.Wrapf("read inventory page: %w", err)
	}
	page := Page[T]{Items: items}
	if len(items) > int(limit) {
		page.Items = items[:limit]
		page.NextCursor = new(cursor(page.Items[len(page.Items)-1]))
	}
	return page, nil
}
