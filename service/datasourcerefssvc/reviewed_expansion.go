package datasourcerefssvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
)

func (s *service) previewDelegatedRefExpansions(ctx context.Context, tx postgres.DBTX, org, project, env slug.Slug, authored, executable *pipelinespec.Pipeline, confirm bool, protectedConfirmation *slug.Slug) (*ResolvedPipeline, error) {
	pipeline, err := pipelineSlugFromSpec(authored)
	if err != nil {
		return nil, err
	}
	requirements, err := s.pipelineDataSourceRefRequirements(authored)
	if err != nil {
		return nil, err
	}
	groups, err := groupPipelineDataSourceRefRequirements(requirements)
	if err != nil {
		return nil, err
	}
	capabilities := make(map[slug.Slug][]model.DataSourceRefCapability)
	var reviewed []ReviewedRefExpansion
	for _, group := range groups {
		ref, err := s.repo.FindDataSourceRefBySlug(ctx, tx, org, project, pipeline, group.refSlug)
		if xerror.Is(err, ErrDataSourceRefNotFound) {
			// An implicit creation cannot provide the missing binding.
			continue
		}
		if err != nil {
			return nil, err
		}
		next := mergeDataSourceRefCapabilities(ref.RequiredCapabilities, group.requiredCapabilities)
		if sameDataSourceRefCapabilities(ref.RequiredCapabilities, next) {
			continue
		}
		expansion, err := s.reviewRefExpansion(ctx, tx, org, project, pipeline, env, ref, group, next, confirm, protectedConfirmation)
		if err != nil {
			return nil, err
		}
		capabilities[ref.Slug] = next
		reviewed = append(reviewed, expansion)
	}
	resolved, err := s.resolvePipelineDataSourceRefs(ctx, tx, org, project, env, executable, capabilities)
	if err != nil {
		return nil, err
	}
	resolved.ReviewedRefExpansions = reviewed
	return resolved, nil
}

func (s *service) reviewRefExpansion(ctx context.Context, tx postgres.DBTX, org, project, pipeline, env slug.Slug, ref *datasourcerefs.DataSourceRef, group pipelineDataSourceRefRequirementGroup, next []model.DataSourceRefCapability, confirm bool, protectedConfirmation *slug.Slug) (ReviewedRefExpansion, error) {
	if err := checkRefExpansionRead(ctx, org, model.AuthorizationTarget{Kind: "data_source_refs", ProjectSlug: project, ParentSlug: pipeline, Slug: ref.Slug}); err != nil {
		return ReviewedRefExpansion{}, err
	}
	if confirm {
		allowed, err := authorization.CanExpandDeploymentReference(ctx, org, project, pipeline, ref.Slug)
		if err != nil {
			return ReviewedRefExpansion{}, err
		}
		if !allowed {
			return ReviewedRefExpansion{}, errReviewedRefExpansionForbidden
		}
		if err := s.repo.LockReviewedRefBindings(ctx, tx, org, project, pipeline, ref.Slug); err != nil {
			return ReviewedRefExpansion{}, err
		}
	}
	bindings, err := s.repo.ListEnvironmentBindingsForDataSourceRef(ctx, tx, org, project, pipeline, ref.Slug)
	if err != nil {
		return ReviewedRefExpansion{}, err
	}
	for _, binding := range bindings {
		if err := checkRefExpansionBindingRead(ctx, org, project, pipeline, binding.EnvironmentSlug, ref.Slug); err != nil {
			return ReviewedRefExpansion{}, err
		}
		if err := checkRefExpansionRead(ctx, org, model.AuthorizationTarget{Kind: "datasources", Slug: binding.DataSourceSlug}); err != nil {
			return ReviewedRefExpansion{}, err
		}
	}
	protections, err := s.repo.ListProtectedBindingEnvironmentsForDataSourceRef(ctx, tx, org, project, pipeline, ref.Slug)
	if err != nil {
		return ReviewedRefExpansion{}, err
	}
	var protectedEnvironment slug.Slug
	var additionalProtectedEnvironments []slug.Slug
	for _, protection := range protections {
		if err := checkRefExpansionBindingRead(ctx, org, project, pipeline, protection.EnvironmentSlug, ref.Slug); err != nil {
			return ReviewedRefExpansion{}, err
		}
		if !slices.ContainsFunc(bindings, func(binding *datasourcerefs.DataSourceBinding) bool {
			return binding.EnvironmentSlug == protection.EnvironmentSlug
		}) {
			return ReviewedRefExpansion{}, ErrReviewedRefExpansionBindingUnavailable
		}
		if protection.EnvironmentSlug != env {
			additionalProtectedEnvironments = append(additionalProtectedEnvironments, protection.EnvironmentSlug)
			continue
		}
		protectedEnvironment = protection.EnvironmentSlug
		if confirm {
			if err := protectedenv.Confirm(&protection, protectedConfirmation); err != nil {
				return ReviewedRefExpansion{}, err
			}
		}
	}
	slices.Sort(additionalProtectedEnvironments)
	existing := toModelRef(ref)
	if err := s.validateExistingRefRequirements(existing, group.requirements); err != nil {
		return ReviewedRefExpansion{}, err
	}
	if err := s.validateExpansionBindings(pipeline, existing, next, firstNewCapabilityRequirement(ref.RequiredCapabilities, group.requirements), bindings); err != nil {
		return ReviewedRefExpansion{}, err
	}
	raw, err := json.Marshal(struct {
		Ref      *datasourcerefs.DataSourceRef
		Bindings []*datasourcerefs.DataSourceBinding
	}{ref, bindings})
	if err != nil {
		return ReviewedRefExpansion{}, err
	}
	expansion := ReviewedRefExpansion{
		Slug: ref.Slug, CurrentCapabilities: ref.RequiredCapabilities, Capabilities: next, AffectedBindings: len(bindings),
		Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), ProtectedEnvironment: protectedEnvironment,
		AdditionalProtectedEnvironments: additionalProtectedEnvironments, previous: existing,
	}
	if confirm {
		expansion.lockedIn = tx
	}
	return expansion, nil
}

var errReviewedRefExpansionForbidden = xerror.New(xerror.KindForbidden, "DATA_SOURCE_REF_EXPANSION_FORBIDDEN", "Permission to update the selected data source reference is required.")

var ErrReviewedRefExpansionProtected = xerror.New(xerror.KindInvalidInput, "DATA_SOURCE_REF_EXPANSION_REQUIRES_CONFIRMATION", "Confirm the exact additional protected environments in the reviewed reference expansions.")

var ErrReviewedRefExpansionBindingUnavailable = xerror.New(xerror.KindInvalidInput, "DATA_SOURCE_REF_EXPANSION_BINDING_UNAVAILABLE", "Restore or replace unavailable protected bindings before reviewing the reference expansion.")

func checkRefExpansionBindingRead(ctx context.Context, org, project, pipeline, env, ref slug.Slug) error {
	if err := authorization.CheckPipelineInputRead(ctx, org, authorization.Input{
		Resource: model.ResourceEnvironments, CheckPurpose: "ref_expansion",
		Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: env},
	}); err != nil {
		return err
	}
	return checkRefExpansionRead(ctx, org, model.AuthorizationTarget{
		Kind: "data_source_bindings", ProjectSlug: project, ParentSlug: pipeline, EnvironmentSlug: env, Slug: ref,
	})
}

func checkRefExpansionRead(ctx context.Context, org slug.Slug, target model.AuthorizationTarget) error {
	return authorization.CheckPipelineInputRead(ctx, org, authorization.Input{
		Resource: model.ResourceDataSources, Target: target, CheckPurpose: "ref_expansion",
		ProjectDataSourceBindings: target.Kind != "datasources",
	})
}

// ApplyReviewedRefExpansions applies only the expansions reviewed under the locks held by the deployment transaction.
func (s *service) ApplyReviewedRefExpansions(ctx context.Context, org, project, pipeline slug.Slug, updates []ReviewedRefExpansion, actor model.EventActor) (*PipelineDataSourceRefSyncResult, error) {
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (*PipelineDataSourceRefSyncResult, error) {
		result := &PipelineDataSourceRefSyncResult{Items: make([]PipelineDataSourceRefSyncItem, 0, len(updates))}
		for _, update := range updates {
			if update.lockedIn != tx {
				return nil, errReviewedRefExpansionForbidden
			}
			item, err := s.saveExpandedRef(ctx, tx, org, project, pipeline, update.previous, update.Capabilities, actor)
			if err != nil {
				return nil, err
			}
			result.Items = append(result.Items, item)
		}
		return result, nil
	})
}
