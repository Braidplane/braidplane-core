package datasourcerefssvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/validate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
)

func (s *service) CreateDataSourceRef(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug slug.Slug,
	newRef model.NewDataSourceRef,
	actor model.EventActor,
) (*model.DataSourceRef, error) {
	if err := validate.Default().Struct(newRef); err != nil {
		return nil, ErrInvalidDataSourceRefInput.With(err)
	}
	if err := s.validateRefCapabilities(newRef.DataSourceType, newRef.RequiredCapabilities); err != nil {
		return nil, err
	}

	slugWasProvided := newRef.Slug != ""
	refSlug, err := newRef.Slug.ValidateOrGenerate(newRef.Name)
	if err != nil {
		return nil, ErrInvalidDataSourceRefInput.Detailf("failed to generate slug: %w", err)
	}
	newRef.Slug = refSlug

	var created *model.DataSourceRef
	err = s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoRef, err := s.repo.CreateDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, datasourcerefs.CreateDataSourceRefParams{
			Slug:                 newRef.Slug,
			Name:                 newRef.Name,
			DataSourceType:       newRef.DataSourceType,
			RequiredCapabilities: newRef.RequiredCapabilities,
		})
		if err != nil && xerror.Is(err, ErrDataSourceRefSlugTaken) && !slugWasProvided {
			newRef.Slug, err = slug.WithRandomSuffix(refSlug, 6)
			if err != nil {
				return ErrInvalidDataSourceRefInput.Detailf("failed to generate slug: %w", err)
			}
			repoRef, err = s.repo.CreateDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, datasourcerefs.CreateDataSourceRefParams{
				Slug:                 newRef.Slug,
				Name:                 newRef.Name,
				DataSourceType:       newRef.DataSourceType,
				RequiredCapabilities: newRef.RequiredCapabilities,
			})
		}
		if err != nil {
			return err
		}
		created = toModelRef(repoRef)
		return s.recordDataSourceRefEvent(ctx, tx, orgSlug, projectSlug, actor, created, model.EventActionCreate)
	})
	if err != nil {
		return nil, err
	}
	return created, nil
}

func (s *service) GetDataSourceRef(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, refSlug slug.Slug,
) (*model.DataSourceRef, error) {
	var ref *model.DataSourceRef
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoRef, err := s.repo.FindDataSourceRefBySlug(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		ref = toModelRef(repoRef)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ref, nil
}

func (s *service) ListDataSourceRefs(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	req model.ListRequest,
) (model.ListResponse[model.DataSourceRef], error) {
	normalized, _ := model.PrepareListQuery(req, model.ListSortCreatedAt)
	var refs []model.DataSourceRef
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		repoRefs, err := s.repo.ListDataSourceRefs(ctx, tx, orgSlug, projectSlug, req)
		if err != nil {
			return err
		}
		refs = make([]model.DataSourceRef, 0, len(repoRefs))
		for _, ref := range repoRefs {
			refs = append(refs, *toModelRef(ref))
		}
		return nil
	})
	if err != nil {
		return model.ListResponse[model.DataSourceRef]{}, err
	}
	refs, hasMore := model.FinalizePage(refs, normalized)
	nextCursor, prevCursor := model.BuildBoundaryCursors(
		refs,
		normalized,
		hasMore,
		func(item model.DataSourceRef, sortBy string) (string, string) {
			cursorValue := item.CreatedAt.Format(time.RFC3339Nano)
			if sortBy == model.ListSortUpdatedAt {
				cursorValue = item.UpdatedAt.Format(time.RFC3339Nano)
			}
			return cursorValue, item.PipelineSlug.String() + "/" + item.Slug.String()
		},
	)
	return model.ListResponse[model.DataSourceRef]{
		Items:      refs,
		HasMore:    nextCursor != nil,
		NextCursor: nextCursor,
		PrevCursor: prevCursor,
	}, nil
}

func (s *service) UpdateDataSourceRef(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, refSlug slug.Slug,
	update model.UpdateDataSourceRef,
	actor model.EventActor,
) (*model.DataSourceRef, error) {
	if err := validate.Default().Struct(update); err != nil {
		return nil, ErrInvalidDataSourceRefInput.With(err)
	}
	if err := s.validateRefCapabilities(update.DataSourceType, update.RequiredCapabilities); err != nil {
		return nil, err
	}

	var updated *model.DataSourceRef
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.repo.LockDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug); err != nil {
			return err
		}
		protections, err := s.repo.LockProtectedBindingEnvironmentsForDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		if len(protections) > 1 {
			return ErrInvalidDataSourceRefInput.Detailf(
				"data source ref %s is bound in multiple protected environments; delete those bindings with protected confirmation before updating the ref contract",
				refSlug,
			)
		}
		if len(protections) == 1 {
			if err := protectedenv.Confirm(&protections[0], update.ProtectedEnvironmentConfirmation); err != nil {
				return err
			}
		}
		existingBindings, err := s.repo.ListEnvironmentBindingsForDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		nextRef := &model.DataSourceRef{
			PipelineSlug:         pipelineSlug,
			Slug:                 refSlug,
			Name:                 update.Name,
			DataSourceType:       update.DataSourceType,
			RequiredCapabilities: update.RequiredCapabilities,
		}
		for _, binding := range existingBindings {
			target := &datasourcessvc.DataSource{
				Slug:     binding.DataSourceSlug,
				Name:     binding.DataSourceName,
				Type:     binding.DataSourceType,
				IsActive: binding.DataSourceActive,
				ReadOnly: binding.DataSourceReadOnly,
			}
			if err := s.validateConcreteTarget(nextRef, target); err != nil {
				return err
			}
		}
		repoRef, err := s.repo.UpdateDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug, datasourcerefs.UpdateDataSourceRefParams{
			Name:                 update.Name,
			DataSourceType:       update.DataSourceType,
			RequiredCapabilities: update.RequiredCapabilities,
		})
		if err != nil {
			return err
		}
		updated = toModelRef(repoRef)
		return s.recordDataSourceRefEvent(ctx, tx, orgSlug, projectSlug, actor, updated, model.EventActionUpdate)
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *service) DeleteDataSourceRef(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, refSlug slug.Slug,
	actor model.EventActor,
) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.repo.LockDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug); err != nil {
			return err
		}
		ref, err := s.repo.FindDataSourceRefBySlug(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		protectedBindings, err := s.repo.LockProtectedBindingEnvironmentsForDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		if len(protectedBindings) > 0 {
			return ErrInvalidDataSourceRefInput.Detailf(
				"data source ref %s is bound in protected environment %s; delete that binding with protected confirmation before deleting the ref",
				refSlug,
				protectedBindings[0].EnvironmentSlug,
			)
		}
		if err := s.repo.DeleteDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug); err != nil {
			return err
		}
		return s.recordDataSourceRefEvent(ctx, tx, orgSlug, projectSlug, actor, toModelRef(ref), model.EventActionDelete)
	})
}

func (s *service) UpsertEnvironmentBinding(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug slug.Slug,
	binding model.UpsertDataSourceBinding,
	actor model.EventActor,
) (*model.DataSourceBinding, error) {
	if err := validate.Default().Struct(binding); err != nil {
		return nil, ErrInvalidDataSourceRefInput.With(err)
	}

	target, err := s.dataSources.FindBySlug(ctx, orgSlug, binding.DataSourceSlug)
	if err != nil {
		return nil, err
	}

	var upserted *model.DataSourceBinding
	err = s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		enabled, err := s.repo.ProjectEnvironmentEnabled(ctx, tx, orgSlug, projectSlug, environmentSlug)
		if err != nil {
			return err
		}
		if !enabled {
			return ErrProjectEnvironmentNotEnabled
		}
		if err := s.repo.LockDataSourceRef(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug); err != nil {
			return err
		}
		protection, err := s.repo.LockBindingEnvironmentProtection(ctx, tx, orgSlug, projectSlug, environmentSlug)
		if err != nil {
			return err
		}
		if err := protectedenv.Confirm(protection, binding.ProtectedEnvironmentConfirmation); err != nil {
			return err
		}
		ref, err := s.repo.FindDataSourceRefBySlug(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug)
		if err != nil {
			return err
		}
		if err := s.validateConcreteTarget(toModelRef(ref), target); err != nil {
			return err
		}
		repoBinding, err := s.repo.UpsertEnvironmentBinding(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug, datasourcerefs.UpsertEnvironmentBindingParams{
			DataSourceSlug: binding.DataSourceSlug,
		})
		if err != nil {
			return err
		}
		upserted = toModelBinding(repoBinding)
		return s.recordDataSourceBindingEvent(ctx, tx, orgSlug, projectSlug, pipelineSlug, actor, upserted, model.EventActionUpdate, protection.Protected)
	})
	if err != nil {
		return nil, err
	}
	return upserted, nil
}

func (s *service) GetEnvironmentBinding(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug slug.Slug,
) (*model.DataSourceBinding, error) {
	var binding *model.DataSourceBinding
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.requireEnabledProjectEnvironment(ctx, tx, orgSlug, projectSlug, environmentSlug); err != nil {
			return err
		}
		repoBinding, err := s.repo.FindEnvironmentBinding(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug)
		if err != nil {
			return err
		}
		binding = toModelBinding(repoBinding)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return binding, nil
}

func (s *service) ListEnvironmentBindings(
	ctx context.Context,
	orgSlug, projectSlug, environmentSlug slug.Slug,
	req model.ListRequest,
) (model.ListResponse[model.DataSourceBinding], error) {
	normalized, _ := model.PrepareListQuery(req, model.ListSortUpdatedAt)
	var bindings []model.DataSourceBinding
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.requireEnabledProjectEnvironment(ctx, tx, orgSlug, projectSlug, environmentSlug); err != nil {
			return err
		}
		repoBindings, err := s.repo.ListEnvironmentBindings(ctx, tx, orgSlug, projectSlug, environmentSlug, req)
		if err != nil {
			return err
		}
		bindings = make([]model.DataSourceBinding, 0, len(repoBindings))
		for _, binding := range repoBindings {
			bindings = append(bindings, *toModelBinding(binding))
		}
		return nil
	})
	if err != nil {
		return model.ListResponse[model.DataSourceBinding]{}, err
	}
	bindings, hasMore := model.FinalizePage(bindings, normalized)
	nextCursor, prevCursor := model.BuildBoundaryCursors(
		bindings,
		normalized,
		hasMore,
		func(item model.DataSourceBinding, _ string) (string, string) {
			return item.UpdatedAt.Format(time.RFC3339Nano), item.PipelineSlug.String() + "/" + item.DataSourceRefSlug.String()
		},
	)
	return model.ListResponse[model.DataSourceBinding]{
		Items:      bindings,
		HasMore:    nextCursor != nil,
		NextCursor: nextCursor,
		PrevCursor: prevCursor,
	}, nil
}

func (s *service) DeleteEnvironmentBinding(
	ctx context.Context,
	orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug slug.Slug,
	confirmation *slug.Slug,
	actor model.EventActor,
) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		protection, protectionErr := s.repo.LockBindingEnvironmentProtection(ctx, tx, orgSlug, projectSlug, environmentSlug)
		if protectionErr != nil {
			return protectionErr
		}
		if err := protectedenv.Confirm(protection, confirmation); err != nil {
			return err
		}
		binding, err := s.repo.FindEnvironmentBinding(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug)
		if err != nil {
			return err
		}
		if err := s.repo.DeleteEnvironmentBinding(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug); err != nil {
			return err
		}
		return s.recordDataSourceBindingEvent(ctx, tx, orgSlug, projectSlug, pipelineSlug, actor, toModelBinding(binding), model.EventActionDelete, protection.Protected)
	})
}

func (s *service) ResolvePipelineDataSourceRefs(
	ctx context.Context,
	orgSlug, projectSlug, environmentSlug slug.Slug,
	pipeline *pipelinespec.Pipeline,
) (*ResolvedPipeline, error) {
	var resolved *ResolvedPipeline
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		var err error
		resolved, err = s.resolvePipelineDataSourceRefs(ctx, tx, orgSlug, projectSlug, environmentSlug, pipeline, nil)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resolved, nil
}

// PreviewPipelineDataSourceRefs projects safe expansions from the authored spec without persisting them.
func (s *service) PreviewPipelineDataSourceRefs(ctx context.Context, org, project, environment slug.Slug, authored, executable *pipelinespec.Pipeline, confirm bool, protectedConfirmation *slug.Slug) (*ResolvedPipeline, error) {
	return postgres.InTx(postgres.WithConsistentSnapshot(ctx), s.txm, func(ctx context.Context, tx postgres.DBTX) (*ResolvedPipeline, error) {
		if authorization.DelegatedSource(ctx) != "" {
			return s.previewDelegatedRefExpansions(ctx, tx, org, project, environment, authored, executable, confirm, protectedConfirmation)
		}
		capabilities, err := s.planPipelineRefCapabilities(ctx, tx, org, project, authored)
		if err != nil {
			return nil, err
		}
		return s.resolvePipelineDataSourceRefs(ctx, tx, org, project, environment, executable, capabilities)
	})
}

// resolvePipelineDataSourceRefs resolves logical refs using the supplied DB handle.
func (s *service) resolvePipelineDataSourceRefs(
	ctx context.Context,
	tx postgres.DBTX,
	orgSlug, projectSlug, environmentSlug slug.Slug,
	pipeline *pipelinespec.Pipeline,
	capabilities map[slug.Slug][]model.DataSourceRefCapability,
) (*ResolvedPipeline, error) {
	resolved, err := clonePipeline(pipeline)
	if err != nil {
		return nil, err
	}
	if err := authorization.CheckPipelineInputRead(ctx, orgSlug, authorization.Input{
		Resource: model.ResourceEnvironments,
		Target:   model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug},
	}); err != nil {
		return nil, err
	}
	if err := s.requireEnabledProjectEnvironment(ctx, tx, orgSlug, projectSlug, environmentSlug); err != nil {
		return nil, err
	}
	keys := pipelineruntime.EnvironmentKeys(resolved)
	inputs := []deploymentplan.Input{}
	variables := make([]model.RuntimeVariable, 0, len(keys))
	if len(keys) > 0 {
		overrides, definitions, err := s.repo.ListRuntimeVariableResolutionInputs(ctx, tx, orgSlug, environmentSlug)
		if err != nil {
			return nil, err
		}
		overridesByKey := make(map[string]*model.RuntimeVariable, len(overrides))
		for i := range overrides {
			overridesByKey[overrides[i].Key] = &overrides[i]
		}
		definitionsByKey := make(map[string]*model.RuntimeVariableDefinition, len(definitions))
		for i := range definitions {
			definitionsByKey[definitions[i].Key] = &definitions[i]
		}
		for _, key := range keys {
			definition, override := definitionsByKey[key], overridesByKey[key]
			var definitionID, overrideID int64
			if definition != nil {
				definitionID = definition.AuthorizationID
				if err := authorization.CheckPipelineInputRead(ctx, orgSlug, authorization.Input{
					Resource: model.ResourceEnvironments, CheckPurpose: "runtime_input",
					Target: model.AuthorizationTarget{Kind: "runtime_variable_definitions", Slug: slug.Slug(key)},
				}); err != nil {
					return nil, err
				}
			}
			if override != nil {
				overrideID = override.AuthorizationID
			}
			if override != nil || definition == nil {
				if err := authorization.CheckPipelineInputRead(ctx, orgSlug, authorization.Input{
					Resource: model.ResourceEnvironments, CheckPurpose: "runtime_input",
					Target: model.AuthorizationTarget{Kind: "environment_runtime_variables", Slug: slug.Slug(key), EnvironmentSlug: environmentSlug},
				}); err != nil {
					return nil, err
				}
			}
			resolution := model.ResolveRuntimeVariable(environmentSlug, definition, override, true)
			if resolution.TypeMismatch {
				return nil, xerror.InvalidInput(xerror.RuntimeVariable).
					Detailf("runtime variable %s in environment %s has a different type from its definition", key, environmentSlug)
			}
			if resolution.Variable == nil {
				continue
			}
			variable := *resolution.Variable
			variables = append(variables, variable)
			input := deploymentplan.Input{Key: key, Type: variable.ValueType, Value: variable.Value, Revision: variable.UpdatedAt.UTC().Format(time.RFC3339Nano)}
			if (definition == nil || definitionID > 0) && (override == nil || overrideID > 0) {
				input.AuthorityDigest = fmt.Sprintf("sha256:%x", sha256.Sum256(fmt.Appendf(nil, "%d/%d", definitionID, overrideID)))
			}
			inputs = append(inputs, input)
		}
	}
	if err := pipelineruntime.ResolvePipeline(resolved, variables); err != nil {
		return nil, err
	}
	pipelineSlug := resolved.Metadata.Slug
	if pipelineSlug == "" {
		return nil, ErrInvalidDataSourceRefInput.Detail("pipeline metadata.slug is required")
	}

	resolutions := make([]model.ResolvedPipelineDataSourceRef, 0)
	for i := range resolved.Steps {
		step := &resolved.Steps[i]
		if step.Query != nil && step.Query.DataSourceSlug != "" {
			resolution, err := s.resolveStepDataSource(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, step, i, "query", step.Query.DataSourceSlug, step.Query.OperationType, model.DataSourceRefCapabilityPipelineSource, capabilities[step.Query.DataSourceSlug])
			if err != nil {
				return nil, err
			}
			step.Query.DataSourceSlug = resolution.DataSourceSlug
			resolutions = append(resolutions, resolution)
		}
		if step.Sink != nil && step.Sink.DataSourceSlug != "" {
			resolution, err := s.resolveStepDataSource(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, step, i, "sink", step.Sink.DataSourceSlug, step.Sink.OperationType, model.DataSourceRefCapabilityPipelineSink, capabilities[step.Sink.DataSourceSlug])
			if err != nil {
				return nil, err
			}
			if !pipelinespec.SupportsSinkIdempotencyClass(resolution.DataSourceType, step.Sink.IdempotencyClass) {
				return nil, stepResolutionError(
					ErrDataSourceRefIncompatible, i, step.Slug, "sink.idempotency_class",
					step.Sink.DataSourceSlug, environmentSlug, model.DataSourceRefCapabilityPipelineSink,
					fmt.Sprintf("sink data source type %q does not support idempotency_class %q", resolution.DataSourceType, step.Sink.IdempotencyClass),
				)
			}
			if step.Sink.OperationType == pipelinespec.OperationTypeGit && len(step.Sink.OperationInline) > 0 {
				if resolution.DataSourceType != model.DataSourceTypeGit {
					return nil, stepResolutionError(ErrDataSourceRefIncompatible, i, step.Slug, "sink.data_source_ref",
						step.Sink.DataSourceSlug, environmentSlug, model.DataSourceRefCapabilityPipelineSink,
						"inline Git sinks require a Generic Git data source")
				}
				source, err := s.dataSources.FindBySlug(ctx, orgSlug, resolution.DataSourceSlug)
				if err != nil {
					return nil, err
				}
				branch, _ := step.Sink.OperationInline["branch"].(string)
				var config git.Config
				if json.Unmarshal(source.Config, &config) != nil || !config.MatchesSavedWriteBranch(branch) {
					return nil, stepResolutionError(ErrDataSourceRefIncompatible, i, step.Slug, "sink.operation_inline.branch",
						step.Sink.DataSourceSlug, environmentSlug, model.DataSourceRefCapabilityPipelineSink,
						"the Git data source must have a saved branch and the inline write must use it")
				}
			}
			step.Sink.DataSourceSlug = resolution.DataSourceSlug
			resolutions = append(resolutions, resolution)
		}
	}
	return &ResolvedPipeline{Pipeline: resolved, Resolutions: resolutions, Inputs: inputs, RefSyncRequired: len(capabilities) > 0}, nil
}

func (s *service) resolveStepDataSource(
	ctx context.Context,
	tx postgres.DBTX,
	orgSlug, projectSlug, pipelineSlug, environmentSlug slug.Slug,
	step *pipelinespec.Step,
	stepIndex int,
	field string,
	refSlug slug.Slug,
	operationType string,
	requiredCapability model.DataSourceRefCapability,
	capabilities []model.DataSourceRefCapability,
) (model.ResolvedPipelineDataSourceRef, error) {
	bindingAccessErr := authorization.CheckPipelineInputRead(ctx, orgSlug, authorization.Input{
		Resource: model.ResourceDataSources, ProjectDataSourceBindings: true,
		Target: model.AuthorizationTarget{Kind: "data_source_bindings", Slug: refSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug, ParentSlug: pipelineSlug},
	})
	if bindingAccessErr != nil {
		allowed, err := authorization.CanInspectMissingDeploymentBinding(ctx, orgSlug, projectSlug, environmentSlug, bindingAccessErr)
		if err != nil {
			return model.ResolvedPipelineDataSourceRef{}, err
		}
		if !allowed {
			return model.ResolvedPipelineDataSourceRef{}, bindingAccessErr
		}
	}
	if _, err := s.repo.FindDataSourceRefBySlug(ctx, tx, orgSlug, projectSlug, pipelineSlug, refSlug); err != nil {
		if bindingAccessErr != nil && !xerror.Is(err, ErrDataSourceRefNotFound) {
			return model.ResolvedPipelineDataSourceRef{}, bindingAccessErr
		}
		return model.ResolvedPipelineDataSourceRef{}, stepResolutionError(
			err,
			stepIndex,
			step.Slug,
			field,
			refSlug,
			environmentSlug,
			requiredCapability,
			fmt.Sprintf("data source ref %s does not exist for pipeline %s", refSlug, pipelineSlug),
		)
	}
	binding, err := s.repo.ResolveEnvironmentBinding(ctx, tx, orgSlug, projectSlug, pipelineSlug, environmentSlug, refSlug)
	if err != nil {
		if bindingAccessErr != nil && !xerror.Is(err, ErrDataSourceBindingNotFound) {
			return model.ResolvedPipelineDataSourceRef{}, bindingAccessErr
		}
		return model.ResolvedPipelineDataSourceRef{}, stepResolutionError(
			err,
			stepIndex,
			step.Slug,
			field,
			refSlug,
			environmentSlug,
			requiredCapability,
			fmt.Sprintf("data source binding %s is not configured for environment %s", refSlug, environmentSlug),
		)
	}
	if bindingAccessErr != nil {
		return model.ResolvedPipelineDataSourceRef{}, bindingAccessErr
	}
	if err := authorization.CheckPipelineInputRead(ctx, orgSlug, authorization.Input{
		Resource: model.ResourceDataSources,
		Target:   model.AuthorizationTarget{Kind: "datasources", Slug: binding.DataSourceSlug},
	}); err != nil {
		return model.ResolvedPipelineDataSourceRef{}, err
	}
	modelBinding := toModelBinding(binding)
	if capabilities != nil {
		modelBinding.RequiredCapabilities = capabilities
	}
	candidateTypes := s.candidateDataSourceTypes(strings.TrimSpace(operationType), requiredCapability)
	if err := s.validateResolvedBinding(modelBinding, requiredCapability, strings.TrimSpace(operationType), candidateTypes); err != nil {
		return model.ResolvedPipelineDataSourceRef{}, stepResolutionErrorForBinding(
			err,
			stepIndex,
			step.Slug,
			field,
			modelBinding,
			candidateTypes,
			requiredCapability,
		)
	}
	return model.ResolvedPipelineDataSourceRef{
		BindingRevision: modelBinding.UpdatedAt.UTC().Format(time.RFC3339Nano),
		PipelineSlug:    pipelineSlug,
		RefSlug:         refSlug,
		DataSourceSlug:  binding.DataSourceSlug,
		DataSourceType:  binding.DataSourceType,
	}, nil
}

func (s *service) requireEnabledProjectEnvironment(
	ctx context.Context,
	tx postgres.DBTX,
	orgSlug, projectSlug, environmentSlug slug.Slug,
) error {
	enabled, err := s.repo.ProjectEnvironmentEnabled(ctx, tx, orgSlug, projectSlug, environmentSlug)
	if err != nil {
		return err
	}
	if !enabled {
		return ErrProjectEnvironmentNotEnabled
	}
	return nil
}

func (s *service) validateRefCapabilities(dsType model.DataSourceType, required []model.DataSourceRefCapability) error {
	if dsType == model.DataSourceTypeUnknown {
		return ErrInvalidDataSourceRefInput.Detail("data_source_type is required")
	}
	if err := s.registry.Require(dsType, ""); err != nil {
		return ErrDataSourceRefIncompatible.With(err)
	}

	descriptor, ok := s.registry.Capability(dsType)
	if !ok {
		return ErrDataSourceRefIncompatible.Detailf("unsupported data_source_type %s", dsType)
	}
	for _, capability := range required {
		switch capability {
		case model.DataSourceRefCapabilityPipelineSource:
			if !descriptor.SupportsPipelineSource {
				return ErrDataSourceRefIncompatible.Detailf("%s does not support pipeline_source", dsType)
			}
		case model.DataSourceRefCapabilityPipelineSink:
			if !descriptor.SupportsPipelineSink {
				return ErrDataSourceRefIncompatible.Detailf("%s does not support pipeline_sink", dsType)
			}
		default:
			return ErrInvalidDataSourceRefInput.Detail("unsupported data source ref capability")
		}
	}
	return nil
}

func (s *service) validateConcreteTarget(ref *model.DataSourceRef, target *datasourcessvc.DataSource) error {
	if ref == nil {
		return ErrDataSourceRefNotFound
	}
	if target == nil {
		return datasourcessvc.ErrDataSourceNotFound
	}
	if !target.IsActive {
		return ErrDataSourceBindingUnavailable.Detailf("data source %s is inactive", target.Slug)
	}
	if ref.DataSourceType != model.DataSourceTypeUnknown && target.Type != ref.DataSourceType {
		return ErrDataSourceRefIncompatible.Detailf(
			"data source %s type %s does not match ref %s type %s",
			target.Slug,
			target.Type,
			ref.Slug,
			ref.DataSourceType,
		)
	}
	if err := s.validateRefCapabilities(target.Type, ref.RequiredCapabilities); err != nil {
		return err
	}
	if target.ReadOnly && hasCapability(ref.RequiredCapabilities, model.DataSourceRefCapabilityPipelineSink) {
		return datasourcessvc.ErrDataSourceReadOnly.Detailf("data source %s is read-only", target.Slug)
	}
	return nil
}

func (s *service) validateResolvedBinding(
	binding *model.DataSourceBinding,
	requiredCapability model.DataSourceRefCapability,
	operationType string,
	candidateTypes []model.DataSourceType,
) error {
	if binding == nil {
		return ErrDataSourceBindingNotFound
	}
	if !binding.DataSourceActive {
		return ErrDataSourceBindingUnavailable.Detailf("data source %s is inactive", binding.DataSourceSlug)
	}
	if !hasCapability(binding.RequiredCapabilities, requiredCapability) {
		return ErrDataSourceRefIncompatible.Detailf(
			"data source ref %s does not require %s",
			binding.DataSourceRefSlug,
			requiredCapability,
		)
	}
	if binding.DataSourceReadOnly && requiredCapability == model.DataSourceRefCapabilityPipelineSink {
		return datasourcessvc.ErrDataSourceReadOnly.Detailf("data source %s is read-only", binding.DataSourceSlug)
	}
	if len(candidateTypes) == 0 {
		return ErrDataSourceRefIncompatible.Detailf(
			"operation_type %q cannot satisfy required capability %s",
			operationType,
			requiredCapability,
		)
	}
	if !containsDataSourceType(candidateTypes, binding.DataSourceType) {
		return ErrDataSourceRefIncompatible.Detailf(
			"data source binding %s resolves to data_source_type %s, but operation_type %q requires one of: %s",
			binding.DataSourceRefSlug,
			binding.DataSourceType,
			operationType,
			dataSourceTypeList(candidateTypes),
		)
	}
	return s.validateRefCapabilities(binding.DataSourceType, []model.DataSourceRefCapability{requiredCapability})
}

func hasCapability(capabilities []model.DataSourceRefCapability, want model.DataSourceRefCapability) bool {
	for _, capability := range capabilities {
		if capability == want {
			return true
		}
	}
	return false
}

func clonePipeline(pipeline *pipelinespec.Pipeline) (*pipelinespec.Pipeline, error) {
	if pipeline == nil {
		return nil, ErrInvalidDataSourceRefInput.Detail("pipeline is required")
	}
	payload, err := json.Marshal(pipeline)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	cloned, err := pipelinespec.Load("pipeline.json", payload)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return cloned, nil
}

func stepResolutionError(
	err error,
	stepIndex int,
	stepSlug slug.Slug,
	stepField string,
	refSlug slug.Slug,
	environmentSlug slug.Slug,
	requiredCapability model.DataSourceRefCapability,
	message string,
) error {
	return &resolutionError{
		err:     err,
		message: fmt.Sprintf(`validate steps: step[%d] "%s": %s`, stepIndex, stepSlug, message),
		diagnostic: ResolutionDiagnostic{
			Field:              fmt.Sprintf("steps[%d].%s", stepIndex, stepField),
			StepSlug:           &stepSlug,
			DataSourceRefSlug:  refSlug,
			DataSourceRef:      refSlug,
			EnvironmentSlug:    environmentSlug,
			RequiredCapability: requiredCapability,
		},
	}
}

func stepResolutionErrorForBinding(
	err error,
	stepIndex int,
	stepSlug slug.Slug,
	stepField string,
	binding *model.DataSourceBinding,
	candidateTypes []model.DataSourceType,
	requiredCapability model.DataSourceRefCapability,
) error {
	message := fmt.Sprintf("data source binding %s is invalid", binding.DataSourceRefSlug)
	expectedType := model.DataSourceTypeUnknown
	if len(candidateTypes) == 1 {
		expectedType = candidateTypes[0]
	}
	return &resolutionError{
		err:     err,
		message: fmt.Sprintf(`validate steps: step[%d] "%s": %s`, stepIndex, stepSlug, message),
		diagnostic: ResolutionDiagnostic{
			Field:                  fmt.Sprintf("steps[%d].%s", stepIndex, stepField),
			StepSlug:               &stepSlug,
			DataSourceRefSlug:      binding.DataSourceRefSlug,
			DataSourceRef:          binding.DataSourceRefSlug,
			ResolvedDataSourceSlug: binding.DataSourceSlug,
			EnvironmentSlug:        binding.EnvironmentSlug,
			DataSourceType:         binding.DataSourceType,
			ExpectedDataSourceType: expectedType,
			RequiredCapability:     requiredCapability,
		},
	}
}
