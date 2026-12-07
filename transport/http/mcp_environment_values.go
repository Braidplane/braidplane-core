package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type mcpEnvironmentKeyPath struct {
	Environment api.EnvironmentSlugParam      `json:"environment_slug"`
	Variable    api.RuntimeVariableKeyParam   `json:"runtime_variable_key"`
	Secret      api.EnvironmentSecretKeyParam `json:"environment_secret_key"`
}

func (s *server) prepareMCPListEnvironmentRuntimeVariables(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentPath `json:"path"`
		Query struct {
			api.ListEnvironmentRuntimeVariablesParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListEnvironmentRuntimeVariablesParams.Limit = (*api.LimitParam)(args.Query.Limit)
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "environments", Slug: env, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listEnvironmentRuntimeVariables(ctx, org, env, args.Query.ListEnvironmentRuntimeVariablesParams)
		},
	}, nil
}

func (s *server) prepareMCPGetEnvironmentRuntimeVariable(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentKeyPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Variable, "environment_runtime_variables")
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getEnvironmentRuntimeVariable(ctx, org, target.EnvironmentSlug, args.Path.Variable)
		},
	}, nil
}

func (s *server) prepareMCPUpsertEnvironmentRuntimeVariable(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentKeyPath     `json:"path"`
		Body api.UpsertRuntimeVariable `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Variable, "environment_runtime_variables_upsert")
	if err != nil {
		return MCPInvocation{}, err
	}
	input, err := upsertRuntimeVariableFromHTTP(args.Path.Variable, args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.upsertEnvironmentRuntimeVariable(ctx, org, target.EnvironmentSlug, input)
		},
	}, nil
}

func (s *server) prepareMCPDeleteEnvironmentRuntimeVariable(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentKeyPath                      `json:"path"`
		Query api.DeleteEnvironmentRuntimeVariableParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Variable, "environment_runtime_variables")
	if err != nil {
		return MCPInvocation{}, err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(args.Query.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.deleteEnvironmentRuntimeVariable(ctx, org, target.EnvironmentSlug, args.Path.Variable, confirmation)
		},
	}, nil
}

func (s *server) prepareMCPListEnvironmentSecrets(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentPath `json:"path"`
		Query struct {
			api.ListEnvironmentSecretsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListEnvironmentSecretsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "environments", Slug: env, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listEnvironmentSecrets(ctx, org, env, args.Query.ListEnvironmentSecretsParams)
		},
	}, nil
}

func (s *server) prepareMCPGetEnvironmentSecret(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentKeyPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Secret, "environment_secrets")
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getEnvironmentSecret(ctx, org, target.EnvironmentSlug, args.Path.Secret)
		},
	}, nil
}

func (s *server) prepareMCPEnvironmentSecretReview(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentKeyPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Secret, "environment_secrets_upsert")
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.environmentSecretReview(ctx, org, target)
		},
	}, nil
}

func (s *server) prepareMCPDeleteEnvironmentSecret(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentKeyPath             `json:"path"`
		Query api.DeleteEnvironmentSecretParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := mcpEnvironmentKeyTarget(args.Path.Environment, args.Path.Secret, "environment_secrets")
	if err != nil {
		return MCPInvocation{}, err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(args.Query.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceEnvironments, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.deleteEnvironmentSecret(ctx, org, target.EnvironmentSlug, args.Path.Secret, confirmation)
		},
	}, nil
}

func mcpEnvironmentKeyTarget(rawEnv, key, kind string) (model.AuthorizationTarget, error) {
	env, err := slug.New(rawEnv)
	if err != nil {
		return model.AuthorizationTarget{}, err
	}
	if !authorizationKeyPattern.MatchString(key) {
		return model.AuthorizationTarget{}, apierror.ValidationFailed("Invalid runtime key")
	}
	return model.AuthorizationTarget{Kind: kind, Slug: slug.Slug(key), EnvironmentSlug: env}, nil
}

func (s *server) prepareMCPCompareRuntimeVariables(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query api.CompareRuntimeVariablesParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.compareRuntimeVariables(ctx, org, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPUpsertRuntimeVariableDefinition(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentKeyPath               `json:"path"`
		Body api.UpsertRuntimeVariableDefinition `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	key := args.Path.Variable
	if !authorizationKeyPattern.MatchString(key) {
		return MCPInvocation{}, apierror.ValidationFailed("Invalid runtime key")
	}
	input, confirmations, err := runtimeVariableDefinitionFromHTTP(key, args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "runtime_variable_definitions_upsert", Slug: slug.Slug(key)},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.upsertRuntimeVariableDefinition(ctx, org, input, confirmations)
		},
	}, nil
}

func (s *server) prepareMCPDeleteRuntimeVariableDefinition(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentKeyPath                     `json:"path"`
		Query api.DeleteRuntimeVariableDefinitionParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	key := args.Path.Variable
	if !authorizationKeyPattern.MatchString(key) {
		return MCPInvocation{}, apierror.ValidationFailed("Invalid runtime key")
	}
	confirmations, err := runtimeVariableDefinitionConfirmations(args.Query.ProtectedEnvironmentConfirmations)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "runtime_variable_definitions", Slug: slug.Slug(key)},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.deleteRuntimeVariableDefinition(ctx, org, key, confirmations)
		},
	}, nil
}
