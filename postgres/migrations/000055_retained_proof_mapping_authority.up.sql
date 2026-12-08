-- The binding outlives expiration or deletion of its OAuth origin. A mapping
-- created by delegated configuration must never become native by losing a grant.
CREATE TABLE proof_change_mapping_delegations (
    mapping_id bigint PRIMARY KEY REFERENCES proof_change_candidate_mappings(id) ON DELETE CASCADE,
    operation_scope_key text NOT NULL CHECK (operation_scope_key <> ''),
    issuer text NOT NULL CHECK (issuer <> ''),
    audience text NOT NULL CHECK (audience <> ''),
    user_grant_id bigint,
    machine_client_id text,
    principal_id text NOT NULL,
    CHECK (num_nonnulls(user_grant_id, machine_client_id) = 1),
    CHECK (user_grant_id IS NULL OR (user_grant_id > 0 AND principal_id LIKE 'member:%')),
    CHECK (machine_client_id IS NULL OR (machine_client_id <> '' AND principal_id LIKE 'api_key:%'))
);

CREATE VIEW public.eligible_proof_candidate_mappings AS
 SELECT mapping.id,
    mapping.organization_id,
    mapping.project_id,
    mapping.project_environment_id,
    mapping.data_source_id,
    mapping.provider,
    mapping.provider_connection_id,
    mapping.repository_id,
    mapping.target_ref,
    mapping.pipeline_path,
    mapping.created_at,
    mapping.disabled_at,
    EXISTS (SELECT 1 FROM proof_change_mapping_delegations origin WHERE origin.mapping_id = mapping.id) AS delegated
   FROM (((((public.proof_change_candidate_mappings mapping
     JOIN public.data_sources ds ON (((ds.organization_id = mapping.organization_id) AND (ds.id = mapping.data_source_id))))
     JOIN public.credentials credential ON (((credential.organization_id = ds.organization_id) AND (credential.id = ds.credential_id))))
     JOIN public.projects project ON (((project.organization_id = mapping.organization_id) AND (project.id = mapping.project_id))))
     JOIN public.project_environments pe ON (((pe.project_id = project.id) AND (pe.id = mapping.project_environment_id))))
     JOIN public.environments environment ON (((environment.organization_id = mapping.organization_id) AND (environment.id = pe.environment_id))))
  WHERE ((mapping.disabled_at IS NULL) AND ds.proof_enabled AND ds.is_active AND (ds.deleted_at IS NULL) AND (ds.type = mapping.provider) AND ((ds.config #>> '{repository,id}'::text[]) = mapping.repository_id) AND (credential.status = 'active'::text) AND (credential.revoked_at IS NULL) AND (pe.deleted_at IS NULL) AND (environment.deleted_at IS NULL) AND (project.pipeline_backend_data_source_id = ds.id) AND (('refs/heads/'::text || project.pipeline_backend_tracked_branch) = mapping.target_ref) AND ("left"(mapping.pipeline_path, (length(project.pipeline_backend_pipeline_dir) + 1)) = (project.pipeline_backend_pipeline_dir || '/'::text)) AND (((mapping.provider = 'github'::text) AND (EXISTS ( SELECT 1
           FROM (public.github_app_installations installation
             JOIN public.github_app_repositories repository ON (((repository.organization_id = installation.organization_id) AND (repository.installation_id = installation.id))))
          WHERE ((installation.organization_id = mapping.organization_id) AND ((installation.installation_id)::text = mapping.provider_connection_id) AND ((repository.repository_id)::text = mapping.repository_id) AND (installation.suspended_at IS NULL) AND (installation.deleted_at IS NULL) AND (repository.removed_at IS NULL))))) OR ((mapping.provider = 'gitlab'::text) AND (mapping.provider_connection_id = (ds.slug)::text) AND (credential.kind = 'oauth2_grant'::text))));

-- Keep the existing view name and shape for native callers and older binaries.
-- Replace its definition so cached plans also use the native-only boundary.
CREATE OR REPLACE VIEW active_proof_candidate_mappings AS
SELECT id, organization_id, project_id, project_environment_id, data_source_id,
    provider, provider_connection_id, repository_id, target_ref, pipeline_path,
    created_at, disabled_at
FROM eligible_proof_candidate_mappings
WHERE NOT delegated;
