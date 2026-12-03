-- Scope the proposed publication identity to the project's selected repository and
-- the organization OAuth connection that currently owns its data source credential.
CREATE VIEW public.gitlab_proposal_connection_bindings AS
SELECT org.id AS organization_id, org.slug AS org_slug, project.id AS project_id, project.slug AS project_slug,
    source.id AS data_source_id, source.slug AS data_source_slug, credential.id AS credential_id,
    lower(split_part(source.config #>> '{repository,web_url}', '/', 3)) AS provider_host,
    source.config #>> '{repository,id}' AS provider_repository_id,
    oauth.account->>'ID' AS provider_account_id, oauth.id::text AS provider_credential_id
FROM public.projects project
JOIN public.organizations org ON org.id = project.organization_id
JOIN public.data_sources source ON (source.organization_id, source.id) = (org.id, project.pipeline_backend_data_source_id)
JOIN public.organization_gitlab_connections connection ON (connection.organization_id, connection.id, connection.credential_id) =
    (org.id, source.organization_gitlab_connection_id, source.credential_id)
JOIN public.credentials credential ON (credential.organization_id, credential.id) = (org.id, connection.credential_id)
JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
WHERE source.type = 'gitlab' AND source.is_active AND NOT source.read_only AND source.deleted_at IS NULL
    AND credential.kind = 'oauth2_grant' AND credential.status = 'active' AND credential.revoked_at IS NULL
    AND oauth.provider = 'gitlab' AND oauth.scopes @> ARRAY['api', 'write_repository']::text[]
    AND oauth.account->>'ID' ~ '^[1-9][0-9]*$'
    AND source.config #>> '{repository,id}' ~ '^[1-9][0-9]*$'
    AND source.config #>> '{repository,full_name}' ~ '^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)+$'
    AND source.config #>> '{repository,web_url}' ~ '^https://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9_.-]+)+$'
    AND NOT (string_to_array(source.config #>> '{repository,web_url}', '/') && ARRAY['.', '..'])
    AND right(source.config #>> '{repository,web_url}', length(source.config #>> '{repository,full_name}') + 1) =
        '/' || (source.config #>> '{repository,full_name}')
    AND project.pipeline_backend_repo = CASE
        WHEN lower(split_part(source.config #>> '{repository,web_url}', '/', 3)) = 'gitlab.com'
            THEN regexp_replace(regexp_replace(source.config #>> '{repository,web_url}', '^https://[^/]+/', 'gitlab.com/'), '\.git$', '')
        ELSE source.config #>> '{repository,web_url}' END;

CREATE OR REPLACE VIEW public.active_pipeline_proposal_authorities AS
SELECT o.slug AS org_slug, p.slug AS project_slug, pa.project_id, pa.organization_id,
    ds.updated_at AS source_updated_at,
    pa.id,
    pa.publication_mode,
    pa.provider_host,
    pa.provider_account_id,
    pa.provider_repository_id,
    pa.provider_credential_id,
    pa.executing_principal_id,
    pa.executing_principal_display,
    pa.authority_source,
    ds.config AS git_configuration,
    COALESCE(p.pipeline_backend_repo, '')::text AS git_repository,
    COALESCE(p.pipeline_backend_tracked_branch, '')::text AS git_base_branch,
    COALESCE(p.pipeline_backend_pipeline_dir, '')::text AS git_pipeline_directory,
    ds.slug AS git_data_source_slug,
    c.slug AS git_credential_slug,
    c.updated_at AS git_credential_updated_at
FROM pipeline_proposal_authorities pa
JOIN organizations o ON pa.organization_id = o.id
JOIN projects p ON pa.project_id = p.id
    AND p.organization_id = o.id
JOIN data_sources ds ON pa.data_source_id = ds.id
    AND ds.organization_id = o.id
    AND p.pipeline_backend_data_source_id = ds.id
JOIN credentials c ON pa.credential_id = c.id
    AND c.organization_id = o.id
    AND ds.credential_id = c.id
LEFT JOIN credential_oauth_grants cog ON c.id = cog.credential_id
WHERE ds.deleted_at IS NULL
    AND ds.is_active = TRUE
    AND ds.read_only = FALSE
    AND c.status = 'active'
    AND c.revoked_at IS NULL
    AND pa.revoked_at IS NULL
    -- Publication remains unavailable until the guarded GitLab executor is installed.
    AND pa.authority_source <> 'gitlab_oauth_connection'
    AND (pa.publication_mode <> 'repository_credential' OR (
        ds.type = 'git' AND c.kind = 'static_secret'
        AND pa.authority_source = 'git_data_source_credential'
    ))
    AND (
        (ds.type <> 'github' AND pa.authority_source <> 'github_app_installation')
        OR (
            ds.type = 'github' AND pa.publication_mode = 'organization_service' AND pa.provider_host = 'github.com'
            AND pa.authority_source = 'github_app_installation' AND c.kind = 'static_secret'
            AND EXISTS (
                SELECT 1 FROM github_app_installations installation
                JOIN github_app_repositories repository ON repository.installation_id = installation.id AND repository.organization_id = o.id
                WHERE installation.organization_id = o.id AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL
                    AND repository.removed_at IS NULL
                    AND installation.installation_id::text = pa.provider_credential_id
                    AND installation.account_id::text = pa.provider_account_id
                    AND repository.repository_id::text = pa.provider_repository_id
                    AND repository.repository_id::text = ds.config #>> '{repository,id}'
                    AND p.pipeline_backend_repo = 'github.com/' || repository.full_name
            )
        )
    )
    AND (
        pa.publication_mode <> 'delegated_user'
        OR (
            c.kind = 'oauth2_grant'
            AND cog.provider = ds.type
            AND cog.account ->> 'ID' = pa.executing_principal_id
            AND cog.account ->> 'ID' = pa.provider_account_id
        )
    );

