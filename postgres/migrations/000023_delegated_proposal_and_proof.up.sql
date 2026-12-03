CREATE VIEW public.pipeline_proposal_refresh_bindings AS
SELECT p.id AS project_id, o.id AS organization_id, ds.id AS source_id,
    o.slug AS organization_slug, p.slug AS project_slug, ds.slug AS source_slug,
    ds.type AS provider, c.slug AS credential_slug, c.updated_at AS credential_updated_at,
    oauth.access_token_expires_at AS credential_access_expires_at,
    encode(sha256(convert_to(ds.config::text, 'UTF8')), 'hex') AS config_digest,
    encode(sha256(convert_to(jsonb_build_array(
        ds.id, ds.type, ds.config, c.id, p.pipeline_backend_repo,
        p.pipeline_backend_tracked_branch, p.pipeline_backend_pipeline_dir,
        installation.installation_id, installation.account_id, repository.full_name
    )::text, 'UTF8')), 'hex') AS repository_binding,
    coalesce(ds.config #>> '{repository,id}', '') AS repository_id,
    coalesce(installation.installation_id, 0)::bigint AS github_installation_id,
    coalesce(installation.account_id, 0)::bigint AS github_account_id,
    coalesce(repository.full_name, '') AS github_repository_name
FROM public.projects p
JOIN public.organizations o ON o.id = p.organization_id
JOIN public.data_sources ds ON (ds.organization_id, ds.id) = (o.id, p.pipeline_backend_data_source_id)
JOIN public.credentials c ON (c.organization_id, c.id) = (o.id, ds.credential_id)
LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = c.id
LEFT JOIN public.github_app_installations installation ON ds.type = 'github'
    AND coalesce(ds.config #>> '{repository,id}', '') <> ''
    AND installation.organization_id = o.id AND installation.suspended_at IS NULL AND installation.deleted_at IS NULL
LEFT JOIN public.github_app_repositories repository ON (repository.organization_id, repository.installation_id) = (o.id, installation.id)
    AND repository.repository_id::text = ds.config #>> '{repository,id}' AND repository.removed_at IS NULL
WHERE ds.deleted_at IS NULL AND ds.is_active AND ds.type IN ('github', 'gitlab')
    AND c.status = 'active' AND c.revoked_at IS NULL
    AND (c.kind = 'static_secret' OR (ds.type = 'gitlab' AND c.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'))
    AND (ds.type <> 'github' OR coalesce(ds.config #>> '{repository,id}', '') = '' OR repository.id IS NOT NULL);

CREATE TABLE public.execution_proposal_refresh_targets (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    job_id bigint NOT NULL REFERENCES public.queued_delegated_authorizations(job_id) ON DELETE CASCADE,
    credential_updated_at timestamptz NOT NULL
);

-- Resolve the exact queued proposal from the active executor claim at each call.
CREATE FUNCTION public.claimed_proposal_refresh_authorization(request_id uuid, claim_token uuid, operation_scope text)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH resolved AS MATERIALIZED (
    SELECT q.principal_id, q.organization_id, q.project_id, q.target_id,
        public.authorization_facts(binding.organization_slug::text, principal.user_slug::text, '',
            'pipelines', spec.slug::text, binding.project_slug::text, '', '') AS facts
    FROM public.execution_requests req
    JOIN public.execution_proposal_refresh_targets target ON target.request_id = req.id
    JOIN public.queued_delegated_authorizations q ON q.job_id = target.job_id
    JOIN public.river_job job ON job.id = target.job_id
    JOIN public.pipeline_proposal_refresh_bindings binding ON binding.organization_id = req.organization_id
        AND binding.project_slug = job.args->>'project_slug' AND binding.source_slug = job.args->>'data_source_slug'
    JOIN public.pipeline_specs spec ON spec.project_id = binding.project_id AND spec.slug = job.args->>'pipeline_slug'
    JOIN public.active_mcp_oauth_user_grants principal ON (principal.grant_id, principal.issuer, principal.audience) = (q.grant_id, q.issuer, q.audience)
        AND principal.user_id = req.initiating_user_id AND principal.organization_slug = binding.organization_slug
    JOIN public.pipeline_drafts draft ON (draft.organization_id, draft.project_id, draft.pipeline_slug, draft.member_id) =
        (binding.organization_id, binding.project_id, spec.slug, principal.member_id)
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (q.grant_id, q.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'git_delegated_proposal_refresh'
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND job.kind = 'pipeline_git_refresh_proposal' AND job.queue = 'pipeline_git_refresh_delegated_v2'
        AND q.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND q.operation_scope_key = $3 AND $3 = ANY(principal.operation_scope_keys)
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        AND q.organization_id = binding.organization_id::text AND q.project_id = binding.project_id::text
        AND q.principal_id = 'member:' || principal.member_id::text AND q.target_id = 'pipelines:' || spec.id::text
        AND binding.organization_slug = job.args->>'organization_slug' AND principal.user_slug = job.args->>'member_slug'
        AND binding.repository_binding = job.args->>'repository_binding'
        AND binding.credential_slug = split_part(job.args->>'credential_version', '/', 1)
        AND binding.credential_updated_at = target.credential_updated_at
        AND (binding.credential_access_expires_at IS NULL OR binding.credential_access_expires_at > clock_timestamp())
        AND spec.deleted_at IS NULL AND draft.refresh_attempt_id = job.args->>'refresh_attempt_id'
        AND draft.proposal_id = job.args->>'proposal_id' AND draft.proposal_provider = binding.provider
        AND coalesce(draft.branch_name, '') = coalesce(job.args->>'branch_name', '')
        AND coalesce(nullif(draft.provider_repository_id, ''), binding.repository_id) = coalesce(job.args->>'provider_repository_id', '')
)
SELECT jsonb_set(facts - 'owner_slug', '{bindings}', coalesce((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(permission)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') permission
    WHERE permission IN ('*:*', 'pipelines:*', 'pipelines:update')
        AND b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'project' THEN facts->>'project_id' WHEN 'resource' THEN facts->>'target_id' END
), '[]'::jsonb)) FROM resolved
WHERE facts->>'principal_id' = principal_id AND facts->>'organization_id' = organization_id
    AND facts->>'project_id' = project_id AND facts->>'target_id' = target_id;
$$;
REVOKE ALL ON FUNCTION public.claimed_proposal_refresh_authorization(uuid, uuid, text) FROM PUBLIC;

-- A provider may create a check or note even when the response is lost.
-- Keep the marker across worker attempts and replacement receipts.
CREATE TABLE public.delegated_proof_pending_creations (
    organization_id integer NOT NULL REFERENCES public.organizations(id) ON DELETE CASCADE,
    provider text NOT NULL CHECK (provider IN ('github', 'gitlab')),
    repository_id text NOT NULL,
    external_id text NOT NULL,
    PRIMARY KEY (organization_id, provider, repository_id, external_id)
);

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

-- Enable exact GitLab publication bindings and enforce them at the isolated claim.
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
    AND (pa.authority_source <> 'gitlab_oauth_connection' OR (
        pa.publication_mode = 'organization_service'
        AND pa.executing_principal_id = pa.provider_account_id
        AND p.pipeline_backend_tracked_branch <> ''
        AND EXISTS (
            SELECT 1 FROM public.gitlab_proposal_connection_bindings b
            WHERE (b.organization_id, b.project_id, b.data_source_id, b.credential_id) =
                (pa.organization_id, pa.project_id, pa.data_source_id, pa.credential_id)
                AND (b.provider_host, b.provider_repository_id, b.provider_account_id, b.provider_credential_id) =
                    (pa.provider_host, pa.provider_repository_id, pa.provider_account_id, pa.provider_credential_id)
        )
    ))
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


-- An in-attempt renewal can move only the credential revision. Bind its accepted revision separately.
CREATE FUNCTION public.gitlab_proposal_authority_matches(a public.active_pipeline_proposal_authorities, queued jsonb) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, public AS $$
    SELECT a.authority_source = 'gitlab_oauth_connection'
        AND (queued - 'git_credential_revision') = jsonb_build_object(
            'id', a.id,
            'publication_mode', a.publication_mode,
            'provider_host', a.provider_host,
            'provider_account_id', a.provider_account_id,
            'provider_repository_id', a.provider_repository_id,
            'executing_principal_id', a.executing_principal_id,
            'executing_principal_display', a.executing_principal_display,
            'authority_source', a.authority_source,
            'git_configuration_hash', encode(sha256(convert_to(a.git_configuration::text, 'UTF8')), 'hex'),
            'git_repository', a.git_repository,
            'git_base_ref', 'refs/heads/' || a.git_base_branch,
            'git_data_source_slug', a.git_data_source_slug,
            'git_credential_slug', a.git_credential_slug
        );
$$;
REVOKE ALL ON FUNCTION public.gitlab_proposal_authority_matches(public.active_pipeline_proposal_authorities, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION claimed_proposal_authorization(request_id uuid, claim_token uuid) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH allowed_target AS (
    SELECT b.pipeline_id, b.pipeline_slug, a.org_slug, a.project_slug, u.slug AS user_slug
    FROM public.execution_requests req
    JOIN public.execution_proposal_targets b ON b.request_id = req.id
    JOIN public.organization_members m ON (m.organization_id, m.id) = (req.organization_id, b.member_id)
    JOIN public.users u ON u.id = req.initiating_user_id AND u.id = m.user_id
    JOIN public.active_pipeline_proposal_authorities a ON (a.organization_id, a.project_id, a.id) =
        (req.organization_id, b.project_id, b.authority_id)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.state = 'running'
        AND req.cancel_requested_at IS NULL AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND b.provider_digest = public.proposal_authority_digest(a)
        AND ((a.authority_source = 'gitlab_oauth_connection') = (req.kind IN (
            'git_scoped_gitlab_draft', 'git_scoped_gitlab_creation',
            'git_scoped_delegated_gitlab_draft', 'git_scoped_delegated_gitlab_creation')))
        AND (a.authority_source <> 'gitlab_oauth_connection' OR EXISTS (
            SELECT 1 FROM public.gitlab_proposal_connection_bindings binding
            JOIN public.credential_oauth_grants grant_row ON grant_row.credential_id = binding.credential_id
            WHERE (binding.organization_id, binding.project_id) = (a.organization_id, a.project_id)
                AND grant_row.access_token_expires_at > clock_timestamp()
        ))
        AND ((req.kind IN ('git_scoped_proposal', 'git_scoped_delegated_github_draft', 'git_scoped_delegated_git_draft', 'git_scoped_gitlab_draft', 'git_scoped_delegated_gitlab_draft') AND EXISTS (
            SELECT 1 FROM public.pipeline_specs s JOIN public.pipeline_drafts d
                ON (d.project_id, d.pipeline_slug) = (s.project_id, s.slug)
            WHERE s.id = b.pipeline_id AND s.project_id = b.project_id AND s.deleted_at IS NULL AND s.slug = b.pipeline_slug
                AND d.member_id = b.member_id AND d.publish_attempt_id = b.attempt_id AND d.proposal_authority_id = b.authority_id
                AND d.draft_state = 'publish_queued'
                AND (req.kind IN ('git_scoped_proposal', 'git_scoped_gitlab_draft') OR EXISTS (
                    SELECT 1
                    FROM public.queued_delegated_authorizations q
                    JOIN public.river_job j ON j.id = q.job_id
                    JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
                        (q.grant_id, q.issuer, q.audience)
                    JOIN public.mcp_oauth_credentials c ON (c.grant_id, c.credential_hash) =
                        (g.grant_id, q.credential_hash)
                    WHERE q.job_id = b.delegated_job_id AND g.member_id = b.member_id AND g.user_id = u.id
                        AND g.organization_slug = a.org_slug
                        AND q.principal_id = 'member:' || b.member_id::text
                        AND q.organization_id = a.organization_id::text
                        AND q.project_id = b.project_id::text AND q.target_id = 'pipelines:' || b.pipeline_id::text
                        AND q.operation_scope_key LIKE 'publishPipelineDraft:%'
                        AND q.operation_scope_key = ANY(g.operation_scope_keys)
                        AND c.kind = 'access' AND c.expires_at > clock_timestamp()
                        AND j.kind = 'pipeline_git_publish_proposal'
                        AND q.request_digest = encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
                        AND ((req.kind = 'git_scoped_delegated_github_draft' AND j.queue = 'pipeline_git_delegated'
                                AND encode(b.provider_digest, 'hex') = j.args #>> '{github_binding,authority_digest}')
                            OR (req.kind = 'git_scoped_delegated_git_draft' AND j.queue = 'pipeline_git_branch_delegated_v2'
                                AND a.authority_source = 'git_data_source_credential' AND a.publication_mode = 'repository_credential')
                            OR (req.kind = 'git_scoped_delegated_gitlab_draft' AND j.queue = 'pipeline_gitlab_proposal_v1'
                                AND public.gitlab_proposal_authority_matches(a, j.args->'authority')))
                        AND d.organization_id = a.organization_id
                        AND encode(sha256(convert_to(d.spec_jsonb::text, 'UTF8')), 'hex') = j.args->>'draft_spec_hash'
                        AND btrim(s.source_path) = j.args->>'path'
                        AND d.branch_name = j.args->>'branch_name'
                        AND coalesce(btrim(d.base_ref), '') = coalesce(btrim(j.args->>'base_ref'), '')
                        AND coalesce(btrim(d.base_commit_sha), '') = coalesce(btrim(j.args->>'base_commit_sha'), '')
                        AND coalesce(btrim(d.branch_head_sha), '') = coalesce(btrim(j.args->>'expected_head_sha'), '')
                ))
        )) OR (req.kind IN ('git_scoped_creation_proposal', 'git_scoped_delegated_github_creation', 'git_scoped_delegated_git_creation', 'git_scoped_gitlab_creation', 'git_scoped_delegated_gitlab_creation') AND b.pipeline_id IS NULL AND EXISTS (
            SELECT 1 FROM public.pipeline_creation_proposals c WHERE c.project_id = b.project_id
                AND c.pipeline_slug = b.pipeline_slug AND c.member_id = b.member_id AND c.publish_attempt_id = b.attempt_id
                AND c.organization_id = a.organization_id AND c.status = 'publish_queued'
                AND (req.kind IN ('git_scoped_creation_proposal', 'git_scoped_gitlab_creation') OR EXISTS (
                    SELECT 1
                    FROM public.queued_delegated_authorizations q
                    JOIN public.river_job j ON j.id = q.job_id
                    JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
                        (q.grant_id, q.issuer, q.audience)
                    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) =
                        (g.grant_id, q.credential_hash)
                    WHERE q.job_id = b.delegated_job_id AND g.member_id = b.member_id AND g.user_id = u.id
                        AND g.organization_slug = a.org_slug
                        AND q.principal_id = 'member:' || b.member_id::text
                        AND q.organization_id = a.organization_id::text
                        AND q.project_id = b.project_id::text AND q.target_id = 'projects:' || b.project_id::text
                        AND q.operation_scope_key LIKE 'createPipelineProposal:%'
                        AND q.operation_scope_key = ANY(g.operation_scope_keys)
                        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
                        AND j.kind = 'pipeline_git_publish_proposal'
                        AND q.request_digest = encode(sha256(convert_to(j.args::text, 'UTF8')), 'hex')
                        AND ((req.kind = 'git_scoped_delegated_github_creation' AND j.queue = 'pipeline_git_creation_delegated_v2'
                                AND encode(b.provider_digest, 'hex') = j.args #>> '{github_binding,authority_digest}')
                            OR (req.kind = 'git_scoped_delegated_git_creation' AND j.queue = 'pipeline_git_branch_delegated_v2'
                                AND a.authority_source = 'git_data_source_credential' AND a.publication_mode = 'repository_credential')
                            OR (req.kind = 'git_scoped_delegated_gitlab_creation' AND j.queue = 'pipeline_gitlab_proposal_v1'
                                AND public.gitlab_proposal_authority_matches(a, j.args->'authority')))
                        AND c.slug = j.args->>'creation_slug' AND c.request = j.args
                ))
        ) AND NOT EXISTS (SELECT 1 FROM public.pipeline_specs s WHERE s.project_id = b.project_id
            AND s.slug = b.pipeline_slug AND s.deleted_at IS NULL)))
), resolved AS MATERIALIZED (
    SELECT pipeline_id, public.authorization_facts(org_slug::text, user_slug::text, '',
        CASE WHEN pipeline_id IS NULL THEN 'projects' ELSE 'pipelines' END,
        CASE WHEN pipeline_id IS NULL THEN project_slug ELSE pipeline_slug END,
        project_slug::text, '', '') AS facts,
        CASE WHEN pipeline_id IS NULL THEN 'pipelines:create' ELSE 'pipelines:update' END AS permission
    FROM allowed_target
)
SELECT jsonb_set(facts - 'owner_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE p IN ('*:*','pipelines:*',permission)
        AND b->>'scope_id' = CASE b->>'scope' WHEN 'organization' THEN facts->>'organization_id'
            WHEN 'project' THEN facts->>'project_id' WHEN 'resource' THEN facts->>'target_id' END
), '[]'::jsonb)) FROM resolved
WHERE pipeline_id IS NULL OR facts->>'target_id' = 'pipelines:' || pipeline_id::text;
$$;
