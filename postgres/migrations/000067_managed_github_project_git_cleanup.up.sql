ALTER TABLE public.execution_project_git_cleanup_targets
    ADD COLUMN github_token_expires_at timestamptz;

CREATE FUNCTION public.project_git_cleanup_github_binding(org_id integer, config jsonb)
RETURNS TABLE (installation_id bigint, account_id bigint, repository_id text, repository_name text)
LANGUAGE sql STABLE SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT i.installation_id, i.account_id, r.repository_id::text, r.full_name
    FROM public.github_app_installations i
    JOIN public.github_app_repositories r ON (r.organization_id, r.installation_id) = (i.organization_id, i.id)
    WHERE i.organization_id = org_id AND i.deleted_at IS NULL AND i.suspended_at IS NULL AND r.removed_at IS NULL
        AND r.repository_id::text = config #>> '{repository,id}'
        AND r.full_name = config #>> '{repository,full_name}'
        AND r.name = config #>> '{repository,name}'
        AND 'https://github.com/' || r.full_name = config #>> '{repository,web_url}'
        AND r.full_name ~ '^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+$' AND r.name NOT IN ('.', '..');
$$;

CREATE FUNCTION public.project_git_cleanup_provider_matches(source_type text, config jsonb, org_id integer, binding jsonb)
RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT CASE WHEN public.project_git_cleanup_static_remote(source_type, config) THEN
        NOT (binding ?| ARRAY['github_installation_id', 'github_account_id', 'github_repository_name', 'provider_repository_id'])
    WHEN source_type = 'github' THEN EXISTS (
        SELECT 1 FROM public.project_git_cleanup_github_binding(org_id, config) current
        WHERE current.installation_id::text = binding->>'github_installation_id'
            AND current.account_id::text = binding->>'github_account_id'
            AND current.repository_id = binding->>'provider_repository_id'
            AND current.repository_name = binding->>'github_repository_name'
    ) ELSE false END;
$$;

CREATE OR REPLACE FUNCTION public.claimed_project_git_cleanup_authorization(
    request_id uuid, claim_token uuid, job_id bigint, attempt integer, attempted_at timestamptz,
    cleanup_args jsonb, user_scope text, machine_scope text
) RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
WITH targets AS MATERIALIZED (
    SELECT t.job_id, t.attempt, t.attempted_at, org.slug AS organization_slug, org.id AS org_id,
        job.args->>'project_slug' AS project_slug, job.args AS cleanup_args,
        source.id AS source_id, source.slug AS source_slug,
        binding.grant_id, binding.issuer, binding.audience, binding.principal_id,
        binding.target_id, binding.operation_scope_key
    FROM public.execution_requests req
    JOIN public.execution_project_git_cleanup_targets t ON req.id = t.request_id
    JOIN public.river_job job ON job.id = t.job_id
    JOIN public.queued_delegated_authorizations binding ON binding.job_id = job.id AND binding.cleanup_job_id = job.id
    JOIN public.organizations org ON org.id = req.organization_id AND org.id::text = binding.organization_id
    JOIN public.data_sources source ON source.organization_id = org.id AND source.id::text = job.args->>'source_id'
    JOIN public.credentials credential ON (credential.organization_id, credential.id) = (source.organization_id, source.credential_id)
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (binding.grant_id, binding.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'delegated_project_git_cleanup' AND req.state = 'running'
        AND req.cancel_requested_at IS NULL AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND (t.job_id, t.attempt, t.attempted_at) = ($3, $4, $5) AND job.args = $6
        AND (job.attempt, job.attempted_at) = (t.attempt, t.attempted_at) AND job.state = 'running'
        AND job.kind = 'project_git_cleanup' AND job.queue = 'project_git_cleanup_delegated'
        AND NOT (job.metadata ? 'cancel_attempted_at') AND job.args->>'delegated' = 'true'
        AND job.args->>'organization_slug' = org.slug AND binding.additional_targets_digest <> ''
        AND binding.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND source.slug = job.args->>'data_source_slug' AND source.type = job.args #>> '{provider,provider}'
        AND public.project_git_cleanup_provider_matches(source.type::text, source.config, org.id, job.args->'provider')
        AND CASE WHEN job.args #>> '{provider,github_installation_id}' IS NULL THEN t.github_token_expires_at IS NULL
            ELSE t.github_token_expires_at > clock_timestamp() END
        AND source.deleted_at IS NULL AND source.is_active AND NOT source.read_only
        AND source.connection_test_revision::text = job.args->>'connection_revision'
        AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
        AND credential.id::text = job.args->>'credential_id' AND credential.updated_at = t.credential_updated_at
        AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
        AND credential.kind = 'static_secret' AND credential.credential_type = 'git' AND credential.status = 'active'
        AND credential.revoked_at IS NULL AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        -- A repository can be shared across organizations. This only tests overlap;
        -- the result never returns any other project's identity or authorization facts.
        AND NOT EXISTS (
            SELECT 1 FROM public.projects p
            CROSS JOIN LATERAL jsonb_array_elements(job.args->'files') AS file_entry(file)
            WHERE (p.pipeline_backend_data_source_id = source.id OR (
                p.pipeline_backend_repo IS NOT NULL AND public.project_git_cleanup_may_share_remote(p.pipeline_backend_repo, job.args->>'repository')
            ))
                AND p.pipeline_backend_tracked_branch = job.args->>'branch'
                AND starts_with(file->>'path', COALESCE(NULLIF(p.pipeline_backend_pipeline_dir, ''), 'pipelines') || '/')
        )
), fenced AS (
    UPDATE public.execution_project_git_cleanup_targets ledger
    SET provider_access_started_at = COALESCE(ledger.provider_access_started_at, clock_timestamp())
    FROM targets t
    WHERE ledger.job_id = t.job_id AND ledger.request_id = $1
        AND (ledger.attempt, ledger.attempted_at) = (t.attempt, t.attempted_at)
    RETURNING ledger.job_id
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN fenced USING (job_id)
    JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) = (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.organization_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = $7 AND $7 = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN fenced USING (job_id)
    JOIN public.active_mcp_oauth_machine_grants g ON (g.grant_id, g.issuer, g.audience) = (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.organization_slug AND t.principal_id = 'api_key:' || g.api_key_id::text
        AND t.operation_scope_key = $8 AND $8 = ANY(g.operation_scope_keys)
), resolved AS MATERIALIZED (
    SELECT t.org_id, t.principal_id, scoped.*
    FROM principals t CROSS JOIN LATERAL (VALUES
        ('project', t.target_id, ARRAY['*:*','projects:*','projects:delete'],
            public.queued_deleted_project_git_cleanup_facts(t.job_id, t.attempt, t.attempted_at,
                t.organization_slug::text, t.project_slug, t.user_slug::text, t.key_slug::text, t.operation_scope_key)),
        ('source', 'datasources:' || t.source_id::text, ARRAY['*:*','datasources:*','datasources:read'],
            public.authorization_facts(t.organization_slug::text, t.user_slug::text, t.key_slug::text,
                'datasources', t.source_slug::text, '', '', ''))
    ) scoped(kind, target, permissions, facts)
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE p = ANY(resolved.permissions)
), '[]'::jsonb))) FROM resolved
WHERE facts->>'target_id' = target AND facts->>'principal_id' = principal_id AND facts->>'organization_id' = org_id::text
HAVING count(*) = 2;
$$;
