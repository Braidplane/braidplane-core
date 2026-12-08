CREATE TABLE public.execution_project_git_cleanup_targets (
    job_id bigint PRIMARY KEY REFERENCES public.river_job(id) ON DELETE CASCADE,
    request_id uuid UNIQUE REFERENCES public.execution_requests(id) ON DELETE SET NULL,
    attempt integer NOT NULL CHECK (attempt > 0),
    attempted_at timestamptz NOT NULL,
    credential_updated_at timestamptz NOT NULL
);

-- Keep the job binding after the execution receipt expires so it cannot submit another write.
COMMENT ON TABLE public.execution_project_git_cleanup_targets IS 'One isolated cleanup request per queued project deletion';

CREATE FUNCTION public.queued_deleted_project_git_cleanup_facts(
    job_id bigint, attempt integer, attempted_at timestamptz, organization_slug text,
    project_slug text, user_slug text, api_key_slug text, operation_scope_key text
) RETURNS jsonb LANGUAGE sql SET search_path = pg_catalog, public, pg_temp AS $$
WITH admitted AS (
    SELECT binding.organization_id, binding.principal_id, binding.target_id, binding.project_id,
        authorization_facts($4::text, $6::text,
            $7::text, '', '', '', '', '', '') AS facts
    FROM river_job job
    JOIN queued_delegated_authorizations binding ON binding.cleanup_job_id = job.id
    JOIN organizations org ON org.slug = $4 AND org.id::text = binding.organization_id
    WHERE job.id = $1::bigint AND job.kind = 'project_git_cleanup' AND job.queue = 'project_git_cleanup_delegated'
        AND job.state = 'running' AND NOT (job.metadata ? 'cancel_attempted_at')
        AND (job.attempt, job.attempted_at) = ($2::integer, $3::timestamptz)
        AND job.args->>'organization_slug' = org.slug AND job.args->>'project_slug' = $5::text
        AND binding.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND binding.operation_scope_key = $8
        AND binding.project_id <> '' AND binding.target_id = 'projects:' || binding.project_id AND binding.environment_id = ''
        AND NOT EXISTS (SELECT 1 FROM projects p WHERE p.organization_id = org.id
            AND (p.id::text = binding.project_id OR p.slug = $5::text))
), scoped_permissions AS (
    SELECT grant_row.scope,
        CASE grant_row.scope WHEN 'resource' THEN admitted.target_id ELSE admitted.project_id END AS scope_id,
        jsonb_agg(DISTINCT perm.resource || ':' || perm.action ORDER BY perm.resource || ':' || perm.action) AS permissions
    FROM admitted
    JOIN authorization_scoped_grants grant_row ON grant_row.organization_id::text = admitted.organization_id
        AND COALESCE('member:' || grant_row.member_id, 'api_key:' || grant_row.api_key_id) = admitted.principal_id
        AND grant_row.target_id::text = admitted.project_id AND grant_row.target_kind = 'projects'
        AND grant_row.scope IN ('project', 'resource')
    JOIN roles role ON (role.organization_id, role.id) = (grant_row.organization_id, grant_row.role_id) AND role.deleted_at IS NULL
    JOIN role_permissions role_perm ON role_perm.role_id = role.id
    JOIN permissions perm ON perm.id = role_perm.permission_id
    GROUP BY grant_row.scope, scope_id
)
SELECT COALESCE((
    SELECT facts || jsonb_build_object('target_id', target_id, 'project_id', project_id, 'bindings',
        (facts->'bindings') || COALESCE(
            (SELECT jsonb_agg(to_jsonb(b) ORDER BY b.scope, b.scope_id) FROM scoped_permissions b), '[]'::jsonb))
    FROM admitted WHERE facts->>'principal_id' = principal_id AND facts->>'organization_id' = organization_id
), '{}'::jsonb)::jsonb AS facts;
$$;
REVOKE ALL ON FUNCTION public.queued_deleted_project_git_cleanup_facts(bigint,integer,timestamptz,text,text,text,text,text) FROM PUBLIC;

-- The executor can only inspect the policy facts for a held execution lease and its exact River claim.
CREATE FUNCTION public.claimed_project_git_cleanup_authorization(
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
        AND source.slug = job.args->>'data_source_slug' AND source.type = 'git' AND job.args #>> '{provider,provider}' = 'git'
        AND source.deleted_at IS NULL AND source.is_active AND NOT source.read_only
        AND source.connection_test_revision::text = job.args->>'connection_revision'
        AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
        AND credential.id::text = job.args->>'credential_id' AND credential.updated_at = t.credential_updated_at
        AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
        AND credential.kind = 'static_secret' AND credential.credential_type = 'git' AND credential.status = 'active'
        AND credential.revoked_at IS NULL AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        AND NOT EXISTS (
            SELECT 1 FROM public.projects p
            CROSS JOIN LATERAL jsonb_array_elements(job.args->'files') AS file_entry(file)
            WHERE (p.pipeline_backend_data_source_id = source.id OR p.pipeline_backend_repo = job.args->>'repository')
                AND p.pipeline_backend_tracked_branch = job.args->>'branch'
                AND starts_with(file->>'path', COALESCE(NULLIF(p.pipeline_backend_pipeline_dir, ''), 'pipelines') || '/')
        )
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) = (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.organization_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = $7 AND $7 = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_machine_grants g ON (g.grant_id, g.issuer, g.audience) = (t.grant_id, t.issuer, t.audience)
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
REVOKE ALL ON FUNCTION public.claimed_project_git_cleanup_authorization(uuid,uuid,bigint,integer,timestamptz,jsonb,text,text) FROM PUBLIC;
