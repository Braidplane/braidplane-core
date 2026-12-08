-- Compare alternate URL forms conservatively when checking ownership of the same files.
CREATE FUNCTION public.project_git_cleanup_may_share_remote(left_remote text, right_remote text)
RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, public, pg_temp AS $$
WITH parsed AS (
    SELECT ordinal, CASE
        WHEN remote ~* '^(https|ssh)://' THEN regexp_match(remote,
            '^(?:https|ssh)://(?:[^/@[:space:]]+@)?([a-z0-9._-]+)(?::[0-9]+)?/(.*)$', 'i')
        WHEN remote LIKE '%@%:%' THEN regexp_match(remote, '^[^/@[:space:]]+@([a-z0-9._-]+):(.*)$', 'i')
        ELSE regexp_match(remote, '^(github[.]com|gitlab[.]com)/(.*)$', 'i')
    END AS parts
    FROM (VALUES (1, btrim(left_remote)), (2, btrim(right_remote))) AS input(ordinal, remote)
), destinations AS (
    -- Ignore transport, port and path case. Git hosts can route those variants to one repository.
    -- An ambiguous path shares ownership with any path on that host.
    SELECT ordinal, NULLIF(rtrim(lower(parts[1]), '.'), '') AS host,
        CASE WHEN parts[2] !~ '[%?#[:space:]]|(^|/)([.]{1,2}|~[^/]*)(/|$)'
            AND strpos(parts[2], chr(92)) = 0 THEN
            NULLIF(regexp_replace(btrim(regexp_replace(lower(parts[2]), '/+', '/', 'g'), '/'), '[.]git$', ''), '')
        END AS path
    FROM parsed
)
SELECT COALESCE(a.host = b.host AND (a.path IS NULL OR b.path IS NULL OR a.path = b.path), true)
FROM destinations a CROSS JOIN destinations b WHERE (a.ordinal, b.ordinal) = (1, 2);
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
            WHERE (p.pipeline_backend_data_source_id = source.id OR (
                p.pipeline_backend_repo IS NOT NULL AND public.project_git_cleanup_may_share_remote(p.pipeline_backend_repo, job.args->>'repository')
            ))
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
