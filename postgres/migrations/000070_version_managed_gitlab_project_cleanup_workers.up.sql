CREATE FUNCTION public.project_git_cleanup_job_queue(args jsonb)
RETURNS text LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT CASE WHEN args #>> '{provider,gitlab_account_id}' IS NULL
        THEN 'project_git_cleanup_delegated' ELSE 'project_git_cleanup_gitlab_delegated' END;
$$;

CREATE FUNCTION public.project_git_cleanup_request_kind(args jsonb)
RETURNS text LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT CASE WHEN args #>> '{provider,gitlab_account_id}' IS NULL
        THEN 'delegated_project_git_cleanup' ELSE 'delegated_project_gitlab_cleanup' END;
$$;

CREATE OR REPLACE FUNCTION public.queued_deleted_project_git_cleanup_facts(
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
    WHERE job.id = $1::bigint AND job.kind = 'project_git_cleanup' AND job.queue = public.project_git_cleanup_job_queue(job.args)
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
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = public.project_git_cleanup_request_kind(job.args) AND req.state = 'running'
        AND req.cancel_requested_at IS NULL AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND (t.job_id, t.attempt, t.attempted_at) = ($3, $4, $5) AND job.args = $6
        AND (job.attempt, job.attempted_at) = (t.attempt, t.attempted_at) AND job.state = 'running'
        AND job.kind = 'project_git_cleanup' AND job.queue = public.project_git_cleanup_job_queue(job.args)
        AND NOT (job.metadata ? 'cancel_attempted_at') AND job.args->>'delegated' = 'true'
        AND job.args->>'organization_slug' = org.slug AND binding.additional_targets_digest <> ''
        AND binding.request_digest = encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex')
        AND source.slug = job.args->>'data_source_slug' AND source.type = job.args #>> '{provider,provider}'
        AND CASE WHEN job.args #>> '{provider,gitlab_account_id}' IS NOT NULL THEN
            source.type = 'gitlab' AND credential.kind = 'oauth2_grant'
            AND t.github_token_expires_at IS NULL
            AND public.project_git_cleanup_gitlab_lease_matches(
                source.config, org.id, source.organization_gitlab_connection_id, credential.id, job.args->'provider', t.gitlab_token_expires_at)
        ELSE credential.kind = 'static_secret' AND credential.credential_type = 'git'
            AND t.gitlab_token_expires_at IS NULL
            AND public.project_git_cleanup_provider_matches(source.type::text, source.config, org.id, job.args->'provider')
            AND CASE WHEN job.args #>> '{provider,github_installation_id}' IS NULL
                THEN t.github_token_expires_at IS NULL ELSE t.github_token_expires_at > clock_timestamp() END
        END
        AND source.deleted_at IS NULL AND source.is_active AND NOT source.read_only
        AND CASE WHEN t.gitlab_token_expires_at IS NULL
            THEN source.connection_test_revision::text = job.args->>'connection_revision'
            ELSE source.connection_test_revision = t.gitlab_connection_revision
        END
        AND encode(sha256(convert_to(source.config::text, 'UTF8')), 'hex') = job.args #>> '{provider,config_digest}'
        AND credential.id::text = job.args->>'credential_id' AND credential.updated_at = t.credential_updated_at
        AND credential.slug = split_part(job.args #>> '{provider,credential_version}', '/', 1)
        AND credential.status = 'active'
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

-- Preserve the original claim signatures and their privileges for older executors.
CREATE FUNCTION public.claim_execution_request(request_id uuid, allow_gitlab_cleanup boolean) RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
DECLARE
    target_data_source_id BIGINT;
    target_created_at TIMESTAMPTZ;
    target_state TEXT;
    effective_concurrency_limit INTEGER;
    active_count BIGINT;
BEGIN
    SELECT request.data_source_id, request.created_at, request.state
    INTO target_data_source_id, target_created_at, target_state
    FROM public.execution_requests AS request
    WHERE request.id = request_id
        AND (allow_gitlab_cleanup OR request.kind <> 'delegated_project_gitlab_cleanup')
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    -- Pending work that can no longer run is terminalized before admission so
    -- River never acknowledges an envelope that remains queued forever.
    RETURN QUERY
    UPDATE public.execution_requests AS request
    SET state = 'cancelled',
        result_ciphertext = NULL,
        completed_at = clock_timestamp(),
        updated_at = clock_timestamp()
    WHERE request.id = request_id
      AND request.state = 'pending'
      AND (
          request.cancel_requested_at IS NOT NULL
          OR request.deadline_at <= clock_timestamp()
          OR (
              request.queue_deadline_at IS NOT NULL
              AND request.queue_deadline_at <= clock_timestamp()
          )
      )
    RETURNING request.id,
        (SELECT organization.slug::TEXT
         FROM public.organizations AS organization
         WHERE organization.id = request.organization_id),
        request.kind::TEXT,
        request.state::TEXT,
        request.request_ciphertext,
        request.result_ciphertext,
        request.deadline_at,
        request.cancel_requested_at,
        request.claim_token;
    IF FOUND THEN
        RETURN;
    END IF;

    IF target_data_source_id IS NOT NULL AND target_state = 'pending' THEN
        -- Serialize only claim decisions for this data source. The lock is
        -- released with the caller's short claim transaction.
        PERFORM data_source.id
        FROM public.data_sources AS data_source
        WHERE data_source.id = target_data_source_id
        FOR UPDATE;

        -- A later request cannot overtake an earlier live request for the same
        -- organization/data source.
        IF EXISTS (
            SELECT 1
            FROM public.execution_requests AS earlier
            WHERE earlier.data_source_id = target_data_source_id
              AND earlier.state = 'pending'
              AND earlier.cancel_requested_at IS NULL
              AND earlier.deadline_at > clock_timestamp()
              AND (
                  earlier.queue_deadline_at IS NULL
                  OR earlier.queue_deadline_at > clock_timestamp()
              )
              AND (earlier.created_at, earlier.id) < (target_created_at, request_id)
        ) THEN
            RETURN;
        END IF;

        -- The strictest live setting wins during rolling configuration changes.
        SELECT MIN(request.concurrency_limit)
        INTO effective_concurrency_limit
        FROM public.execution_requests AS request
        WHERE request.data_source_id = target_data_source_id
          AND request.state IN ('pending', 'running')
          AND request.cancel_requested_at IS NULL
          AND request.deadline_at > clock_timestamp()
          AND (
              request.state = 'running'
              OR request.queue_deadline_at IS NULL
              OR request.queue_deadline_at > clock_timestamp()
          );

        SELECT COUNT(*)
        INTO active_count
        FROM public.execution_requests AS request
        WHERE request.data_source_id = target_data_source_id
          AND request.state = 'running'
          AND request.lease_expires_at > clock_timestamp();

        IF effective_concurrency_limit IS NULL
            OR active_count >= effective_concurrency_limit THEN
            RETURN;
        END IF;
    END IF;

    RETURN QUERY
    UPDATE public.execution_requests AS request
    SET state = 'running',
        claim_token = gen_random_uuid(),
        started_at = COALESCE(request.started_at, clock_timestamp()),
        lease_expires_at = LEAST(
            request.deadline_at,
            clock_timestamp() + INTERVAL '30 seconds'
        ),
        updated_at = clock_timestamp()
    WHERE request.id = request_id
      AND request.state = 'pending'
      AND request.cancel_requested_at IS NULL
      AND request.deadline_at > clock_timestamp()
      AND (
          request.queue_deadline_at IS NULL
          OR request.queue_deadline_at > clock_timestamp()
      )
    RETURNING request.id,
        (SELECT organization.slug::TEXT
         FROM public.organizations AS organization
         WHERE organization.id = request.organization_id),
        request.kind::TEXT,
        request.state::TEXT,
        request.request_ciphertext,
        request.result_ciphertext,
        request.deadline_at,
        request.cancel_requested_at,
        request.claim_token;
    IF FOUND THEN
        RETURN;
    END IF;

    RETURN QUERY
    UPDATE public.execution_requests AS request
    SET state = 'cancelled',
        started_at = CASE WHEN request.kind = 'delegated_odcs_source_snapshot' THEN NULL ELSE request.started_at END,
        result_ciphertext = NULL,
        completed_at = clock_timestamp(),
        updated_at = clock_timestamp()
    WHERE request.id = request_id
      AND request.state = 'running'
      AND request.lease_expires_at <= clock_timestamp()
      AND request.kind IN (
          'connection_test',
          'schema_introspection',
          'transform',
          'git_source_snapshot',
          'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot'
      )
      AND (
          request.cancel_requested_at IS NOT NULL
          OR request.deadline_at <= clock_timestamp()
      )
    RETURNING request.id,
        (SELECT organization.slug::TEXT
         FROM public.organizations AS organization
         WHERE organization.id = request.organization_id),
        request.kind::TEXT,
        request.state::TEXT,
        request.request_ciphertext,
        request.result_ciphertext,
        request.deadline_at,
        request.cancel_requested_at,
        request.claim_token;
    IF FOUND THEN
        RETURN;
    END IF;

    RETURN QUERY
    UPDATE public.execution_requests AS request
    SET claim_token = gen_random_uuid(),
        lease_expires_at = LEAST(
            request.deadline_at,
            clock_timestamp() + INTERVAL '30 seconds'
        ),
        updated_at = clock_timestamp()
    WHERE request.id = request_id
      AND request.state = 'running'
      AND request.lease_expires_at <= clock_timestamp()
      AND request.kind IN (
          'connection_test',
          'schema_introspection',
          'transform',
          'git_source_snapshot',
          'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot'
      )
      AND request.cancel_requested_at IS NULL
      AND request.deadline_at > clock_timestamp()
    RETURNING request.id,
        (SELECT organization.slug::TEXT
         FROM public.organizations AS organization
         WHERE organization.id = request.organization_id),
        request.kind::TEXT,
        request.state::TEXT,
        request.request_ciphertext,
        request.result_ciphertext,
        request.deadline_at,
        request.cancel_requested_at,
        request.claim_token;
    IF FOUND THEN
        RETURN;
    END IF;

    RETURN QUERY
    UPDATE public.execution_requests AS request
    SET state = 'ambiguous',
        completed_at = clock_timestamp(),
        updated_at = clock_timestamp()
    WHERE request.id = request_id
      AND request.state = 'running'
      AND request.lease_expires_at <= clock_timestamp()
      AND request.kind NOT IN (
          'connection_test',
          'schema_introspection',
          'transform',
          'git_source_snapshot',
          'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot'
      )
    RETURNING request.id,
        (SELECT organization.slug::TEXT
         FROM public.organizations AS organization
         WHERE organization.id = request.organization_id),
        request.kind::TEXT,
        request.state::TEXT,
        request.request_ciphertext,
        request.result_ciphertext,
        request.deadline_at,
        request.cancel_requested_at,
        request.claim_token;
END;
$$;

CREATE OR REPLACE FUNCTION public.claim_execution_request(request_id uuid)
RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT * FROM public.claim_execution_request($1, false);
$$;

CREATE FUNCTION public.claim_next_execution_request(allow_gitlab_cleanup boolean) RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
DECLARE
    candidate_id UUID;
BEGIN
    FOR candidate_id IN
        SELECT request.id
        FROM public.execution_requests AS request
        WHERE (allow_gitlab_cleanup OR request.kind <> 'delegated_project_gitlab_cleanup')
          AND ((
                request.state = 'pending'
                AND (
                    request.cancel_requested_at IS NOT NULL
                    OR request.deadline_at <= clock_timestamp()
                    OR (
                        request.queue_deadline_at IS NOT NULL
                        AND request.queue_deadline_at <= clock_timestamp()
                    )
                    OR request.data_source_id IS NULL
                    OR (
                        NOT EXISTS (
                            SELECT 1
                            FROM public.execution_requests AS earlier
                            WHERE earlier.data_source_id = request.data_source_id
                              AND earlier.state = 'pending'
                              AND earlier.cancel_requested_at IS NULL
                              AND earlier.deadline_at > clock_timestamp()
                              AND (
                                  earlier.queue_deadline_at IS NULL
                                  OR earlier.queue_deadline_at > clock_timestamp()
                              )
                              AND (earlier.created_at, earlier.id)
                                  < (request.created_at, request.id)
                        )
                        AND (
                            SELECT COUNT(*)
                            FROM public.execution_requests AS active
                            WHERE active.data_source_id = request.data_source_id
                              AND active.state = 'running'
                              AND active.lease_expires_at > clock_timestamp()
                        ) < (
                            SELECT MIN(live.concurrency_limit)
                            FROM public.execution_requests AS live
                            WHERE live.data_source_id = request.data_source_id
                              AND live.state IN ('pending', 'running')
                              AND live.cancel_requested_at IS NULL
                              AND live.deadline_at > clock_timestamp()
                              AND (
                                  live.state = 'running'
                                  OR live.queue_deadline_at IS NULL
                                  OR live.queue_deadline_at > clock_timestamp()
                              )
                          )
                    )
                )
            ) OR (
                request.state = 'running'
                AND request.lease_expires_at <= clock_timestamp()
        )
        )
        ORDER BY request.created_at, request.id
        LIMIT 50
    LOOP
        RETURN QUERY
        SELECT * FROM public.claim_execution_request(candidate_id, allow_gitlab_cleanup);
        IF FOUND THEN
            RETURN;
        END IF;
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION public.claim_next_execution_request()
RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT * FROM public.claim_next_execution_request(false);
$$;

REVOKE ALL ON FUNCTION public.claim_execution_request(uuid,boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.claim_execution_request(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.claim_next_execution_request(boolean) FROM PUBLIC;
