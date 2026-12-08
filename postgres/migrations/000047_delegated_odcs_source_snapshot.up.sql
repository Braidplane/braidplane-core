CREATE TABLE public.execution_odcs_source_targets (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    project_id bigint NOT NULL REFERENCES public.projects(id) ON DELETE CASCADE,
    source_id bigint NOT NULL REFERENCES public.data_sources(id) ON DELETE CASCADE,
    repository text NOT NULL,
    branch text NOT NULL,
    config_digest bytea NOT NULL,
    connection_revision bigint NOT NULL,
    credential_id bigint NOT NULL,
    credential_updated_at timestamptz NOT NULL,
    grant_id bigint NOT NULL,
    credential_hash text NOT NULL,
    issuer text NOT NULL,
    audience text NOT NULL,
    principal_id text NOT NULL,
    operation_scope_key text NOT NULL,
    github_installation_id bigint,
    github_account_id bigint,
    github_token_expires_at timestamptz,
    gitlab_account_id text
);

CREATE FUNCTION public.claimed_odcs_source_authorization(
    request_id uuid, claim_token uuid, user_scope text, machine_scope text
) RETURNS jsonb
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
WITH targets AS (
    SELECT t.*, p.slug AS project_slug, source.slug AS source_slug, org.slug AS org_slug, org.id AS org_id
    FROM public.execution_requests req
    JOIN public.execution_odcs_source_targets t ON t.request_id = req.id
    JOIN public.organizations org ON org.id = req.organization_id
    JOIN public.projects p ON p.id = t.project_id AND p.organization_id = org.id
    JOIN public.data_sources source ON source.id = t.source_id AND source.organization_id = org.id
    JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    LEFT JOIN public.credential_oauth_grants oauth ON oauth.credential_id = credential.id
    JOIN public.mcp_oauth_credentials access ON (access.grant_id, access.credential_hash) = (t.grant_id, t.credential_hash)
    WHERE req.id = $1 AND req.claim_token = $2 AND req.kind = 'delegated_odcs_source_snapshot'
        AND req.state = 'running' AND req.cancel_requested_at IS NULL
        AND req.deadline_at > clock_timestamp() AND req.lease_expires_at > clock_timestamp()
        AND p.pipeline_backend_data_source_id = source.id AND p.pipeline_backend_repo = t.repository
        AND p.pipeline_backend_tracked_branch = t.branch
        AND source.deleted_at IS NULL AND source.is_active
        AND source.connection_test_revision = t.connection_revision
        AND sha256(convert_to(source.config::text, 'UTF8')) = t.config_digest
        AND credential.id = t.credential_id AND credential.updated_at = t.credential_updated_at
        AND credential.status = 'active' AND credential.revoked_at IS NULL
        AND access.kind = 'access' AND access.expires_at > clock_timestamp()
        AND (
            (source.type IN ('git', 'github', 'gitlab')
                AND (source.type = 'git' OR COALESCE(btrim(source.config #>> '{repository,id}'), '') = '')
                AND credential.kind = 'static_secret' AND credential.credential_type = 'git')
            OR (source.type = 'github' AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
                AND t.github_token_expires_at > clock_timestamp()
                AND EXISTS (SELECT 1 FROM public.github_app_installations i JOIN public.github_app_repositories r ON
                    (r.organization_id, r.installation_id) = (i.organization_id, i.id)
                    WHERE i.organization_id = org.id AND i.deleted_at IS NULL AND i.suspended_at IS NULL
                        AND i.installation_id = t.github_installation_id AND i.account_id = t.github_account_id
                        AND r.removed_at IS NULL AND r.repository_id::text = source.config #>> '{repository,id}'
                        AND r.full_name = source.config #>> '{repository,full_name}'
                        AND 'https://github.com/' || r.full_name = source.config #>> '{repository,web_url}'))
            OR (source.type = 'gitlab' AND credential.kind = 'oauth2_grant' AND oauth.provider = 'gitlab'
                AND oauth.access_token_expires_at > clock_timestamp()
                AND oauth.account->>'ID' ~ '^[1-9][0-9]*$' AND oauth.account->>'ID' = t.gitlab_account_id
                AND oauth.scopes && ARRAY['read_api','api']::text[]
                AND oauth.scopes && ARRAY['read_repository','write_repository']::text[]
                AND (source.organization_gitlab_connection_id IS NULL OR EXISTS (
                    SELECT 1 FROM public.organization_gitlab_connections connection
                    WHERE connection.id = source.organization_gitlab_connection_id
                        AND connection.organization_id = org.id AND connection.credential_id = credential.id)))
        )
), principals AS (
    SELECT t.*, g.user_slug AS user_slug, ''::text AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_user_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'member:' || g.member_id::text
        AND t.operation_scope_key = $3 AND $3 = ANY(g.operation_scope_keys)
    UNION ALL
    SELECT t.*, ''::text AS user_slug, g.api_key_slug AS key_slug
    FROM targets t JOIN public.active_mcp_oauth_machine_grants g ON (g.grant_id, g.issuer, g.audience) =
        (t.grant_id, t.issuer, t.audience)
    WHERE g.organization_slug = t.org_slug AND t.principal_id = 'api_key:' || g.api_key_id::text
        AND t.operation_scope_key = $4 AND $4 = ANY(g.operation_scope_keys)
), resolved AS MATERIALIZED (
    SELECT t.*, scoped.*
    FROM principals t CROSS JOIN LATERAL (VALUES
        ('project', 'projects:' || t.project_id::text, 'projects:*', 'projects:create',
            public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
                'projects', t.project_slug::text, '', '', '')),
        ('source', 'datasources:' || t.source_id::text, 'datasources:*', 'datasources:read',
            public.authorization_facts(t.org_slug::text, t.user_slug::text, t.key_slug::text,
                'datasources', t.source_slug::text, '', '', ''))
    ) scoped(kind, target, resource_wildcard, permission, facts)
)
SELECT jsonb_object_agg(kind, jsonb_set(facts - 'owner_slug' - 'api_key_role_slug', '{bindings}', COALESCE((
    SELECT jsonb_agg(jsonb_build_object('scope', b->'scope', 'scope_id', b->'scope_id', 'permissions', jsonb_build_array(p)))
    FROM jsonb_array_elements(facts->'bindings') b
    CROSS JOIN LATERAL jsonb_array_elements_text(b->'permissions') p
    WHERE p IN ('*:*', resolved.resource_wildcard, resolved.permission)
        AND (b->>'scope_id' = facts->>'organization_id' OR b->>'scope_id' = facts->>'target_id'
            OR (facts->'ancestor_ids') ? (b->>'scope_id'))
), '[]'::jsonb))) FROM resolved
WHERE facts->>'target_id' = target AND facts->>'principal_id' = principal_id
    AND facts->>'organization_id' = org_id::text
HAVING count(*) = 2;
$$;
REVOKE ALL ON FUNCTION public.claimed_odcs_source_authorization(uuid, uuid, text, text) FROM PUBLIC;

-- An abandoned or cancelled read cannot leave a publishable source snapshot.
CREATE OR REPLACE FUNCTION public.claim_execution_request(request_id uuid) RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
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

CREATE OR REPLACE FUNCTION public.complete_execution_request(request_id uuid, expected_claim_token uuid, result bytea, succeeded boolean) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    WITH locked AS MATERIALIZED (
        SELECT request.id
        FROM public.execution_requests AS request
        WHERE request.id = request_id AND request.state = 'running'
            AND request.claim_token = expected_claim_token
        FOR UPDATE
    ),
    completion AS MATERIALIZED (
        SELECT locked.id, clock_timestamp() AS observed_at
        FROM locked
    )
    UPDATE public.execution_requests AS request
    SET state = CASE
            WHEN request.kind IN ('proof_metadata', 'ftp_artifact_prepare', 'ftp_artifact_publish', 'ftp_artifact_read')
                AND (
                    request.cancel_requested_at IS NOT NULL
                    OR request.deadline_at <= completion.observed_at
                    OR request.lease_expires_at <= completion.observed_at
                )
                THEN 'ambiguous'
            WHEN (request.cancel_requested_at IS NOT NULL OR request.deadline_at <= NOW())
                AND request.kind IN ('connection_test', 'schema_introspection', 'transform', 'git_source_snapshot', 'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot')
                THEN 'cancelled'
            WHEN succeeded THEN 'succeeded'
            WHEN (request.cancel_requested_at IS NOT NULL OR request.deadline_at <= NOW())
                AND request.kind NOT IN ('connection_test', 'schema_introspection', 'transform', 'git_source_snapshot', 'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot')
                THEN 'ambiguous'
            ELSE 'failed'
        END,
        result_ciphertext = CASE
            WHEN request.expires_at <= completion.observed_at THEN NULL
            WHEN request.kind IN ('proof_metadata', 'ftp_artifact_prepare', 'ftp_artifact_publish', 'ftp_artifact_read')
                AND (
                    request.cancel_requested_at IS NOT NULL
                    OR request.deadline_at <= completion.observed_at
                    OR request.lease_expires_at <= completion.observed_at
                )
                THEN NULL
            WHEN (request.cancel_requested_at IS NOT NULL OR request.deadline_at <= NOW())
                AND request.kind IN ('connection_test', 'schema_introspection', 'transform', 'git_source_snapshot', 'git_branch_list', 'delegated_git_branch_list', 'delegated_odcs_source_snapshot')
                THEN NULL
            WHEN succeeded THEN result
            WHEN request.cancel_requested_at IS NOT NULL OR request.deadline_at <= NOW() THEN NULL
            ELSE result
        END,
        started_at = CASE
            WHEN request.kind = 'delegated_odcs_source_snapshot'
                AND (request.cancel_requested_at IS NOT NULL OR request.deadline_at <= NOW())
                THEN NULL
            ELSE request.started_at
        END,
        completed_at = NOW(), updated_at = NOW()
    FROM completion
    WHERE request.id = completion.id
        AND (request.kind = 'proof_metadata' OR request.lease_expires_at > completion.observed_at)
    RETURNING TRUE;
$$;
