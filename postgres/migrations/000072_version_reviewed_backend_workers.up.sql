CREATE FUNCTION public.claim_execution_request(request_id uuid, allow_gitlab_cleanup boolean, allow_reviewed_backend boolean) RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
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
        AND (allow_reviewed_backend OR request.kind NOT IN (
            'reviewed_backend_template_bootstrap', 'reviewed_backend_template_snapshot', 'reviewed_backend_template_cleanup'
        ))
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

CREATE FUNCTION public.claim_next_execution_request(allow_gitlab_cleanup boolean, allow_reviewed_backend boolean) RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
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
          AND (allow_reviewed_backend OR request.kind NOT IN (
            'reviewed_backend_template_bootstrap', 'reviewed_backend_template_snapshot', 'reviewed_backend_template_cleanup'
        ))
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
        SELECT * FROM public.claim_execution_request(candidate_id, allow_gitlab_cleanup, allow_reviewed_backend);
        IF FOUND THEN
            RETURN;
        END IF;
    END LOOP;
END;
$$;

-- Preserve the supported job set of each previously published executor.
CREATE OR REPLACE FUNCTION public.claim_execution_request(request_id uuid, allow_gitlab_cleanup boolean)
RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT * FROM public.claim_execution_request($1, $2, false);
$$;

CREATE OR REPLACE FUNCTION public.claim_next_execution_request(allow_gitlab_cleanup boolean)
RETURNS TABLE(id uuid, organization_slug text, kind text, state text, request_ciphertext bytea, result_ciphertext bytea, deadline_at timestamp with time zone, cancel_requested_at timestamp with time zone, claim_token uuid)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT * FROM public.claim_next_execution_request($1, false);
$$;

REVOKE ALL ON FUNCTION public.claim_execution_request(uuid,boolean,boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION public.claim_next_execution_request(boolean,boolean) FROM PUBLIC;
