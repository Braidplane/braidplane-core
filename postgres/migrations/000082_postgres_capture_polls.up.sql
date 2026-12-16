-- Only the runtime can associate a queued poll with an enrolled generation.
-- Queue expiry removes this association without releasing a replication slot.
CREATE TABLE public.postgres_capture_polls (
    request_id uuid PRIMARY KEY,
    organization_id integer NOT NULL,
    generation uuid NOT NULL,
    binding_id bigint NOT NULL,
    checkpoint_end bytea NOT NULL CHECK (octet_length(checkpoint_end) = 8),
    FOREIGN KEY (request_id, organization_id)
        REFERENCES public.execution_requests (id, organization_id) ON DELETE CASCADE,
    FOREIGN KEY (organization_id, generation, binding_id)
        REFERENCES public.postgres_capture_owners (organization_id, generation, binding_id)
);

-- A poll may inspect the source while the reader is idle. After the runtime
-- claims the reader, only that reader token can pass the same check.
CREATE FUNCTION public.check_postgres_capture_poll(
    expected_request uuid, expected_claim uuid, expected_generation uuid, expected_reader uuid,
    expected_org text, expected_source text, expected_config jsonb,
    expected_credential text, expected_revision timestamptz, expected_digest bytea
) RETURNS boolean
LANGUAGE sql SECURITY DEFINER
SET search_path TO 'pg_catalog'
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM public.execution_requests r
        JOIN public.postgres_capture_polls q ON q.request_id = r.id AND q.organization_id = r.organization_id
        JOIN public.postgres_capture_owners o ON o.generation = q.generation
            AND o.organization_id = q.organization_id AND o.binding_id = q.binding_id
        JOIN public.postgres_capture_checkpoints k ON k.generation = o.generation
            AND k.organization_id = o.organization_id AND k.binding_id = o.binding_id
        JOIN public.organizations org ON org.id = o.organization_id
        JOIN public.data_source_bindings b ON b.id = o.binding_id AND b.organization_id = org.id
            AND b.project_environment_id = o.project_environment_id
            AND b.data_source_ref_id = o.data_source_ref_id AND b.data_source_id = o.data_source_id
        JOIN public.pipeline_specs p ON p.id = b.pipeline_spec_id AND p.slug = o.pipeline_slug
        JOIN public.project_environments pe ON pe.id = b.project_environment_id
        JOIN public.environments e ON e.id = pe.environment_id
        JOIN public.data_sources s ON s.id = b.data_source_id AND s.organization_id = org.id
        JOIN public.credentials c ON c.id = s.credential_id AND c.organization_id = org.id
        WHERE r.id = expected_request AND r.claim_token = expected_claim
            AND r.kind = 'postgres_capture_poll' AND r.state = 'running'
            AND r.cancel_requested_at IS NULL AND r.deadline_at > clock_timestamp()
            AND r.expires_at > clock_timestamp() AND r.lease_expires_at > clock_timestamp()
            AND o.generation = expected_generation AND o.source_digest = expected_digest
            AND o.claim_token IS NOT DISTINCT FROM expected_reader
            AND o.pipeline_version_id IS NOT NULL AND k.end_lsn = q.checkpoint_end
            AND p.deleted_at IS NULL AND pe.deleted_at IS NULL AND e.deleted_at IS NULL
            AND org.slug = expected_org AND s.id = r.data_source_id AND s.slug = expected_source
            AND s.type = 'postgres' AND s.is_active AND s.deleted_at IS NULL
            AND s.organization_gitlab_connection_id IS NULL AND s.config = expected_config
            AND c.kind = 'static_secret' AND c.credential_type = 'postgres'
            AND c.status = 'active' AND c.revoked_at IS NULL
            AND c.slug = expected_credential AND c.updated_at = expected_revision
    );
$$;

REVOKE ALL ON FUNCTION public.check_postgres_capture_poll(uuid, uuid, uuid, uuid, text, text, jsonb, text, timestamptz, bytea) FROM PUBLIC;
