-- A preview can inspect a source. It cannot authorize SQL, slot creation or feedback.
CREATE FUNCTION public.check_postgres_capture_preview(
    request_id uuid, expected_claim_token uuid, organization_slug text, data_source_slug text,
    expected_config jsonb, expected_credential_slug text, expected_credential_updated_at timestamptz
) RETURNS boolean
LANGUAGE sql SECURITY DEFINER
SET search_path TO 'pg_catalog'
AS $$
    SELECT EXISTS (
        SELECT 1
        FROM public.execution_requests r
        JOIN public.organizations o ON o.id = r.organization_id
        JOIN public.data_sources s ON s.id = r.data_source_id AND s.organization_id = o.id
        JOIN public.credentials c ON c.id = s.credential_id AND c.organization_id = o.id
        WHERE r.id = request_id AND r.claim_token = expected_claim_token
            AND r.kind = 'postgres_capture_preview' AND r.state = 'running'
            AND r.cancel_requested_at IS NULL AND r.deadline_at > clock_timestamp()
            AND r.expires_at > clock_timestamp() AND r.lease_expires_at > clock_timestamp()
            AND o.slug = organization_slug AND s.slug = data_source_slug
            AND s.type = 'postgres' AND s.is_active AND s.deleted_at IS NULL
            AND s.organization_gitlab_connection_id IS NULL AND s.config = expected_config
            AND c.kind = 'static_secret' AND c.credential_type = 'postgres'
            AND c.status = 'active' AND c.revoked_at IS NULL
            AND c.slug = expected_credential_slug AND c.updated_at = expected_credential_updated_at
    );
$$;

REVOKE ALL ON FUNCTION public.check_postgres_capture_preview(uuid, uuid, text, text, jsonb, text, timestamptz) FROM PUBLIC;
