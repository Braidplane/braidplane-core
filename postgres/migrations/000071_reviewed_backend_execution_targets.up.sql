CREATE TABLE public.execution_reviewed_backend_targets (
    request_id uuid PRIMARY KEY REFERENCES public.execution_requests(id) ON DELETE CASCADE,
    project_id bigint,
    project_updated_at timestamptz,
    source_id bigint NOT NULL,
    source_updated_at timestamptz NOT NULL,
    connection_revision bigint NOT NULL,
    source_config_digest bytea NOT NULL,
    credential_id bigint NOT NULL,
    credential_updated_at timestamptz NOT NULL,
    CHECK ((project_id IS NULL) = (project_updated_at IS NULL))
);

CREATE FUNCTION public.check_reviewed_backend_dispatch(request_id uuid, expected_claim_token uuid)
RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
    SELECT EXISTS (
        SELECT 1
        FROM public.execution_requests AS request
        JOIN public.execution_reviewed_backend_targets AS target ON target.request_id = request.id
        JOIN public.data_sources AS source ON source.id = target.source_id AND source.organization_id = request.organization_id
        JOIN public.credentials AS credential ON credential.id = source.credential_id AND credential.organization_id = source.organization_id
        LEFT JOIN public.projects AS project ON project.id = target.project_id AND project.organization_id = request.organization_id
        LEFT JOIN public.users AS member ON member.id = request.initiating_user_id
        WHERE request.id = $1 AND request.claim_token = $2
            AND request.state = 'running' AND request.cancel_requested_at IS NULL
            AND request.deadline_at > clock_timestamp() AND request.lease_expires_at > clock_timestamp()
            AND (
                (request.kind IN ('reviewed_backend_template_bootstrap', 'reviewed_backend_template_snapshot')
                    AND member.id IS NOT NULL AND member.deleted_at IS NULL
                    AND project.id IS NOT NULL AND project.updated_at = target.project_updated_at)
                OR (request.kind = 'reviewed_backend_template_cleanup' AND target.project_id IS NULL)
            )
            AND source.type = 'github' AND source.deleted_at IS NULL AND source.is_active AND NOT source.read_only
            AND source.updated_at = target.source_updated_at AND source.connection_test_revision = target.connection_revision
            AND sha256(convert_to(source.config::text, 'UTF8')) = target.source_config_digest
            AND credential.id = target.credential_id AND credential.updated_at = target.credential_updated_at
            AND credential.kind = 'static_secret' AND credential.credential_type = 'git'
            AND credential.status = 'active' AND credential.revoked_at IS NULL
    );
$$;

REVOKE ALL ON TABLE public.execution_reviewed_backend_targets FROM PUBLIC;
REVOKE ALL ON FUNCTION public.check_reviewed_backend_dispatch(uuid, uuid) FROM PUBLIC;
