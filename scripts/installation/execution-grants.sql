-- Run as the schema owner after runtime-grants.sql; login roles already exist.
BEGIN;
CREATE OR REPLACE FUNCTION pg_temp.restrict_executor_role(executor_name text, runtime_name text, migrator_name text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE executor_oid oid;
BEGIN
    SELECT oid INTO executor_oid FROM pg_roles
    WHERE rolname = executor_name AND NOT rolsuper AND NOT rolcreatedb
      AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls;
    IF executor_oid IS NULL OR executor_name IN (runtime_name, migrator_name) THEN
        RAISE EXCEPTION 'executor must be an unprivileged role distinct from runtime and migrator';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members WHERE member = executor_oid)
       OR EXISTS (SELECT 1 FROM pg_shdepend WHERE refclassid = 'pg_authid'::regclass
                  AND refobjid = executor_oid AND deptype = 'o') THEN
        RAISE EXCEPTION 'executor must have no memberships or owned objects';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = runtime_name)
       OR NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = migrator_name) THEN
        RAISE EXCEPTION 'runtime and migrator roles must already exist';
    END IF;
    IF to_regnamespace('braidplane_admin') IS NOT NULL THEN
        EXECUTE format('REVOKE ALL ON SCHEMA braidplane_admin FROM %I', executor_name);
    END IF;
END;
$$;
SELECT pg_temp.restrict_executor_role(:'executor_role', :'runtime_role', :'migrator_role');
-- Explicit grants prevent default PUBLIC function privileges from expanding the executor.
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;
-- PostgreSQL global defaults cannot be revoked by a per-schema default.
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrator_role"
    REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO :"runtime_role";
ALTER DEFAULT PRIVILEGES FOR ROLE :"migrator_role" IN SCHEMA public
    GRANT EXECUTE ON FUNCTIONS TO :"runtime_role";
REVOKE ALL ON SCHEMA public FROM :"executor_role";
GRANT USAGE ON SCHEMA public TO :"executor_role";
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM :"executor_role";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM :"executor_role";
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM :"executor_role";
-- Startup checks read only the migration identity, never tenant data.
GRANT SELECT ON public.core_schema_migrations TO :"executor_role";
GRANT EXECUTE ON FUNCTION
    public.claim_next_execution_request(),
    public.claim_next_execution_request(boolean),
    public.claim_next_execution_request(boolean, boolean),
    public.heartbeat_execution_request(uuid, uuid),
    public.complete_execution_request(uuid, uuid, bytea, boolean),
    public.claimed_proposal_authorization(uuid, uuid),
    public.claimed_proposal_refresh_authorization(uuid, uuid, text),
    public.claimed_schema_authorization(uuid, uuid, text, text),
    public.claimed_standing_schema_authorization(uuid, uuid, text, text, text, text, text, text),
    public.claimed_saved_query_authorization(uuid, uuid, text, text),
    public.claimed_git_branch_authorization(uuid, uuid, text, text),
    public.claimed_git_branch_authorization(uuid, uuid, text, text, text),
    public.claimed_odcs_source_authorization(uuid, uuid, text, text),
    public.claimed_project_git_source_authorization(uuid, uuid, text, text, text, text),
    public.claimed_project_git_cleanup_authorization(uuid, uuid, bigint, integer, timestamptz, jsonb, text, text),
    public.claimed_pipeline_connector_authorization(uuid, uuid, bigint, text, text, text, text, timestamptz, boolean, text, text),
    public.execution_request_metrics(),
    public.connector_execution_admission_metrics(),
    public.check_connector_dispatch(uuid, uuid, text, text, text, jsonb, text, timestamptz, boolean),
    public.check_reviewed_backend_dispatch(uuid, uuid),
    public.claimed_reviewed_backend_authorization(uuid, uuid),
    public.snowflake_wif_ready(text, text, text, text),
    public.begin_retained_file(uuid, uuid, text, bigint, timestamptz),
    public.append_retained_file_chunk(uuid, uuid, text, integer, integer, bytea),
    public.seal_retained_file(uuid, uuid, text, bigint, text),
    public.read_retained_file(uuid, uuid, text, uuid),
    public.read_retained_file_chunk(uuid, uuid, text, uuid, integer),
    public.discard_retained_file(uuid, uuid, text),
    public.spend_ftp_artifact_permit(uuid, uuid, uuid, text, text, jsonb, text, text, timestamptz, jsonb, text, text, bigint, text),
    public.check_ftp_artifact_read(uuid, uuid, uuid, bigint, bigint, timestamptz, jsonb, text, text, bigint, text),
    public.check_ftp_artifact_read(uuid, uuid, uuid, bigint, bigint, timestamptz, jsonb, text, text, bigint, text, bigint),
    public.ftp_artifact_completion_authority(uuid, uuid, bigint, text, uuid, bigint),
    public.check_postgres_capture_poll(uuid, uuid, uuid, uuid, text, text, jsonb, text, timestamptz, bytea),
    public.check_postgres_capture_preview(uuid, uuid, text, text, jsonb, text, timestamptz),
    public.ftp_artifact_producer_authority(uuid, uuid, bigint, text, text)
TO :"executor_role";
COMMIT;
