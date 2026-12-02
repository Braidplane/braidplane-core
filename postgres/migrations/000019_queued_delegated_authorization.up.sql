CREATE TABLE queued_delegated_authorizations (
    job_id bigint PRIMARY KEY,
    cleanup_job_id bigint REFERENCES river_job(id) ON DELETE CASCADE,
    webhook_delivery_id bigint REFERENCES pipeline_webhook_deliveries(id) ON DELETE CASCADE,
    grant_id bigint NOT NULL,
    credential_hash text NOT NULL CHECK (length(credential_hash) = 64),
    issuer text NOT NULL,
    audience text NOT NULL,
    principal_id text NOT NULL,
    organization_id text NOT NULL,
    target_id text NOT NULL,
    project_id text NOT NULL,
    environment_id text NOT NULL,
    additional_targets_digest text NOT NULL,
    operation_scope_key text NOT NULL,
    request_digest text NOT NULL CHECK (length(request_digest) = 64),
    CONSTRAINT queued_delegated_authorization_owner CHECK (
        (cleanup_job_id IS NOT NULL AND cleanup_job_id = job_id AND webhook_delivery_id IS NULL)
        OR (cleanup_job_id IS NULL AND webhook_delivery_id IS NOT NULL)
    )
);

CREATE INDEX queued_delegated_authorizations_cleanup_job
    ON queued_delegated_authorizations (cleanup_job_id) WHERE cleanup_job_id IS NOT NULL;
CREATE INDEX queued_delegated_authorizations_webhook_delivery
    ON queued_delegated_authorizations (webhook_delivery_id) WHERE webhook_delivery_id IS NOT NULL;

ALTER TABLE pipeline_webhook_deliveries
    ADD COLUMN delegated_replay_job_id bigint,
    ADD COLUMN delegated_replay_actor jsonb,
    ADD COLUMN delegated_finalization_job_id bigint,
    ADD CONSTRAINT pipeline_webhook_replay_authority_pair
        CHECK ((delegated_replay_job_id IS NULL) = (delegated_replay_actor IS NULL)) NOT VALID;

ALTER TABLE proof_receipts
    ADD COLUMN delegated_publication_job_id bigint,
    ADD CONSTRAINT proof_receipts_delegated_publication_job_id
        CHECK (delegated_publication_job_id >= 0) NOT VALID;

CREATE FUNCTION exclude_rejected_delegated_webhook_obligations() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $$
BEGIN
    UPDATE public.pipeline_run_terminal_obligations
    SET excluded = true, exclusion_reason = 'delegated_webhook_rejected'
    WHERE organization_id = NEW.organization_id
        AND project_environment_id = NEW.project_environment_id
        AND root_run_slug = NEW.run_slug
        AND source_type = 'webhook'
        AND NOT excluded AND resolved_at IS NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER pipeline_webhook_exclude_rejected_obligations
    AFTER UPDATE OF status ON pipeline_webhook_deliveries
    FOR EACH ROW WHEN (NEW.status = 'rejected' AND OLD.status <> 'rejected' AND NEW.delegated_replay_job_id IS NOT NULL)
    EXECUTE FUNCTION exclude_rejected_delegated_webhook_obligations();
