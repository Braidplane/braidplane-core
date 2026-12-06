-- Retain the immutable resolution selected when a pinned schedule is enabled.
-- The delegation marker must survive removal of the deployment or OAuth origin.
ALTER TABLE pipeline_trigger_delegations
    ADD COLUMN pinned_deployment_id bigint,
    ADD COLUMN pinned_deployment_revision bigint,
    ADD COLUMN pinned_resolution_digest text,
    ADD CONSTRAINT standing_schedule_pin_complete CHECK (
        num_nonnulls(pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest) = 0
        OR (num_nonnulls(pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest) = 3
            AND pinned_deployment_id > 0 AND pinned_deployment_revision > 0
            AND pinned_resolution_digest ~ '^sha256:[0-9a-f]{64}$')
    );
