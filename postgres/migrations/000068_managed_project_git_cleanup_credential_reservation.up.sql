ALTER TABLE public.execution_project_git_cleanup_targets
    ADD COLUMN credential_preparation_reserved boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT project_git_cleanup_credential_reservation_is_unbound
        CHECK (NOT credential_preparation_reserved OR (request_id IS NULL AND provider_access_started_at IS NULL));
