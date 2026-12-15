-- A logical slot is shared across databases on a primary. Never give it
-- another owner just because a worker stopped or a pipeline was deleted.
CREATE TABLE public.postgres_capture_owners (
    generation uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    system_id text NOT NULL CHECK (system_id ~ '^[1-9][0-9]{0,19}$'),
    slot_name text NOT NULL CHECK (slot_name ~ '^[a-z0-9_]{1,63}$'),
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    -- A deleted parent permanently disables reads without freeing the slot.
    project_environment_id bigint,
    pipeline_slug varchar(100) NOT NULL,
    pipeline_version_id bigint,
    data_source_id bigint,
    data_source_ref_id bigint NOT NULL,
    -- Keep the original identity even when a binding is removed and recreated.
    binding_id bigint NOT NULL,
    source_step_slug varchar(100) NOT NULL,
    -- Digest of database, timeline, publication and enrolled table layout.
    source_digest bytea NOT NULL CHECK (octet_length(source_digest) = 32),
    claim_token uuid,
    UNIQUE (system_id, slot_name),
    FOREIGN KEY (organization_id, project_id, project_environment_id)
        REFERENCES public.project_environments (organization_id, project_id, id) ON DELETE SET NULL (project_environment_id),
    FOREIGN KEY (organization_id, data_source_id)
        REFERENCES public.data_sources (organization_id, id) ON DELETE SET NULL (data_source_id),
    FOREIGN KEY (project_id, pipeline_slug, pipeline_version_id)
        REFERENCES public.pipeline_versions (project_id, pipeline_slug, id) ON DELETE SET NULL (pipeline_version_id)
);
