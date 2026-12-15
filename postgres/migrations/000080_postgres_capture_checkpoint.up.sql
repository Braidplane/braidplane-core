-- Keep one complete encrypted batch per generation. Removing the binding
-- drops the payload, while the independent slot reservation survives.
ALTER TABLE public.postgres_capture_owners
    ADD UNIQUE (organization_id, generation, binding_id);

CREATE TABLE public.postgres_capture_checkpoints (
    generation uuid PRIMARY KEY,
    organization_id integer NOT NULL,
    binding_id bigint NOT NULL REFERENCES public.data_source_bindings (id) ON DELETE CASCADE,
    -- Network byte order preserves unsigned LSN ordering above 2^63.
    end_lsn bytea NOT NULL CHECK (octet_length(end_lsn) = 8),
    ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) BETWEEN 29 AND 16777216),
    FOREIGN KEY (organization_id, generation, binding_id)
        REFERENCES public.postgres_capture_owners (organization_id, generation, binding_id)
);
