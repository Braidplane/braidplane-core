-- Bind each schema import to one standing preflight and its exact persisted job payload.
CREATE TABLE standing_preflight_schema_jobs (
    job_id bigint PRIMARY KEY REFERENCES river_job(id) ON DELETE CASCADE,
    pipeline_trigger_id bigint NOT NULL,
    trigger_revision bigint NOT NULL,
    scheduled_fire_at timestamptz NOT NULL,
    preflight_job_id bigint NOT NULL CHECK (preflight_job_id > 0),
    data_source_id bigint NOT NULL REFERENCES data_sources(id) ON DELETE CASCADE,
    request_digest bytea NOT NULL CHECK (octet_length(request_digest) = 32),
    FOREIGN KEY (pipeline_trigger_id, trigger_revision, scheduled_fire_at)
        REFERENCES pipeline_schedule_preflights(pipeline_trigger_id, trigger_revision, scheduled_fire_at) ON DELETE CASCADE,
    FOREIGN KEY (pipeline_trigger_id, trigger_revision)
        REFERENCES pipeline_trigger_delegations(pipeline_trigger_id, trigger_revision) ON DELETE CASCADE,
    UNIQUE (pipeline_trigger_id, trigger_revision, scheduled_fire_at, data_source_id)
);
