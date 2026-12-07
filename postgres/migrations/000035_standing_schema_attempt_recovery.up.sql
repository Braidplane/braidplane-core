-- The current import retains its standing job even after River removes that job.
ALTER TABLE public.data_sources
    ADD COLUMN schema_import_standing_job_id bigint CHECK (schema_import_standing_job_id > 0);
