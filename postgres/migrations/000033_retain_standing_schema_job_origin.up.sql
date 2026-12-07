-- Keep standing provenance for the full lifetime of the child River job, even when its parent is deleted.
ALTER TABLE public.standing_preflight_schema_jobs
    DROP CONSTRAINT standing_preflight_schema_jobs_data_source_id_fkey,
    DROP CONSTRAINT standing_preflight_schema_job_pipeline_trigger_id_trigger__fkey,
    DROP CONSTRAINT standing_preflight_schema_jo_pipeline_trigger_id_trigger__fkey1;
