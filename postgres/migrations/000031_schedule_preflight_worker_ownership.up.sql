-- Retain the exact preflight worker ID even after River removes completed jobs.
ALTER TABLE pipeline_schedule_preflights
    ADD COLUMN worker_job_id bigint,
    ADD CONSTRAINT chk_pipeline_schedule_preflights_worker_job
        CHECK (worker_job_id > 0) NOT VALID;
