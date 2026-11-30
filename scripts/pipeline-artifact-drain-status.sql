-- Run as the migration owner with compatible workers still available.
WITH artifact_snapshots AS (
    SELECT id, organization_id, project_environment_id, child_run_slug, state
    FROM pipeline_completion_snapshots
    WHERE artifact_delivery_id IS NOT NULL
        OR trigger_configuration #> '{completion_config,artifact_handoff}' IS NOT NULL
), artifact_attempts AS (
    -- This includes completion retries by their root. Their pipeline run owns
    -- execution state, while the retry ledger preserves the enqueue decision.
    SELECT o.slug AS org_slug, p.slug AS project_slug, e.slug AS environment_slug, r.run_slug, r.status, r.worker_job_id
    FROM pipeline_runs r
    JOIN project_environments pe ON pe.id = r.project_environment_id
    JOIN organizations o ON o.id = pe.organization_id
    JOIN projects p ON p.id = pe.project_id
    JOIN environments e ON e.id = pe.environment_id
    LEFT JOIN pipeline_versions v ON v.id = r.pipeline_version_id
    WHERE v.spec_jsonb @> '{"steps":[{"sink":{"artifact_delivery":true}}]}'
        OR v.spec_jsonb @> '{"steps":[{"query":{"artifact_input":true}}]}'
        -- Schedule and webhook workers can select a pinned or current version
        -- after intake. If the run lacks a version, account for either choice.
        OR (r.pipeline_version_id IS NULL AND r.source_type IN ('schedule', 'webhook') AND EXISTS (
            SELECT 1 FROM pipeline_versions possible
            WHERE possible.project_id = pe.project_id AND possible.pipeline_slug = r.pipeline_slug
                AND (possible.spec_jsonb @> '{"steps":[{"sink":{"artifact_delivery":true}}]}'
                    OR possible.spec_jsonb @> '{"steps":[{"query":{"artifact_input":true}}]}')))
        OR EXISTS (SELECT 1 FROM artifact_snapshots s
            WHERE s.organization_id = pe.organization_id AND s.project_environment_id = pe.id
                AND s.child_run_slug = COALESCE(NULLIF(r.source_root_run_slug, ''), r.run_slug))
), artifact_requests AS (
    SELECT id, state, started_at FROM execution_requests
    WHERE kind IN ('ftp_artifact_prepare', 'ftp_artifact_publish', 'ftp_artifact_read')
), counts AS (
    SELECT
        COALESCE((SELECT NOT enabled FROM braidplane_admin.pipeline_artifact_activation WHERE singleton), false) AS gate_closed,
        (SELECT count(*) FROM pipeline_triggers
            WHERE trigger_type = 'completion' AND enabled AND completion_config->'artifact_handoff' IS NOT NULL) AS enabled_triggers,
        (SELECT count(*) FROM artifact_snapshots WHERE state IN ('pending', 'accepted')) AS open_snapshots,
        (SELECT count(*) FROM artifact_attempts WHERE status IN ('queued', 'running')) AS open_attempts,
        (SELECT count(*) FROM artifact_requests
            WHERE state IN ('pending', 'running') OR (state = 'cancelled' AND started_at IS NOT NULL)) AS open_requests,
        (SELECT count(*) FROM river_job j
            WHERE j.state IN ('available', 'pending', 'retryable', 'running', 'scheduled')
                AND ((j.kind = 'pipeline_run_execution' AND (
                    EXISTS (SELECT 1 FROM artifact_snapshots s WHERE s.id::text = j.args->>'completion_snapshot_id')
                    OR EXISTS (SELECT 1 FROM artifact_attempts a
                        WHERE (a.org_slug, a.project_slug, a.environment_slug, a.run_slug) =
                            (j.args->>'organization_slug', j.args->>'project_slug',
                             j.args->>'environment_slug', j.args->>'run_slug'))))
                OR EXISTS (SELECT 1 FROM artifact_attempts a WHERE a.worker_job_id = j.id)
                OR (j.kind = 'execution_request' AND EXISTS (
                    SELECT 1 FROM artifact_requests r WHERE r.id::text = j.args->>'request_id')))) AS runnable_jobs
)
SELECT *, gate_closed AND enabled_triggers = 0 AND open_snapshots = 0 AND open_attempts = 0
    AND open_requests = 0 AND runnable_jobs = 0 AS database_drained
FROM counts;
