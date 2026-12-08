-- The exact standing worker claim may own an accepted, pinned artifact consumer.
CREATE OR REPLACE VIEW public.standing_completion_job_bindings WITH (security_invoker = true) AS
SELECT job.id AS job_id, run.id AS run_id, snapshot.id AS snapshot_id, job.args AS execution_args
FROM river_job job
JOIN pipeline_runs run ON run.worker_job_id = job.id
JOIN project_environments pe ON (pe.id, pe.project_id) = (run.project_environment_id, run.project_id)
JOIN projects p ON (p.id, p.organization_id) = (pe.project_id, pe.organization_id)
JOIN organizations o ON o.id = pe.organization_id
JOIN environments e ON (e.id, e.organization_id) = (pe.environment_id, pe.organization_id)
JOIN pipeline_completion_snapshots snapshot ON (snapshot.organization_id, snapshot.project_environment_id, snapshot.child_run_slug) =
    (o.id, pe.id, run.source_root_run_slug)
WHERE job.kind = 'pipeline_run_execution'
    AND job.queue = 'pipeline_run_completion_standing_v1' AND job.max_attempts = 1
    AND job.args @> jsonb_build_object('standing_completion', true, 'completion_snapshot_id', snapshot.id)
    AND COALESCE(job.args->'delegated', 'false'::jsonb) = 'false'::jsonb
    AND (o.slug, p.slug, e.slug, run.pipeline_slug, run.run_slug) =
        (job.args->>'organization_slug', job.args->>'project_slug', job.args->>'environment_slug',
            job.args->>'pipeline_slug', job.args->>'run_slug')
    AND run.source_type = 'completion' AND run.status IN ('queued', 'running')
    AND snapshot.state = 'accepted'
    AND (snapshot.artifact_delivery_id IS NULL OR (
        jsonb_typeof(snapshot.trigger_configuration #> '{completion_config,artifact_handoff}') = 'object'
        AND snapshot.trigger_configuration #>> '{completion_config,condition}' = 'success'
        AND snapshot.trigger_configuration->>'version_policy' = 'pinned'
    ))
    AND snapshot.trigger_configuration->'standing_delegated' = 'true'::jsonb
    AND (run.pipeline_slug, run.pipeline_version_id, run.pipeline_version_spec_hash,
        run.deployment_id, run.deployment_revision, run.deployment_resolution_digest) =
        (snapshot.downstream_pipeline_slug, snapshot.selected_version_id, snapshot.selected_version_hash,
            snapshot.selected_deployment_id, snapshot.selected_deployment_revision, snapshot.selected_resolution_digest)
    AND (
        (run.source_attempt_number = 1 AND run.run_slug = snapshot.child_run_slug AND snapshot.execution_args = job.args)
        OR (run.source_attempt_number > 1 AND EXISTS (
            SELECT 1 FROM pipeline_trigger_retry_attempts retry
            WHERE (retry.project_environment_id, retry.root_run_slug, retry.run_slug, retry.attempt_number, retry.retry_of_run_slug) =
                (run.project_environment_id, run.source_root_run_slug, run.run_slug, run.source_attempt_number, run.source_retry_of_run_slug)
                AND retry.source_type = 'completion' AND retry.completion_execution_args = job.args
        ))
    );

-- A standing receipt never borrows the native editor's completion authority.
CREATE OR REPLACE FUNCTION public.ftp_artifact_completion_authority(
    request_id uuid, claim uuid, snapshot_id bigint, attempt_slug text, receipt_id uuid, query_id bigint
) RETURNS jsonb
    LANGUAGE sql VOLATILE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT jsonb_build_object(
        'completion', CASE WHEN standing.principal_id IS NOT NULL THEN standing.completion
            ELSE public.pipeline_completion_scoped_authority(s.organization_id, s.project_environment_id, s.trigger_configuration, false) END,
        'standing_scope', COALESCE(standing.operation_scope_key, ''),
        'qualified_directory', COALESCE(consumer.directory, ''),
        'standing_operation', CASE standing.related_permission WHEN 'pipeline_triggers:create' THEN 'createPipelineTrigger'
            WHEN 'pipeline_triggers:update' THEN 'updatePipelineTrigger' ELSE '' END,
        'query', public.authorization_facts(o.slug,
            CASE WHEN t.updated_by_actor_type = 'user' THEN t.updated_by_actor_slug ELSE '' END,
            CASE WHEN t.updated_by_actor_type = 'api_key' THEN t.updated_by_actor_slug ELSE '' END,
            'queries', q.slug, '', '', ds.slug)
    )
    FROM public.execution_requests r
    JOIN public.pipeline_completion_snapshots s ON s.id = ftp_artifact_completion_authority.snapshot_id AND s.organization_id = r.organization_id
    JOIN public.organizations o ON o.id = r.organization_id
    JOIN public.pipeline_triggers t ON t.project_environment_id = s.project_environment_id AND t.id = s.trigger_id
        AND t.revision = s.trigger_revision AND t.enabled AND t.completion_config->>'execution_grant_enabled' = 'true'
    JOIN public.pipeline_completion_trigger_revisions grant_record ON grant_record.organization_id = s.organization_id
        AND grant_record.project_environment_id = s.project_environment_id AND grant_record.trigger_id = s.trigger_id
        AND grant_record.revision = s.trigger_revision AND grant_record.revoked_at IS NULL
    JOIN public.pipeline_runs run ON run.project_environment_id = s.project_environment_id AND run.run_slug = ftp_artifact_completion_authority.attempt_slug
        AND run.pipeline_slug = s.downstream_pipeline_slug AND run.pipeline_version_id = s.selected_version_id
        AND run.deployment_id = s.selected_deployment_id AND run.deployment_revision = s.selected_deployment_revision
        AND run.deployment_resolution_digest = s.selected_resolution_digest AND run.source_root_run_slug = s.child_run_slug
        AND run.status = 'running' AND run.source_type = 'completion'
    JOIN public.pipeline_artifact_deliveries receipt ON receipt.id = s.artifact_delivery_id
        AND receipt.organization_id = s.organization_id AND receipt.project_environment_id = s.project_environment_id
        AND receipt.data_source_id = r.data_source_id
        AND receipt.producer_attempt_slug = s.final_attempt_run_slug
        AND receipt.sink_step_slug = s.trigger_configuration #>> '{completion_config,artifact_handoff,upstream_sink_step_slug}'
    JOIN public.pipeline_runs producer ON producer.project_environment_id = s.project_environment_id
        AND producer.run_slug = receipt.producer_attempt_slug AND producer.deployment_resolution_digest = receipt.deployment_resolution_digest
    JOIN public.pipeline_deployment_resolutions producer_plan ON producer_plan.project_environment_id = producer.project_environment_id
        AND producer_plan.project_id = producer.project_id AND producer_plan.pipeline_slug = producer.pipeline_slug
        AND producer_plan.digest = receipt.deployment_resolution_digest
    JOIN public.data_sources ds ON ds.id = r.data_source_id AND ds.organization_id = r.organization_id
    JOIN public.queries q ON q.id = ftp_artifact_completion_authority.query_id AND q.data_source_id = ds.id AND q.deleted_at IS NULL
    LEFT JOIN LATERAL (
        SELECT origin.principal_id, origin.operation_scope_key, origin.related_permission, current_policy.completion
        FROM public.execution_pipeline_connector_targets target
        JOIN public.river_job job ON job.id = target.job_id
            AND (job.attempt, job.attempted_at) = (target.completion_attempt, target.completion_attempted_at)
        CROSS JOIN LATERAL public.pipeline_connector_origins_for_run(target.job_id, target.run_id) origin
        JOIN public.credentials credential ON (credential.id, credential.organization_id) = (target.credential_id, ds.organization_id)
        CROSS JOIN LATERAL (
            SELECT public.capture_standing_completion_authority(s.organization_id, s.project_environment_id, s.trigger_id,
                s.trigger_revision, s.trigger_configuration #>> '{completion_config,upstream_pipeline_slug}',
                s.downstream_pipeline_slug) AS completion
        ) current_policy
        WHERE (target.request_id, target.run_id, target.source_id) = (r.id, run.id, ds.id)
            AND origin.related_kind = 'standing_completion' AND origin.principal_id = s.closure_authority->>'principal_id'
            AND current_policy.completion #>> '{scoped,upstream,target_id}' =
                'pipelines:' || (s.trigger_configuration->>'standing_upstream_pipeline_id')
            AND current_policy.completion #>> '{scoped,downstream,target_id}' = s.closure_authority #>> '{scoped,downstream,target_id}'
            AND current_policy.completion #>> '{scoped,downstream_read,target_id}' = s.closure_authority #>> '{scoped,downstream_read,target_id}'
            AND (credential.id, credential.updated_at) = (ds.credential_id, target.credential_revision)
            AND credential.status = 'active' AND credential.revoked_at IS NULL
            AND (ds.connection_test_revision, ds.read_only) = (target.connection_revision, target.read_only)
            AND encode(sha256(convert_to(ds.config::text, 'UTF8')), 'hex') = target.config_digest
    ) AS standing ON s.trigger_configuration->'standing_delegated' = 'true'::jsonb
    CROSS JOIN LATERAL (SELECT convert_from(s.selected_materialization, 'UTF8')::jsonb AS materialization) AS pinned
    JOIN LATERAL (
        SELECT qualification.directory
        FROM jsonb_array_elements(pinned.materialization#>'{compiled_plan,operations}') AS op
        JOIN LATERAL jsonb_array_elements(pinned.materialization->'targets') AS target ON
            target->>'role' = 'query' AND target->>'step' = op->>'step'
        LEFT JOIN LATERAL (
            SELECT storage.directory
            FROM public.project_environments pe
            JOIN public.projects project ON project.id = pe.project_id AND project.organization_id = o.id
            JOIN public.environments environment ON environment.id = pe.environment_id AND environment.organization_id = o.id
            CROSS JOIN LATERAL public.qualified_ftp_artifact_storage(o.slug, project.slug, environment.slug, ds.slug,
                target->>'binding_revision') storage
            WHERE pe.id = s.project_environment_id AND storage.environment_id = pe.id
                AND storage.config_digest = receipt.source_config_digest
                AND split_part(storage.credential_reference, '/', 2)::timestamptz = receipt.credential_updated_at
        ) qualification ON standing.principal_id IS NOT NULL
        WHERE op->>'role' = 'query' AND op->>'step' = t.completion_config#>>'{artifact_handoff,downstream_query_step_slug}'
            AND op->>'slug' = q.slug AND (op->>'revision')::timestamptz = q.updated_at
            AND op#>'{content,data}' = q.data AND target->>'data_source' = ds.slug
            AND public.artifact_endpoint_binding_current(s.project_environment_id, s.downstream_pipeline_slug, target, ds.id)
            AND (standing.principal_id IS NULL OR qualification.directory IS NOT NULL)
        LIMIT 1
    ) consumer ON true
    WHERE r.id = ftp_artifact_completion_authority.request_id AND r.claim_token = ftp_artifact_completion_authority.claim AND r.kind = 'ftp_artifact_read' AND r.state = 'running'
        AND r.cancel_requested_at IS NULL AND r.lease_expires_at > clock_timestamp() AND r.deadline_at > clock_timestamp()
        AND s.state = 'accepted' AND s.artifact_delivery_id = ftp_artifact_completion_authority.receipt_id
        AND (NOT COALESCE(s.trigger_configuration->'standing_delegated' = 'true'::jsonb, false)
            OR standing.principal_id IS NOT NULL)
        AND public.pipeline_artifact_handoffs_active()
        AND EXISTS (
            SELECT 1
            FROM jsonb_array_elements(convert_from(producer_plan.materialization, 'UTF8')::jsonb->'targets') AS target
            WHERE target->>'role' = 'sink' AND target->>'step' = receipt.sink_step_slug AND target->>'data_source' = ds.slug
              AND public.artifact_endpoint_binding_current(s.project_environment_id, producer.pipeline_slug, target, ds.id)
        );
$$;
