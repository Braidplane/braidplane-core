-- Keep a single digest per address, including after a purge. The scope is the
-- owning row's immutable primary key, or zero for an installation-wide key.
-- Runtime roles can write resources but cannot read or release reservations.
CREATE TABLE braidplane_admin.resource_slug_reservations (
    address bytea PRIMARY KEY
);

CREATE FUNCTION braidplane_admin.slug_address(kind text, owner_id bigint, identifier text)
RETURNS bytea LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
    SELECT sha256(convert_to(kind || '/' || owner_id::text || '/' || identifier, 'UTF8'));
$$;

CREATE FUNCTION braidplane_admin.reject_resource_rename() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    RAISE check_violation USING MESSAGE = 'resource slug and scope are immutable',
        TABLE = TG_TABLE_NAME, CONSTRAINT = 'immutable_resource_slug';
END;
$$;

-- Only an actual insert claims an address. ON CONFLICT updates, archive
-- and restore keep the old claim. The unique index also arbitrates inserts
-- racing a deletion in an older repeatable-read snapshot.
CREATE FUNCTION braidplane_admin.reserve_resource_slug() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    owner_id bigint;
    identifier text;
BEGIN
    -- Read only the key columns. Whole rows can include large run payloads.
    CASE TG_ARGV[0]
        WHEN '' THEN owner_id := 0;
        WHEN 'organization_id' THEN owner_id := NEW.organization_id;
        WHEN 'user_id' THEN owner_id := NEW.user_id;
        WHEN 'project_id' THEN owner_id := NEW.project_id;
        WHEN 'project_environment_id' THEN owner_id := NEW.project_environment_id;
        WHEN 'pipeline_spec_id' THEN owner_id := NEW.pipeline_spec_id;
        WHEN 'data_source_id' THEN owner_id := NEW.data_source_id;
        WHEN 'contract_id' THEN owner_id := NEW.contract_id;
    END CASE;
    CASE TG_ARGV[1]
        WHEN 'slug' THEN identifier := NEW.slug;
        WHEN 'environment_id' THEN identifier := NEW.environment_id::text;
        WHEN 'run_slug' THEN identifier := NEW.run_slug;
        WHEN 'validation_slug' THEN identifier := NEW.validation_slug;
        WHEN 'fire_slug' THEN identifier := NEW.fire_slug;
        WHEN 'attempt_slug' THEN identifier := NEW.attempt_slug;
    END CASE;

    INSERT INTO braidplane_admin.resource_slug_reservations (address)
    VALUES (braidplane_admin.slug_address(TG_TABLE_NAME, owner_id, identifier))
    ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        -- Use the same typed conflict as a collision with a live resource.
        RAISE unique_violation USING MESSAGE = 'resource slug is reserved',
            TABLE = TG_TABLE_NAME, CONSTRAINT = TG_ARGV[2];
    END IF;
    RETURN NULL;
END;
$$;

REVOKE ALL ON FUNCTION braidplane_admin.reserve_resource_slug() FROM PUBLIC;

-- Backend adoption can import a spec without registering refs or expanding
-- their capabilities. Reject retired names on that path too, without giving
-- the importer read access to reservations or changing existing bindings.
CREATE FUNCTION braidplane_admin.check_pipeline_ref_slugs() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    ref_slug text;
BEGIN
    FOR ref_slug IN
        SELECT DISTINCT ref.identifier
        FROM jsonb_path_query(NEW.spec_jsonb, '$.steps[*]') AS step(value)
        CROSS JOIN LATERAL (VALUES
            (step.value #>> '{query,data_source_ref}'),
            (step.value #>> '{sink,data_source_ref}')
        ) AS ref(identifier)
        WHERE ref.identifier <> ''
        ORDER BY ref.identifier
    LOOP
        PERFORM 1 FROM public.data_source_refs
        WHERE pipeline_spec_id = NEW.id AND slug = ref_slug FOR KEY SHARE;
        IF NOT FOUND AND EXISTS (
            SELECT 1 FROM braidplane_admin.resource_slug_reservations
            WHERE address = braidplane_admin.slug_address('data_source_refs', NEW.id, ref_slug)
        ) THEN
            RAISE unique_violation USING MESSAGE = 'logical data source ref slug is reserved',
                TABLE = 'data_source_refs', CONSTRAINT = 'uq_data_source_refs_pipeline_slug';
        END IF;
    END LOOP;
    RETURN NULL;
END;
$$;

REVOKE ALL ON FUNCTION braidplane_admin.check_pipeline_ref_slugs() FROM PUBLIC;
CREATE TRIGGER check_pipeline_ref_slugs AFTER INSERT OR UPDATE OF spec_jsonb ON public.pipeline_specs
FOR EACH ROW EXECUTE FUNCTION braidplane_admin.check_pipeline_ref_slugs();

-- Keep the scope, update guard, backfill and insert trigger together.
-- The additional columns pin surrogate IDs and enclosing tenant identities.
-- A trigger's target pipeline and a binding's selected source remain editable.
DO $$
DECLARE
    resource record;
    keys text;
    old_keys text;
    new_keys text;
BEGIN
    FOR resource IN SELECT * FROM (VALUES
        ('users', '', 'slug', 'id', 'users_slug_key'),
        ('organizations', '', 'slug', 'id', 'organizations_slug_key'),
        ('account_deletion_requests', '', 'slug', 'id', 'account_deletion_requests_slug_key'),
        ('personal_access_tokens', 'user_id', 'slug', 'id', 'uq_personal_access_tokens_user_slug'),
        ('roles', 'organization_id', 'slug', 'id', 'uq_organization_role_slug'),
        ('api_keys', 'organization_id', 'slug', 'id', 'uq_api_keys_org_slug'),
        ('authorization_scoped_grants', '', 'slug', 'id,organization_id', 'authorization_scoped_grants_slug_key'),
        ('organization_member_invitations', 'organization_id', 'slug', 'id', 'uq_organization_member_invitation_slug'),
        ('organization_retention_runs', 'organization_id', 'slug', 'id', 'uq_organization_retention_runs_slug'),
        ('events', 'organization_id', 'slug', 'id', 'uq_events_org_slug'),
        ('projects', 'organization_id', 'slug', 'id', 'uq_projects_org_slug'),
        ('project_repository_setups', 'organization_id', 'slug', 'authorization_id,project_id', 'project_repository_setups_pkey'),
        ('environments', 'organization_id', 'slug', 'id', 'uq_environments_org_slug'),
        ('project_environments', 'project_id', 'environment_id', 'id,organization_id', 'uq_project_environments_project_environment'),
        ('application_targets', 'project_environment_id', 'slug', 'id,organization_id,project_id', 'application_targets_active_slug'),
        ('credentials', 'organization_id', 'slug', 'id', 'uq_credentials_org_slug'),
        ('credential_oauth_installs', 'organization_id', 'slug', 'id', 'uq_credential_oauth_installs_org_slug'),
        ('data_sources', 'organization_id', 'slug', 'id', 'data_sources_organization_id_slug_key'),
        ('queries', 'data_source_id', 'slug', 'id', 'queries_data_source_id_slug_key'),
        ('query_executions', '', 'slug', 'id,query_id', 'query_executions_slug_key'),
        ('pipeline_specs', 'project_id', 'slug', 'id', 'pipeline_specs_project_id_slug_key'),
        ('pipeline_creation_proposals', 'organization_id', 'slug', 'authorization_id,project_id,pipeline_slug', 'pipeline_creation_proposals_pkey'),
        ('data_source_refs', 'pipeline_spec_id', 'slug', 'id', 'uq_data_source_refs_pipeline_slug'),
        ('pipeline_triggers', 'project_environment_id', 'slug', 'id,project_id', 'uq_pipeline_triggers_project_environment_slug'),
        ('pipeline_runs', 'project_environment_id', 'run_slug', 'id,project_id,pipeline_slug,source_environment_slug', 'pipeline_runs_project_environment_id_run_slug_key'),
        ('pipeline_schedule_fires', 'project_environment_id', 'fire_slug', 'id,pipeline_slug', 'pipeline_schedule_fires_project_environment_id_fire_slug_key'),
        ('pipeline_trigger_retry_attempts', 'project_environment_id', 'attempt_slug', 'id,pipeline_slug,run_slug', 'pipeline_trigger_retry_attemp_project_environment_id_attemp_key'),
        ('pipeline_webhook_deliveries', 'project_environment_id', 'run_slug', 'id,organization_id,project_id,pipeline_slug', 'uq_pipeline_webhook_deliveries_environment_run'),
        ('pipeline_validation_results', 'project_environment_id', 'validation_slug', 'id,project_id,pipeline_slug', 'uq_pipeline_validation_results_project_environment_slug'),
        ('pipeline_run_recency_episodes', '', 'slug', 'id,expectation_id', 'pipeline_run_recency_episodes_slug_key'),
        ('drift_impact_reports', '', 'slug', 'id,pipeline_spec_id,data_source_id', 'drift_impact_reports_slug_key'),
        ('alert_destinations', 'organization_id', 'slug', 'id', 'uq_alert_destinations_org_slug'),
        ('alert_policies', 'organization_id', 'slug', 'id', 'uq_alert_policies_org_slug'),
        ('alert_delivery_attempts', '', 'slug', 'id,organization_id', 'uq_alert_delivery_attempts_slug'),
        ('notification_connections', 'organization_id', 'slug', 'id', 'notification_connections_organization_id_slug_key'),
        ('notification_records', 'organization_id', 'slug', 'id', 'uq_notification_records_org_slug'),
        ('proof_receipts', 'organization_id', 'slug', 'id,project_id,project_environment_id', 'uq_proof_receipts_org_slug'),
        ('proof_change_candidates', 'organization_id', 'slug', 'id', 'uq_proof_change_candidates_org_slug'),
        ('proof_observation_jobs', 'organization_id', 'slug', 'id,project_id,project_environment_id', 'proof_observation_jobs_organization_id_slug_key'),
        ('proof_observation_reviews', 'organization_id', 'slug', 'project_id,project_environment_id', 'proof_observation_reviews_pkey'),
        ('odcs_contracts', 'project_id', 'slug', 'id,organization_id', 'uq_odcs_contracts_slug'),
        ('odcs_contract_revisions', 'contract_id', 'slug', 'id,organization_id,project_id', 'uq_odcs_revisions_slug'),

        -- These projections, definition members and relationships can be
        -- rebuilt under their owning resource. They have no independent claim.
        ('pipeline_references', 'project_id', 'slug', 'id', NULL),
        ('query_parameters', 'query_id', 'slug', 'id', NULL),
        ('schema_metadata', 'data_source_id', 'slug', 'id', NULL),
        ('data_source_bindings', 'project_environment_id', 'data_source_ref_id', 'id,organization_id,project_id,pipeline_spec_id', NULL),
        ('pipeline_versions', 'project_id', 'pipeline_slug', 'id', NULL),
        ('pipeline_drafts', 'project_id', 'pipeline_slug', 'id,organization_id,member_id', NULL),
        ('pipeline_compiled_plans', 'project_id', 'pipeline_slug', 'id', NULL),
        ('pipeline_deployments', 'project_environment_id', 'pipeline_slug', 'id,project_id', NULL),
        ('pipeline_deployment_resolutions', 'project_environment_id', 'pipeline_slug', 'id,project_id', NULL),
        ('pipeline_checkpoint', 'project_environment_id', 'run_slug', 'id', NULL),
        ('pipeline_checkpoint_files', 'checkpoint_id', 'step_slug', NULL, NULL),
        ('pipeline_execution_controls', 'project_environment_id', 'pipeline_slug', 'project_id', NULL),
        ('pipeline_incremental_checkpoint_locks', 'project_environment_id', 'pipeline_slug', 'id,project_id,source_step_slug', NULL),
        ('pipeline_incremental_checkpoints', 'project_environment_id', 'pipeline_slug', 'id,project_id,source_step_slug', NULL),
        ('pipeline_run_recency_expectations', 'project_environment_id', 'pipeline_slug', 'id', NULL),
        ('pipeline_run_recency_successes', 'project_environment_id', 'pipeline_slug', 'deployment_id,deployment_revision', NULL),
        ('pipeline_run_logical_closures', 'project_environment_id', 'root_run_slug', 'id,organization_id,final_attempt_run_slug', NULL),
        ('pipeline_run_terminal_obligations', 'project_environment_id', 'attempt_run_slug', 'id,organization_id,root_run_slug', NULL),
        ('pipeline_artifact_deliveries', 'project_environment_id', 'producer_attempt_slug', 'id,organization_id,project_id,sink_step_slug', NULL),
        ('pipeline_sink_effects', 'project_environment_id', 'run_slug', 'id,sink_step_slug', NULL)
    ) AS r(relation_name, scope_column, slug_column, extra_columns, conflict_name)
    LOOP
        keys := concat_ws(',', NULLIF(resource.scope_column, ''), resource.slug_column, resource.extra_columns);
        old_keys := 'OLD.' || replace(keys, ',', ',OLD.');
        new_keys := 'NEW.' || replace(keys, ',', ',NEW.');
        EXECUTE format(
            'CREATE TRIGGER immutable_resource_slug AFTER UPDATE OF %s ON public.%I
             FOR EACH ROW WHEN ((%s) IS DISTINCT FROM (%s))
             EXECUTE FUNCTION braidplane_admin.reject_resource_rename()',
            keys, resource.relation_name, old_keys, new_keys);

        -- Drafts can be incomplete. If a spec supplies an identity, it must
        -- agree with the address, even for an internal JSON-only write.
        IF resource.relation_name IN ('pipeline_specs', 'pipeline_drafts', 'pipeline_versions') THEN
            EXECUTE format(
                'CREATE TRIGGER check_pipeline_spec_slug AFTER INSERT OR UPDATE OF spec_jsonb ON public.%I
                 FOR EACH ROW WHEN ((NEW.spec_jsonb #>> ''{metadata,slug}'') <> NEW.%I)
                 EXECUTE FUNCTION braidplane_admin.reject_resource_rename()',
                resource.relation_name, resource.slug_column);
        END IF;

        IF resource.conflict_name IS NOT NULL THEN
            EXECUTE format(
                'CREATE TRIGGER reserve_resource_slug AFTER INSERT ON public.%I
                 FOR EACH ROW EXECUTE FUNCTION braidplane_admin.reserve_resource_slug(%L, %L, %L)',
                resource.relation_name, resource.scope_column, resource.slug_column, resource.conflict_name);

            -- Archived roles and retired application targets may already
            -- share a slug. Preserve every row and reserve the address once.
            EXECUTE format(
                'INSERT INTO braidplane_admin.resource_slug_reservations (address)
                 SELECT braidplane_admin.slug_address(%L, %s, %I::text) FROM public.%I
                 ON CONFLICT DO NOTHING',
                resource.relation_name, COALESCE(NULLIF(resource.scope_column, ''), '0'),
                resource.slug_column, resource.relation_name);
        END IF;
    END LOOP;
END;
$$;

-- Recover addresses that outlived their rows before this migration. Use the
-- parent's tenant as well as its slug. A composite event entity_slug is not
-- the resource slug for a ref, trigger or run.
-- A committed delete may still be waiting for its event worker. Treat the
-- pending payload exactly like the event, without claiming the event's own
-- slug before the worker can write it.
WITH audit_events AS NOT MATERIALIZED (
    SELECT organization_id, actor_type, actor_slug, entity_type, entity_slug, action, metadata
    FROM public.events
    UNION ALL
    SELECT o.id, job.args->>'actor_type', job.args->>'actor_slug',
           job.args->>'entity_type', job.args->>'entity_slug', job.args->>'action', job.args->'metadata'
    FROM public.river_job job
    JOIN public.organizations o ON o.slug = job.args->>'org_slug'
    WHERE job.kind = 'event_record'
), retained(kind, owner_id, identifier) AS (
    SELECT 'users', 0, target_user_slug FROM public.instance_admin_audits
    UNION ALL
    SELECT observed.kind, observed.owner_id, observed.identifier
    FROM audit_events e
    CROSS JOIN LATERAL (VALUES
        ('users', 0, CASE WHEN e.actor_type = 'user' THEN e.actor_slug END),
        ('api_keys', e.organization_id, CASE WHEN e.actor_type = 'api_key' THEN e.actor_slug END),
        ('query_executions', 0, CASE WHEN e.entity_type = 'query_execution' THEN e.entity_slug END),
        ('proof_receipts', e.organization_id, e.metadata->>'proof_receipt_slug'),
        ('proof_observation_jobs', e.organization_id, e.metadata->>'proof_observation_job_slug'),
        ('projects', e.organization_id, CASE WHEN e.entity_type = 'project' AND e.action = 'delete' THEN e.entity_slug END),
        ('api_keys', e.organization_id, CASE WHEN e.entity_type = 'api_key' AND e.action = 'delete' THEN e.entity_slug END),
        ('alert_destinations', e.organization_id, CASE WHEN e.entity_type = 'alert_destination' AND e.action = 'delete' THEN e.entity_slug END),
        ('alert_policies', e.organization_id, CASE WHEN e.entity_type = 'alert_policy' AND e.action = 'delete' THEN e.entity_slug END)
    ) AS observed(kind, owner_id, identifier)
    WHERE observed.identifier IS NOT NULL
    UNION ALL
    SELECT 'projects', o.id, job.args->>'project_slug'
    FROM public.river_job job
    JOIN public.organizations o ON o.slug = job.args->>'organization_slug'
    WHERE job.kind = 'project_git_cleanup'
    UNION ALL
    SELECT 'queries', d.id, e.entity_slug
    FROM audit_events e
    JOIN public.data_sources d ON d.organization_id = e.organization_id AND d.slug = e.metadata->>'data_source_slug'
    WHERE e.entity_type = 'query' AND e.action = 'purge'
    UNION ALL
    SELECT 'data_source_refs', s.id, e.metadata->>'data_source_ref_slug'
    FROM audit_events e
    JOIN public.projects p ON p.organization_id = e.organization_id AND p.slug = e.metadata->>'project_slug'
    JOIN public.pipeline_specs s ON s.project_id = p.id AND s.slug = e.metadata->>'pipeline_slug'
    WHERE e.entity_type = 'data_source_ref' AND e.action = 'delete'
    UNION ALL
    SELECT CASE e.entity_type WHEN 'pipeline_run' THEN 'pipeline_runs' ELSE 'pipeline_triggers' END,
           pe.id, CASE e.entity_type WHEN 'pipeline_run' THEN e.metadata->>'pipeline_run_slug' ELSE e.metadata->>'trigger_slug' END
    FROM audit_events e
    JOIN public.projects p ON p.organization_id = e.organization_id AND p.slug = e.metadata->>'project_slug'
    JOIN public.environments env ON env.organization_id = e.organization_id AND env.slug = e.metadata->>'environment_slug'
    JOIN public.project_environments pe ON pe.project_id = p.id AND pe.environment_id = env.id
    WHERE e.entity_type = 'pipeline_run' OR (e.entity_type = 'pipeline_trigger' AND e.action = 'delete')
    UNION ALL
    SELECT 'pipeline_triggers', project_environment_id, trigger_slug FROM public.pipeline_completion_trigger_revisions
    UNION ALL
    SELECT 'pipeline_runs', project_environment_id, root_run_slug FROM public.pipeline_run_logical_closures
    UNION ALL
    SELECT 'pipeline_runs', project_environment_id, final_attempt_run_slug FROM public.pipeline_run_logical_closures
    UNION ALL
    SELECT 'pipeline_runs', project_environment_id, root_run_slug FROM public.pipeline_run_terminal_obligations
    UNION ALL
    SELECT 'pipeline_runs', project_environment_id, attempt_run_slug FROM public.pipeline_run_terminal_obligations
)
INSERT INTO braidplane_admin.resource_slug_reservations (address)
SELECT braidplane_admin.slug_address(kind, owner_id, identifier)
FROM retained WHERE identifier <> ''
ON CONFLICT DO NOTHING;
