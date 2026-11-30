-- This database fence remains installed when application binaries are downgraded.
CREATE TABLE braidplane_admin.pipeline_artifact_activation (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    enabled boolean NOT NULL DEFAULT false
);

INSERT INTO braidplane_admin.pipeline_artifact_activation DEFAULT VALUES;
REVOKE ALL ON TABLE braidplane_admin.pipeline_artifact_activation FROM PUBLIC;

-- SHARE serializes closure and artifact admission with the administrator's update.
-- Absence fails closed and an ordinary completion never needs this lock.
CREATE FUNCTION public.pipeline_artifact_handoffs_active() RETURNS boolean
    LANGUAGE sql VOLATILE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT COALESCE((
        SELECT enabled FROM braidplane_admin.pipeline_artifact_activation WHERE singleton FOR SHARE
    ), false);
$$;

REVOKE ALL ON FUNCTION public.pipeline_artifact_handoffs_active() FROM PUBLIC;

-- Catalog 15 only produced FTP CSV receipts. Set those values for existing
-- rows, then require each writer to declare the artifact it actually produced.
ALTER TABLE public.pipeline_artifact_deliveries
    ADD COLUMN storage_kind text NOT NULL DEFAULT 'ftp' CHECK (storage_kind <> ''),
    ADD COLUMN artifact_format text NOT NULL DEFAULT 'csv' CHECK (artifact_format <> '');
ALTER TABLE public.pipeline_artifact_deliveries
    ALTER COLUMN storage_kind DROP DEFAULT,
    ALTER COLUMN artifact_format DROP DEFAULT;

CREATE FUNCTION public.reject_artifact_delivery_kind_rewrite() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'public'
    AS $$
BEGIN
    RAISE EXCEPTION 'artifact storage kind and format are immutable' USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER reject_artifact_delivery_kind_rewrite
    BEFORE UPDATE OF storage_kind, artifact_format ON public.pipeline_artifact_deliveries
    FOR EACH ROW WHEN ((OLD.storage_kind, OLD.artifact_format) IS DISTINCT FROM (NEW.storage_kind, NEW.artifact_format))
    EXECUTE FUNCTION public.reject_artifact_delivery_kind_rewrite();

ALTER TABLE public.pipeline_completion_snapshots
    ADD COLUMN artifact_delivery_id uuid,
    ADD CONSTRAINT pipeline_completion_artifact_receipt_fkey
        FOREIGN KEY (organization_id, project_environment_id, artifact_delivery_id)
        REFERENCES public.pipeline_artifact_deliveries (organization_id, project_environment_id, id)
        DEFERRABLE INITIALLY DEFERRED;

CREATE INDEX pipeline_completion_artifact_receipt_idx
    ON public.pipeline_completion_snapshots (organization_id, project_environment_id, artifact_delivery_id)
    WHERE artifact_delivery_id IS NOT NULL;

CREATE OR REPLACE FUNCTION public.reject_pipeline_completion_snapshot_rewrite() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (OLD.state IN ('refused', 'completed') AND ROW(NEW.state, NEW.decision_reason, NEW.completed_at)
        IS DISTINCT FROM ROW(OLD.state, OLD.decision_reason, OLD.completed_at))
       OR (OLD.child_run_slug IS NOT NULL AND NEW.child_run_slug IS DISTINCT FROM OLD.child_run_slug)
       OR ROW(NEW.organization_id, NEW.project_environment_id, NEW.closure_id, NEW.trigger_id, NEW.trigger_revision,
           NEW.trigger_slug, NEW.root_run_slug, NEW.final_attempt_run_slug, NEW.downstream_pipeline_slug,
           NEW.selected_version_id, NEW.selected_version_hash, NEW.selected_deployment_revision,
           NEW.selected_resolution_digest, NEW.causal_depth, NEW.created_at)
       IS DISTINCT FROM
       ROW(OLD.organization_id, OLD.project_environment_id, OLD.closure_id, OLD.trigger_id, OLD.trigger_revision,
           OLD.trigger_slug, OLD.root_run_slug, OLD.final_attempt_run_slug, OLD.downstream_pipeline_slug,
           OLD.selected_version_id, OLD.selected_version_hash, OLD.selected_deployment_revision,
           OLD.selected_resolution_digest, OLD.causal_depth, OLD.created_at)
       OR NEW.artifact_delivery_id IS DISTINCT FROM OLD.artifact_delivery_id
       OR ROW(NEW.selected_materialization, NEW.trigger_configuration, NEW.closure_authority)
           IS DISTINCT FROM ROW(OLD.selected_materialization, OLD.trigger_configuration, OLD.closure_authority) THEN
        RAISE EXCEPTION 'completion execution identity is immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION public.snapshot_pipeline_completion_targets() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE source_run pipeline_runs%ROWTYPE;
        target_trigger pipeline_triggers%ROWTYPE;
        target_version pipeline_versions%ROWTYPE;
        deployment pipeline_deployments%ROWTYPE;
        resolution pipeline_deployment_resolutions%ROWTYPE;
        protected_target BOOLEAN;
        refusal TEXT;
        depth_value INTEGER;
        authority_value JSONB;
        ancestors TEXT[];
        artifact_id uuid;
        binding jsonb;
        requires_artifact boolean;
BEGIN
    SELECT run.* INTO source_run FROM pipeline_runs run
    WHERE run.project_environment_id = NEW.project_environment_id
        AND run.run_slug = NEW.final_attempt_run_slug AND run.status = NEW.status;
    IF NOT FOUND THEN RETURN NEW; END IF;
    -- Run inserts already hold foreign-key key-share locks on this row.
    SELECT e.protected INTO protected_target FROM project_environments pe
    JOIN environments e ON e.id = pe.environment_id AND e.deleted_at IS NULL
    WHERE pe.id = NEW.project_environment_id AND pe.deleted_at IS NULL
    FOR NO KEY UPDATE OF pe;
    IF NOT FOUND THEN RETURN NEW; END IF;
    SELECT parent.ancestor_pipeline_slugs || source_run.pipeline_slug::text INTO ancestors
    FROM pipeline_completion_snapshots parent
    WHERE parent.organization_id = NEW.organization_id AND parent.project_environment_id = NEW.project_environment_id
        AND parent.child_run_slug = NEW.root_run_slug;
    IF ancestors IS NULL THEN ancestors := ARRAY[source_run.pipeline_slug::text]; END IF;
    depth_value := cardinality(ancestors);
    FOR target_trigger IN SELECT pt.* FROM pipeline_triggers pt
        WHERE pt.project_environment_id = NEW.project_environment_id AND pt.trigger_type = 'completion'
            AND pt.completion_config->>'upstream_pipeline_slug' = source_run.pipeline_slug
            AND pt.completion_config->>'condition' = CASE NEW.status WHEN 'succeeded' THEN 'success' ELSE 'final_failure' END
        ORDER BY pt.id
    LOOP
        refusal := NULL;
        deployment := NULL;
        target_version := NULL;
        resolution := NULL;
        authority_value := NULL;
        artifact_id := NULL;
        binding := target_trigger.completion_config->'artifact_handoff';
        IF NOT target_trigger.enabled THEN refusal := 'trigger_disabled';
        ELSIF NOT (target_trigger.completion_config->>'execution_grant_enabled')::boolean THEN refusal := 'grant_revoked';
        ELSIF protected_target THEN refusal := 'protected_environment';
        ELSIF depth_value > 8 THEN refusal := 'causal_depth_exceeded';
        ELSIF target_trigger.pipeline_slug = ANY(ancestors) THEN refusal := 'ancestor_pipeline_repeated';
        ELSE
            SELECT pd.* INTO deployment FROM pipeline_deployments pd
            WHERE pd.project_environment_id = NEW.project_environment_id AND pd.pipeline_slug = target_trigger.pipeline_slug;
            IF NOT FOUND THEN refusal := 'deployment_missing';
            ELSE
                SELECT pv.* INTO target_version FROM pipeline_versions pv
                WHERE pv.project_id = target_trigger.project_id AND pv.pipeline_slug = target_trigger.pipeline_slug
                    AND pv.id = CASE target_trigger.version_policy WHEN 'pinned' THEN target_trigger.pinned_pipeline_version_id ELSE deployment.current_version_id END;
                IF NOT FOUND THEN refusal := 'selected_version_missing';
                ELSE
                    -- A pinned version requires its own persisted materialization;
                    -- it cannot borrow a different version's current resolution.
                    SELECT dr.* INTO resolution FROM pipeline_deployment_resolutions dr
                    JOIN pipeline_compiled_plans cp ON cp.project_id = dr.project_id
                        AND cp.pipeline_slug = dr.pipeline_slug AND cp.digest = dr.compiled_digest
                    WHERE dr.project_environment_id = NEW.project_environment_id AND dr.pipeline_slug = target_trigger.pipeline_slug
                        AND cp.authored_spec_hash = target_version.spec_hash
                        AND (target_trigger.version_policy = 'pinned' OR dr.digest = deployment.current_resolution_digest)
                    ORDER BY dr.created_at DESC, dr.id DESC LIMIT 1;
                    IF NOT FOUND THEN refusal := 'execution_context_missing'; END IF;
                END IF;
            END IF;
        END IF;
        IF refusal IS NULL THEN
            authority_value := pipeline_completion_scoped_authority(NEW.organization_id,
                NEW.project_environment_id, to_jsonb(target_trigger), false);
            IF NOT COALESCE((authority_value->>'valid')::boolean, false) THEN refusal := 'authority_revoked'; END IF;
        END IF;
        IF refusal IS NULL THEN
            SELECT EXISTS (
                SELECT 1 FROM jsonb_array_elements(CASE WHEN jsonb_typeof(target_version.spec_jsonb->'steps') = 'array'
                    THEN target_version.spec_jsonb->'steps' ELSE '[]'::jsonb END) AS step
                WHERE step->'query'->'artifact_input' = 'true'::jsonb
            ) INTO requires_artifact;

            -- A legacy edit can discard the binding. The selected spec still
            -- prevents an ordinary trigger from releasing an artifact consumer.
            IF requires_artifact OR binding IS NOT NULL THEN
                IF NOT public.pipeline_artifact_handoffs_active() THEN
                    refusal := 'artifact_disabled';
                ELSIF NOT requires_artifact OR jsonb_typeof(binding) IS DISTINCT FROM 'object'
                      OR target_trigger.version_policy <> 'pinned' OR NEW.status <> 'succeeded'
                      OR NOT EXISTS (
                          SELECT 1 FROM jsonb_array_elements(target_version.spec_jsonb->'steps') AS step
                          WHERE step->'query'->'artifact_input' = 'true'::jsonb
                            AND step->>'slug' = binding->>'downstream_query_step_slug'
                      ) THEN
                    refusal := 'artifact_binding_refused';
                ELSE
                    SELECT receipt.id INTO artifact_id
                    FROM pipeline_artifact_deliveries receipt
                    JOIN pipeline_sink_effects effect ON
                        (effect.project_environment_id, effect.run_slug, effect.sink_step_slug, effect.idempotency_key) =
                        (receipt.project_environment_id, receipt.producer_attempt_slug, receipt.sink_step_slug, receipt.effect_key)
                    WHERE receipt.organization_id = NEW.organization_id
                        AND receipt.project_environment_id = NEW.project_environment_id
                        AND receipt.producer_attempt_slug = source_run.run_slug
                        AND receipt.sink_step_slug = binding->>'upstream_sink_step_slug'
                        AND receipt.producer_version_id = source_run.pipeline_version_id
                        AND receipt.deployment_id = source_run.deployment_id
                        AND receipt.deployment_resolution_digest = source_run.deployment_resolution_digest
                        AND receipt.confirmed_at IS NOT NULL AND effect.state = 'succeeded';
                    IF NOT FOUND THEN refusal := 'artifact_not_delivered'; END IF;
                END IF;
            END IF;
        END IF;
        INSERT INTO pipeline_completion_snapshots (
            organization_id, project_environment_id, closure_id, trigger_id, trigger_revision, trigger_slug,
            root_run_slug, final_attempt_run_slug, downstream_pipeline_slug,
            selected_version_id, selected_version_hash, selected_deployment_revision, selected_deployment_id, ancestor_pipeline_slugs,
            selected_resolution_digest, selected_materialization, trigger_configuration, closure_authority,
            causal_depth, state, decision_reason, completed_at, artifact_delivery_id
        ) VALUES (
            NEW.organization_id, NEW.project_environment_id, NEW.id, target_trigger.id, target_trigger.revision, target_trigger.slug,
            NEW.root_run_slug, NEW.final_attempt_run_slug, target_trigger.pipeline_slug,
            target_version.id, target_version.spec_hash, deployment.revision, deployment.id, ancestors,
            resolution.digest, resolution.materialization, to_jsonb(target_trigger), authority_value,
            depth_value, CASE WHEN refusal IS NULL THEN 'pending' ELSE 'refused' END, refusal,
            CASE WHEN refusal IS NULL THEN NULL ELSE CURRENT_TIMESTAMP END, artifact_id
        ) ON CONFLICT (organization_id, closure_id, trigger_id, trigger_revision) DO NOTHING;
    END LOOP;
    RETURN NEW;
END;
$$;


CREATE OR REPLACE FUNCTION public.spend_ftp_artifact_permit(
    delivery_id uuid, request_id uuid, claim uuid, org_slug text, source_slug text,
    expected_config jsonb, config_digest text, credential_slug text,
    credential_revision timestamptz, statement jsonb, target text, staging text, bytes bigint, digest text
) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
DECLARE
    request public.execution_requests%ROWTYPE;
BEGIN
    IF NOT public.pipeline_artifact_handoffs_active() THEN RETURN FALSE; END IF;
    SELECT r.* INTO request FROM public.execution_requests AS r WHERE r.id = spend_ftp_artifact_permit.request_id FOR UPDATE;
    IF NOT FOUND OR request.kind <> 'ftp_artifact_publish' OR request.state <> 'running'
       OR request.claim_token IS DISTINCT FROM claim OR request.cancel_requested_at IS NOT NULL THEN
        RETURN FALSE;
    END IF;

    PERFORM 1
    FROM public.pipeline_artifact_deliveries AS d
    JOIN public.organizations AS org ON org.id = d.organization_id
    JOIN public.project_environments AS pe ON pe.id = d.project_environment_id
    JOIN public.environments AS env ON env.id = pe.environment_id
    JOIN public.pipeline_runs AS run ON run.project_environment_id = pe.id
        AND run.run_slug = d.producer_attempt_slug AND run.project_id = d.project_id
    JOIN public.data_sources AS source ON source.id = d.data_source_id AND source.organization_id = org.id
    JOIN public.credentials AS credential ON credential.id = source.credential_id AND credential.organization_id = org.id
    JOIN public.queries AS q ON q.id = d.write_query_id AND q.data_source_id = source.id
    JOIN public.pipeline_sink_effects AS effect ON
        (effect.project_environment_id, effect.run_slug, effect.sink_step_slug, effect.idempotency_key) =
        (d.project_environment_id, d.producer_attempt_slug, d.sink_step_slug, d.effect_key)
    WHERE d.id = delivery_id AND d.publish_request_id = spend_ftp_artifact_permit.request_id
      AND d.storage_kind = 'ftp' AND d.artifact_format = 'csv'
      AND org.id = request.organization_id AND org.slug = org_slug
      AND NOT env.protected AND pe.deleted_at IS NULL AND env.deleted_at IS NULL
      AND run.status = 'running' AND run.pipeline_version_id = d.producer_version_id
      AND run.deployment_id = d.deployment_id AND run.deployment_resolution_digest = d.deployment_resolution_digest
      AND source.id = request.data_source_id AND source.slug = source_slug AND source.type = 'ftp'
      AND source.is_active AND source.deleted_at IS NULL AND NOT source.read_only
      AND source.config = expected_config AND d.source_config_digest = config_digest
      AND credential.id = d.credential_id AND credential.slug = credential_slug
      AND credential.updated_at = d.credential_updated_at AND credential.updated_at = credential_revision
      AND credential.status = 'active' AND credential.kind = 'static_secret'
      AND q.deleted_at IS NULL AND q.updated_at = d.write_query_updated_at AND q.data = statement
      AND effect.state = 'in_progress'
      AND (d.final_path, d.staging_path, d.size_bytes, d.sha256) = (target, staging, bytes, digest)
      AND d.submitted_at IS NOT NULL AND d.permit_spent_at IS NULL
    FOR UPDATE OF d FOR SHARE OF source, credential, q, effect, pe, env, run;
    IF NOT FOUND OR request.deadline_at <= clock_timestamp()
       OR request.lease_expires_at IS NULL OR request.lease_expires_at <= clock_timestamp() THEN
        RETURN FALSE;
    END IF;
    UPDATE public.pipeline_artifact_deliveries SET permit_spent_at = clock_timestamp() WHERE id = delivery_id;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION public.check_connector_dispatch(request_id uuid, expected_claim_token uuid, organization_slug text, data_source_slug text, data_source_type text, expected_config jsonb, expected_credential_slug text, expected_credential_updated_at timestamp with time zone, admitted_read_only boolean) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT EXISTS (
        SELECT 1
        FROM public.execution_requests request
        JOIN public.organizations organization ON organization.id = request.organization_id
        JOIN public.data_sources source ON source.id = request.data_source_id AND source.organization_id = organization.id
        JOIN public.credentials credential ON credential.id = source.credential_id AND credential.organization_id = organization.id
        LEFT JOIN public.credential_oauth_grants grant_record ON grant_record.credential_id = credential.id
        WHERE request.id = request_id AND request.claim_token = expected_claim_token AND (request.kind = 'query' OR (request.kind IN ('ftp_artifact_read', 'ftp_artifact_publish') AND source.type = 'ftp' AND expected_config IS NOT NULL) OR (request.kind = 'prepare_s3_write' AND source.type = 's3')) AND request.state = 'running'
            AND CASE WHEN request.kind IN ('ftp_artifact_publish', 'ftp_artifact_read')
                THEN public.pipeline_artifact_handoffs_active() ELSE true END
            AND request.cancel_requested_at IS NULL AND request.deadline_at > clock_timestamp()
            AND request.lease_expires_at > clock_timestamp()
            AND organization.slug = organization_slug AND source.slug = data_source_slug
            AND (request.kind <> 'ftp_artifact_publish' OR EXISTS (
                SELECT 1 FROM public.pipeline_artifact_deliveries AS delivery
                JOIN public.project_environments AS pe ON pe.id = delivery.project_environment_id
                JOIN public.environments AS env ON env.id = pe.environment_id
                JOIN public.pipeline_runs AS run ON run.project_environment_id = pe.id
                    AND run.run_slug = delivery.producer_attempt_slug AND run.project_id = delivery.project_id
                JOIN public.queries AS q ON q.id = delivery.write_query_id AND q.data_source_id = source.id
                WHERE delivery.publish_request_id = request.id AND delivery.organization_id = organization.id
                    AND delivery.data_source_id = source.id AND delivery.permit_spent_at IS NOT NULL
                    AND delivery.storage_kind = 'ftp' AND delivery.artifact_format = 'csv'
                    AND delivery.credential_id = credential.id AND delivery.credential_updated_at = credential.updated_at
                    AND pe.deleted_at IS NULL AND env.deleted_at IS NULL AND NOT env.protected
                    AND run.status = 'running' AND run.pipeline_version_id = delivery.producer_version_id
                    AND run.deployment_id = delivery.deployment_id AND run.deployment_resolution_digest = delivery.deployment_resolution_digest
                    AND q.deleted_at IS NULL AND q.updated_at = delivery.write_query_updated_at
            ))
            AND source.type = data_source_type AND source.deleted_at IS NULL AND source.is_active
            AND (expected_config IS NULL OR source.config = expected_config)
            AND (NOT source.read_only OR admitted_read_only)
            AND credential.slug = expected_credential_slug AND credential.updated_at = expected_credential_updated_at
            AND credential.status = 'active'
            AND (credential.kind = 'static_secret' OR (credential.kind = 'oauth2_grant' AND grant_record.access_token_expires_at > clock_timestamp()))
            AND (source.organization_gitlab_connection_id IS NULL OR EXISTS (
                SELECT 1 FROM public.organization_gitlab_connections connection
                WHERE connection.id = source.organization_gitlab_connection_id
                    AND connection.organization_id = organization.id AND connection.credential_id = credential.id
            ))
    );
$$;

CREATE FUNCTION public.check_ftp_artifact_read(
    request_id uuid, claim uuid, receipt_id uuid, environment_id bigint, query_id bigint, query_updated_at timestamptz,
    statement jsonb, config_digest text, target text, bytes bigint, digest text, completion_snapshot_id bigint
) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT EXISTS (
        SELECT 1 FROM public.execution_requests AS r
        JOIN public.pipeline_artifact_deliveries AS d ON d.id = check_ftp_artifact_read.receipt_id
            AND d.organization_id = r.organization_id AND d.data_source_id = r.data_source_id
        JOIN public.data_sources AS source ON source.id = d.data_source_id AND source.organization_id = d.organization_id
        JOIN public.credentials AS credential ON credential.id = source.credential_id AND credential.organization_id = d.organization_id
        JOIN public.queries AS q ON q.id = check_ftp_artifact_read.query_id AND q.data_source_id = d.data_source_id
        JOIN public.project_environments AS pe ON pe.id = d.project_environment_id
        JOIN public.environments AS env ON env.id = pe.environment_id
        JOIN public.pipeline_runs AS run ON run.project_environment_id = pe.id AND run.run_slug = d.producer_attempt_slug
        JOIN public.pipeline_sink_effects AS effect ON
            (effect.project_environment_id, effect.run_slug, effect.sink_step_slug, effect.idempotency_key) =
            (d.project_environment_id, d.producer_attempt_slug, d.sink_step_slug, d.effect_key)
        WHERE r.id = check_ftp_artifact_read.request_id AND r.kind = 'ftp_artifact_read' AND r.state = 'running'
          AND d.storage_kind = 'ftp' AND d.artifact_format = 'csv'
          AND public.pipeline_artifact_handoffs_active()
          AND r.claim_token = check_ftp_artifact_read.claim AND r.cancel_requested_at IS NULL
          AND r.deadline_at > clock_timestamp() AND r.lease_expires_at > clock_timestamp()
          AND pe.id = check_ftp_artifact_read.environment_id AND NOT env.protected AND pe.deleted_at IS NULL AND env.deleted_at IS NULL
          AND run.status = 'succeeded' AND effect.state = 'succeeded'
          AND credential.id = d.credential_id AND credential.updated_at = d.credential_updated_at
          AND q.id <> d.write_query_id AND q.deleted_at IS NULL AND q.updated_at = check_ftp_artifact_read.query_updated_at AND q.data = check_ftp_artifact_read.statement
          AND d.source_config_digest = check_ftp_artifact_read.config_digest AND d.final_path = check_ftp_artifact_read.target AND d.size_bytes = check_ftp_artifact_read.bytes AND d.sha256 = check_ftp_artifact_read.digest
          AND d.confirmed_at + INTERVAL '24 hours' > clock_timestamp()
          AND CASE WHEN completion_snapshot_id > 0 THEN EXISTS (
              SELECT 1 FROM public.pipeline_completion_snapshots s
              WHERE s.id = completion_snapshot_id AND s.state = 'accepted'
                AND (s.organization_id, s.project_environment_id, s.artifact_delivery_id) =
                    (d.organization_id, d.project_environment_id, d.id)
          ) ELSE NOT EXISTS (
              SELECT 1 FROM public.pipeline_completion_snapshots s
              WHERE (s.organization_id, s.project_environment_id, s.artifact_delivery_id) =
                    (d.organization_id, d.project_environment_id, d.id)
          ) END
    );
$$;

REVOKE ALL ON FUNCTION public.check_ftp_artifact_read(uuid, uuid, uuid, bigint, bigint, timestamptz, jsonb, text, text, bigint, text, bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION public.check_ftp_artifact_read(
    request_id uuid, claim uuid, receipt_id uuid, environment_id bigint, query_id bigint, query_updated_at timestamptz,
    statement jsonb, config_digest text, target text, bytes bigint, digest text
) RETURNS boolean
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT public.check_ftp_artifact_read(request_id, claim, receipt_id, environment_id, query_id,
        query_updated_at, statement, config_digest, target, bytes, digest, 0::bigint);
$$;

-- The executor can evaluate current authority for its claimed read only. The
-- encrypted request's IDs alone cannot select a different receipt or query.
CREATE FUNCTION public.artifact_endpoint_binding_current(environment_id bigint, pipeline text, target jsonb, source_id bigint)
RETURNS boolean
    LANGUAGE sql VOLATILE
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT EXISTS (
        SELECT 1 FROM public.project_environments pe
        JOIN public.pipeline_specs ps ON ps.project_id = pe.project_id AND ps.slug = pipeline AND ps.deleted_at IS NULL
        JOIN public.data_source_refs ref ON ref.pipeline_spec_id = ps.id AND ref.slug = target->>'reference'
        JOIN public.data_source_bindings b ON b.pipeline_spec_id = ps.id AND b.data_source_ref_id = ref.id
            AND b.project_environment_id = pe.id AND b.organization_id = pe.organization_id AND b.project_id = pe.project_id
        WHERE pe.id = environment_id AND pe.deleted_at IS NULL AND b.data_source_id = source_id
          AND b.updated_at = NULLIF(target->>'binding_revision', '')::timestamptz
        FOR SHARE OF b
    );
$$;

REVOKE ALL ON FUNCTION public.artifact_endpoint_binding_current(bigint, text, jsonb, bigint) FROM PUBLIC;

CREATE FUNCTION public.ftp_artifact_completion_authority(
    request_id uuid, claim uuid, snapshot_id bigint, attempt_slug text, receipt_id uuid, query_id bigint
) RETURNS jsonb
    LANGUAGE sql VOLATILE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT jsonb_build_object(
        'completion', public.pipeline_completion_scoped_authority(s.organization_id, s.project_environment_id, s.trigger_configuration, false),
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
    JOIN public.pipeline_runs producer ON producer.project_environment_id = s.project_environment_id
        AND producer.run_slug = receipt.producer_attempt_slug AND producer.deployment_resolution_digest = receipt.deployment_resolution_digest
    JOIN public.pipeline_deployment_resolutions producer_plan ON producer_plan.project_environment_id = producer.project_environment_id
        AND producer_plan.project_id = producer.project_id AND producer_plan.pipeline_slug = producer.pipeline_slug
        AND producer_plan.digest = receipt.deployment_resolution_digest
    JOIN public.data_sources ds ON ds.id = r.data_source_id AND ds.organization_id = r.organization_id
    JOIN public.queries q ON q.id = ftp_artifact_completion_authority.query_id AND q.data_source_id = ds.id AND q.deleted_at IS NULL
    CROSS JOIN LATERAL (SELECT convert_from(s.selected_materialization, 'UTF8')::jsonb AS materialization) AS pinned
    WHERE r.id = ftp_artifact_completion_authority.request_id AND r.claim_token = ftp_artifact_completion_authority.claim AND r.kind = 'ftp_artifact_read' AND r.state = 'running'
        AND r.cancel_requested_at IS NULL AND r.lease_expires_at > clock_timestamp() AND r.deadline_at > clock_timestamp()
        AND s.state = 'accepted' AND s.artifact_delivery_id = ftp_artifact_completion_authority.receipt_id
        AND public.pipeline_artifact_handoffs_active()
        AND EXISTS (
            SELECT 1 FROM jsonb_array_elements(pinned.materialization#>'{compiled_plan,operations}') AS op
            JOIN LATERAL jsonb_array_elements(pinned.materialization->'targets') AS target ON
                target->>'role' = 'query' AND target->>'step' = op->>'step'
            WHERE op->>'role' = 'query' AND op->>'step' = t.completion_config#>>'{artifact_handoff,downstream_query_step_slug}'
              AND op->>'slug' = q.slug AND (op->>'revision')::timestamptz = q.updated_at
              AND op#>'{content,data}' = q.data AND target->>'data_source' = ds.slug
              AND public.artifact_endpoint_binding_current(s.project_environment_id, s.downstream_pipeline_slug, target, ds.id)
        )
        AND EXISTS (
            SELECT 1
            FROM jsonb_array_elements(convert_from(producer_plan.materialization, 'UTF8')::jsonb->'targets') AS target
            WHERE target->>'role' = 'sink' AND target->>'step' = receipt.sink_step_slug AND target->>'data_source' = ds.slug
              AND public.artifact_endpoint_binding_current(s.project_environment_id, producer.pipeline_slug, target, ds.id)
        );
$$;

REVOKE ALL ON FUNCTION public.ftp_artifact_completion_authority(uuid, uuid, bigint, text, uuid, bigint) FROM PUBLIC;

CREATE TABLE braidplane_admin.ftp_artifact_qualifications (
    project_environment_id bigint NOT NULL,
    data_source_id bigint NOT NULL,
    binding_revision text NOT NULL CHECK (binding_revision <> ''),
    config_digest text NOT NULL CHECK (config_digest <> ''),
    credential_reference text NOT NULL CHECK (
        credential_reference ~ '^[a-z0-9][a-z0-9-]*/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'
        AND pg_input_is_valid(split_part(credential_reference, '/', 2), 'timestamptz')
    ),
    directory text NOT NULL CHECK (directory ~ '^[a-zA-Z0-9_][a-zA-Z0-9_.-]*(/[a-zA-Z0-9_][a-zA-Z0-9_.-]*)*$'),
    PRIMARY KEY (project_environment_id, data_source_id, binding_revision)
);

CREATE FUNCTION public.qualified_ftp_artifact_storage(org_slug text, project_slug text, environment_slug text, source_slug text, expected_binding_revision text)
RETURNS TABLE(environment_id bigint, binding_revision text, config_digest text, credential_reference text, directory text)
    LANGUAGE sql VOLATILE SECURITY DEFINER
    SET search_path TO 'pg_catalog', 'public'
    AS $$
    SELECT pe.id, q.binding_revision, q.config_digest, q.credential_reference, q.directory
    FROM braidplane_admin.ftp_artifact_qualifications q
    JOIN public.project_environments pe ON pe.id = q.project_environment_id AND pe.deleted_at IS NULL
    JOIN public.organizations o ON o.id = pe.organization_id
    JOIN public.projects p ON p.id = pe.project_id AND p.organization_id = o.id
    JOIN public.environments e ON e.id = pe.environment_id AND e.organization_id = o.id AND e.deleted_at IS NULL AND NOT e.protected
    JOIN public.data_sources d ON d.id = q.data_source_id AND d.organization_id = o.id
        AND d.type = 'ftp' AND d.deleted_at IS NULL AND d.is_active AND NOT d.read_only
    JOIN public.credentials credential ON credential.id = d.credential_id AND credential.organization_id = o.id
        AND credential.kind = 'static_secret' AND credential.status = 'active'
    WHERE o.slug = org_slug AND p.slug = project_slug AND e.slug = environment_slug AND d.slug = source_slug
        AND q.binding_revision = expected_binding_revision
        AND split_part(q.credential_reference, '/', 1) = credential.slug
        AND split_part(q.credential_reference, '/', 2)::timestamptz = credential.updated_at
        AND public.pipeline_artifact_handoffs_active()
    FOR SHARE OF q;
$$;

REVOKE ALL ON FUNCTION public.qualified_ftp_artifact_storage(text, text, text, text, text) FROM PUBLIC;

-- A hard project or environment removal also removes its artifact history.
-- Keeping an artifact snapshot here would block the receipt's scope cascade.
CREATE FUNCTION public.remove_scoped_artifact_completion_history() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'pg_catalog', 'public'
    AS $$
BEGIN
    -- Use the normal pending-to-terminal transition to release completion capacity.
    UPDATE public.pipeline_completion_snapshots
    SET state = 'refused', decision_reason = 'trigger_deleted', completed_at = CURRENT_TIMESTAMP
    WHERE organization_id = OLD.organization_id AND project_environment_id = OLD.id
      AND artifact_delivery_id IS NOT NULL AND state = 'pending';

    DELETE FROM public.pipeline_completion_snapshots
    WHERE organization_id = OLD.organization_id AND project_environment_id = OLD.id
      AND artifact_delivery_id IS NOT NULL;
    RETURN OLD;
END;
$$;

CREATE TRIGGER remove_scoped_artifact_completion_history
    BEFORE DELETE ON public.project_environments
    FOR EACH ROW EXECUTE FUNCTION public.remove_scoped_artifact_completion_history();
