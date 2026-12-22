-- Configuration is copied once, at admission. A policy edit cannot change a running set.
CREATE TABLE pipeline_result_policies (
 organization_id integer NOT NULL,
 project_id bigint NOT NULL,
 project_environment_id bigint NOT NULL,
 pipeline_slug varchar(100) NOT NULL,
 policy jsonb NOT NULL,
 PRIMARY KEY (project_environment_id,pipeline_slug),
 FOREIGN KEY (organization_id,project_id,project_environment_id)
 REFERENCES project_environments(organization_id,project_id,id) ON DELETE CASCADE,
 FOREIGN KEY (project_id,pipeline_slug) REFERENCES pipeline_specs(project_id,slug) ON DELETE CASCADE
);

-- Independent of ordinary run history retention. Only payloads contain business rows.
CREATE TABLE pipeline_results (
 organization_id integer NOT NULL,
 project_id bigint NOT NULL,
 project_environment_id bigint NOT NULL,
 pipeline_slug varchar(100) NOT NULL,
 run_slug varchar(100) NOT NULL,
 version_id bigint,
 started_at timestamptz NOT NULL,
 policy jsonb NOT NULL,
 state text NOT NULL DEFAULT 'staging',
 manifest jsonb NOT NULL DEFAULT '{}',
 payloads jsonb NOT NULL DEFAULT '{}',
 result_id uuid UNIQUE,
 captured_at timestamptz,
 expires_at timestamptz,
 PRIMARY KEY (project_environment_id,run_slug),
 FOREIGN KEY (organization_id,project_id,project_environment_id)
 REFERENCES project_environments(organization_id,project_id,id) ON DELETE CASCADE,
 FOREIGN KEY (project_id,pipeline_slug) REFERENCES pipeline_specs(project_id,slug) ON DELETE CASCADE
);
CREATE INDEX pipeline_results_expiry ON pipeline_results(organization_id,expires_at) WHERE state='available';

CREATE FUNCTION track_pipeline_result() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
 r pipeline_results%ROWTYPE;
 t timestamptz := clock_timestamp();
BEGIN
 IF NEW.status='queued' THEN RETURN NEW; END IF;
 IF NEW.status='running' THEN
   IF TG_OP='UPDATE' AND OLD.status='running' THEN RETURN NEW; END IF;
   INSERT INTO pipeline_results(organization_id,project_id,project_environment_id,pipeline_slug,run_slug,version_id,started_at,policy)
   SELECT organization_id,project_id,project_environment_id,pipeline_slug,NEW.run_slug,NEW.pipeline_version_id,NEW.started_at,policy
   FROM pipeline_result_policies WHERE project_environment_id=NEW.project_environment_id AND pipeline_slug=NEW.pipeline_slug
   ON CONFLICT DO NOTHING;
   RETURN NEW;
 END IF;
 SELECT * INTO r FROM pipeline_results WHERE project_environment_id=NEW.project_environment_id AND run_slug=NEW.run_slug AND state='staging' FOR UPDATE;
 IF NOT FOUND THEN RETURN NEW; END IF;
 IF NEW.status <> 'succeeded' THEN r.state := 'failed';
 ELSIF EXISTS (SELECT FROM jsonb_object_keys(r.policy->'outputs') k WHERE r.manifest->k->>'state'='no_op') THEN r.state := 'no_op';
 ELSIF r.version_id IS DISTINCT FROM NEW.pipeline_version_id OR r.version_id IS NULL
 OR NOT EXISTS (SELECT FROM jsonb_object_keys(r.policy->'outputs'))
 OR EXISTS (SELECT FROM jsonb_object_keys(r.policy->'outputs') k
 WHERE r.manifest->k->>'state' IS DISTINCT FROM 'confirmed' OR NOT (r.payloads ? k) OR jsonb_typeof(r.payloads->k) IS DISTINCT FROM 'array'
 OR coalesce(r.manifest->k->>'Receipt','')='' OR r.manifest->k->>'Attempt' IS DISTINCT FROM NEW.run_slug::text)
 THEN r.state := 'unavailable';
 ELSE
   r.state := 'available';
   r.result_id := gen_random_uuid();
   r.captured_at := t;
   r.expires_at := t + make_interval(hours => 24 * (r.policy->>'days')::integer);
 END IF;
 UPDATE pipeline_results SET state=r.state,result_id=r.result_id,captured_at=r.captured_at,expires_at=r.expires_at,
 payloads=CASE WHEN r.state='available' THEN r.payloads ELSE '{}' END
 WHERE project_environment_id=r.project_environment_id AND run_slug=r.run_slug;
 RETURN NEW;
END $$;
CREATE TRIGGER pipeline_result_lifecycle AFTER INSERT OR UPDATE OF status ON pipeline_runs
 FOR EACH ROW EXECUTE FUNCTION track_pipeline_result();

CREATE VIEW pipeline_result_targets AS
 SELECT pe.organization_id,pe.project_id,pe.id AS project_environment_id,
 o.slug AS org,p.slug AS project,e.slug AS environment,s.slug AS pipeline
 FROM project_environments pe JOIN organizations o ON o.id=pe.organization_id
 JOIN projects p ON p.id=pe.project_id JOIN environments e ON e.id=pe.environment_id
 JOIN pipeline_specs s ON s.project_id=p.id
 WHERE s.deleted_at IS NULL AND pe.deleted_at IS NULL AND e.deleted_at IS NULL;

-- Policies and results refer to existing pipelines and runs. Those owners
-- reserve the slugs. A reference cannot move to another scope or identity.
CREATE TRIGGER immutable_resource_slug
AFTER UPDATE OF organization_id, project_id, project_environment_id, pipeline_slug
ON pipeline_result_policies FOR EACH ROW
WHEN ((OLD.organization_id, OLD.project_id, OLD.project_environment_id, OLD.pipeline_slug)
    IS DISTINCT FROM (NEW.organization_id, NEW.project_id, NEW.project_environment_id, NEW.pipeline_slug))
EXECUTE FUNCTION braidplane_admin.reject_resource_rename();

CREATE TRIGGER immutable_resource_slug
AFTER UPDATE OF organization_id, project_id, project_environment_id, pipeline_slug, run_slug
ON pipeline_results FOR EACH ROW
WHEN ((OLD.organization_id, OLD.project_id, OLD.project_environment_id, OLD.pipeline_slug, OLD.run_slug)
    IS DISTINCT FROM (NEW.organization_id, NEW.project_id, NEW.project_environment_id, NEW.pipeline_slug, NEW.run_slug))
EXECUTE FUNCTION braidplane_admin.reject_resource_rename();
