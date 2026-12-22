-- Keep existing address reservations. Use the standard trigger names and
-- identify every immutable column for the resource slug inventory.
ALTER TRIGGER reserve_reporting_output ON reporting_outputs RENAME TO reserve_resource_slug;

DROP TRIGGER immutable_reporting_output ON reporting_outputs;
CREATE TRIGGER immutable_resource_slug
BEFORE UPDATE OF id, organization_id, project_id, project_environment_id,
                 pipeline_spec_id, slug, policy, approved_by, approved_at
    OR DELETE ON reporting_outputs
FOR EACH ROW EXECUTE FUNCTION braidplane_admin.preserve_reporting_history();
