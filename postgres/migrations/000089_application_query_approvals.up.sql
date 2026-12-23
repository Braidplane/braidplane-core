-- A named read is approved outside Git for a single application target.
-- A new definition needs a new revision. Withdrawal never frees an old name.
CREATE TABLE application_query_approvals (
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    project_environment_id bigint NOT NULL,
    target_id bigint NOT NULL,
    dataset text NOT NULL,
    revision text NOT NULL,
    approval bytea NOT NULL,
    approved_by text NOT NULL,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    withdrawn_by text,
    withdrawn_at timestamptz,
    PRIMARY KEY (organization_id, target_id, dataset, revision),
    FOREIGN KEY (organization_id, project_id, project_environment_id, target_id)
        REFERENCES application_targets (organization_id, project_id, project_environment_id, id) ON DELETE CASCADE
);
