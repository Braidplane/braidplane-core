CREATE TABLE google_pipeline_decisions (
    deployment_id bigint PRIMARY KEY REFERENCES pipeline_deployments(id) ON DELETE CASCADE,
    decision jsonb NOT NULL,
    digest text NOT NULL
);
