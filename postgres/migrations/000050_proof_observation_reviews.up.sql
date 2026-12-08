CREATE TABLE proof_observation_reviews (
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    project_environment_id bigint NOT NULL,
    user_id integer NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    slug text NOT NULL,
    policy_version text NOT NULL,
    encrypted_review bytea NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (organization_id, slug),
    FOREIGN KEY (organization_id, project_id, project_environment_id)
        REFERENCES proof_observation_policies(organization_id, project_id, project_environment_id) ON DELETE CASCADE
);

CREATE INDEX proof_observation_review_expiry_idx ON proof_observation_reviews (expires_at, organization_id, slug);
