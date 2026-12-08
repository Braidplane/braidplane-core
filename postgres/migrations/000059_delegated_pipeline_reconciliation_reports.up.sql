CREATE TABLE pipeline_reconciliation_reports (
    id uuid PRIMARY KEY,
    organization_id integer NOT NULL,
    project_id bigint NOT NULL,
    grant_id bigint NOT NULL REFERENCES mcp_oauth_grants(grant_id) ON DELETE CASCADE,
    encrypted_access bytea NOT NULL CHECK (octet_length(encrypted_access) > 0),
    size_bytes integer NOT NULL CHECK (size_bytes > 0),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    expires_at timestamptz NOT NULL,
    FOREIGN KEY (organization_id, project_id) REFERENCES projects(organization_id, id) ON DELETE CASCADE
);

CREATE INDEX pipeline_reconciliation_reports_grant_idx ON pipeline_reconciliation_reports(grant_id);
CREATE INDEX pipeline_reconciliation_reports_project_idx ON pipeline_reconciliation_reports(organization_id, project_id);
CREATE INDEX pipeline_reconciliation_reports_expiry_idx ON pipeline_reconciliation_reports(expires_at);

CREATE TABLE pipeline_reconciliation_report_chunks (
    report_id uuid NOT NULL REFERENCES pipeline_reconciliation_reports(id) ON DELETE CASCADE,
    sequence integer NOT NULL CHECK (sequence >= 0),
    ciphertext bytea NOT NULL CHECK (octet_length(ciphertext) > 0),
    PRIMARY KEY (report_id, sequence)
);
