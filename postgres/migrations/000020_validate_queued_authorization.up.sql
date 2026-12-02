ALTER TABLE pipeline_webhook_deliveries
    VALIDATE CONSTRAINT pipeline_webhook_replay_authority_pair;

ALTER TABLE proof_receipts
    VALIDATE CONSTRAINT proof_receipts_delegated_publication_job_id;
