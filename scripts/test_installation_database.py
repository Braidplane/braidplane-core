"""Opt-in database grant checks in an owned, network-isolated disposable container."""
import json
import os
from pathlib import Path
import subprocess
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parent.parent
POSTGRES = "postgres:18.6@sha256:edb0c08dc33befd0262ab3b5cf1c4f3f8cfd8b09e88c05b45adee29d6761ddb6"


@unittest.skipUnless(os.environ.get("BRAIDPLANE_INSTALL_DATABASE_TEST") == "1", "requires explicit disposable Docker fixture")
class InstallationDatabaseTest(unittest.TestCase):
    def docker(self, *args, sql=None, check=True):
        return subprocess.run(["docker", *args], input=sql, capture_output=True, text=True, check=check)

    def psql(self, sql, check=True):
        return self.docker("exec", "-i", self.container, "psql", "-U", "postgres", "-d", "braidplane", "-v", "ON_ERROR_STOP=1", "-At", sql=sql, check=check)

    def setUp(self):
        self.container = "bp1322-grants-" + uuid.uuid4().hex[:12]
        self.docker("run", "--detach", "--name", self.container, "--network", "none",
                    "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_DB=braidplane", POSTGRES)
        self.addCleanup(self.docker, "rm", "--force", "--volumes", self.container)
        for _ in range(60):
            if self.docker("exec", self.container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0:
                break
            time.sleep(0.5)
        else:
            self.fail("disposable PostgreSQL did not become ready")

    def test_settlement_seed(self):
        fixture = ROOT / "scripts/installation/settlement"
        seed = (fixture / "seed.sql").read_text()
        expected = json.loads((fixture / "expected.json").read_text())
        self.assertIn("expected the settlement demo database", self.psql(seed, check=False).stderr)
        self.psql("CREATE ROLE settlement LOGIN; CREATE DATABASE settlement OWNER settlement;")

        def query(sql):
            return self.docker("exec", "-i", self.container, "psql", "-XqAt", "-U", "settlement",
                               "-d", "settlement", "-v", "ON_ERROR_STOP=1", sql=sql).stdout.strip()

        for attempt in range(2):
            with self.subTest(attempt=attempt):
                query(seed)
                counts = query("""
                    SELECT (SELECT count(*) FROM settlement_demo_lines),
                           (SELECT count(*) FROM settlement_demo_ledger),
                           (SELECT count(*) FROM demo_run),
                           (SELECT count(*) FROM settlement_comparisons),
                           (SELECT count(*) FROM settlement_totals);
                """)
                self.assertEqual(counts, "3|2|0|0|0")
                # Exercise the report columns independently of the pipeline.
                actual = query("""
                    INSERT INTO demo_run VALUES ('fixture-check', repeat('a', 64));
                    INSERT INTO settlement_comparisons
                    SELECT s.*, l.order_id, l.ledger_gross, s.reported_gross - l.ledger_gross,
                           (l.provider_event_id IS NULL)::int, run_id
                    FROM settlement_demo_lines s
                    LEFT JOIN settlement_demo_ledger l USING (provider_event_id, event_type, currency)
                    CROSS JOIN demo_run;
                    INSERT INTO settlement_totals
                    SELECT evaluation_id, batch_id, currency, count(*), count(ledger_gross),
                           sum(unmatched), sum(reported_gross), sum(reported_fee), sum(reported_net),
                           sum(ledger_gross), sum(difference), run_id
                    FROM settlement_comparisons GROUP BY evaluation_id, batch_id, currency, run_id;
                    SELECT json_build_object(
                        'comparisons', (SELECT json_agg(to_jsonb(c) - 'run_id' ORDER BY line_id)
                                        FROM settlement_comparisons c WHERE run_id = 'fixture-check'),
                        'totals', (SELECT json_agg(to_jsonb(t) - 'run_id' ORDER BY batch_id, currency)
                                   FROM settlement_totals t WHERE run_id = 'fixture-check'));
                """)
                self.assertEqual(json.loads(actual), expected)
                query("DELETE FROM settlement_demo_ledger; UPDATE settlement_demo_lines SET reported_net = 0;")

    def test_executor_capabilities_and_denied_authority(self):
        self.psql("CREATE ROLE braidplane_migrator; CREATE ROLE braidplane_runtime; CREATE ROLE braidplane_executor; CREATE ROLE fixture_inherited;")
        # The fixture grants the migration owner its real database/schema authority.
        self.psql("ALTER DATABASE braidplane OWNER TO braidplane_migrator; ALTER SCHEMA public OWNER TO braidplane_migrator;")
        migrations = sorted((ROOT / "postgres/migrations").glob("*.up.sql"))
        for migration in migrations[:-1]:
            self.psql("SET ROLE braidplane_migrator;\n" + migration.read_text())
        self.psql("SET ROLE braidplane_migrator; CREATE TABLE public.core_schema_migrations(version bigint, dirty boolean);")
        def grants(path):
            sql = path.read_text()
            for name in ("runtime", "migrator", "executor"):
                sql = sql.replace(f":'{name}_role'", f"'braidplane_{name}'").replace(f':"{name}_role"', f'"braidplane_{name}"')
            return "SET ROLE braidplane_migrator;\n" + sql
        baseline = grants(ROOT / "scripts/self-hosted-runtime-grants.sql")
        execution = grants(ROOT / "scripts/installation/execution-grants.sql")
        self.psql(baseline)
        old_execution = execution[:execution.index("    public.begin_retained_file(")].rstrip().removesuffix(",") + "\nTO :\"executor_role\";\nCOMMIT;\n"
        old_execution = old_execution.replace(':"executor_role"', '"braidplane_executor"')
        if not any("version_managed_gitlab_project_cleanup_workers" in m.name for m in migrations[:-1]):
            old_execution = old_execution.replace("    public.claim_next_execution_request(boolean),\n", "")
        if not any("version_reviewed_backend_workers" in m.name for m in migrations[:-1]):
            old_execution = old_execution.replace("    public.claim_next_execution_request(boolean, boolean),\n", "")
        proposal_grant = "    public.claimed_proposal_authorization(uuid, uuid),\n"
        refresh_grant = "    public.claimed_proposal_refresh_authorization(uuid, uuid, text),\n"
        schema_grant = "    public.claimed_schema_authorization(uuid, uuid, text, text),\n"
        standing_schema_grant = "    public.claimed_standing_schema_authorization(uuid, uuid, text, text, text, text, text, text),\n"
        query_grant = "    public.claimed_saved_query_authorization(uuid, uuid, text, text),\n"
        branch_grant = "    public.claimed_git_branch_authorization(uuid, uuid, text, text),\n"
        probe_grant = "    public.claimed_git_branch_authorization(uuid, uuid, text, text, text),\n"
        odcs_grant = "    public.claimed_odcs_source_authorization(uuid, uuid, text, text),\n"
        reconcile_grant = "    public.claimed_project_git_source_authorization(uuid, uuid, text, text, text, text),\n"
        cleanup_grant = "    public.claimed_project_git_cleanup_authorization(uuid, uuid, bigint, integer, timestamptz, jsonb, text, text),\n"
        run_grant = "    public.claimed_pipeline_connector_authorization(uuid, uuid, bigint, text, text, text, text, timestamptz, boolean, text, text),\n"
        reviewed_backend_grant = "    public.check_reviewed_backend_dispatch(uuid, uuid),\n"
        reviewed_backend_authority = "    public.claimed_reviewed_backend_authorization(uuid, uuid),\n"
        self.assertIn(proposal_grant, old_execution)
        self.assertIn(refresh_grant, old_execution)
        self.assertIn(schema_grant, old_execution)
        self.assertIn(query_grant, old_execution)
        self.assertIn(branch_grant, old_execution)
        self.assertIn(standing_schema_grant, old_execution)
        for capability in (proposal_grant, refresh_grant, schema_grant, standing_schema_grant, query_grant, branch_grant, probe_grant, odcs_grant, reconcile_grant, cleanup_grant, run_grant, reviewed_backend_grant, reviewed_backend_authority):
            old_execution = old_execution.replace(capability, "")
        self.psql(old_execution)
        self.psql("SET ROLE braidplane_migrator;\n" + migrations[-1].read_text())
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.check_postgres_capture_poll(uuid,uuid,uuid,uuid,text,text,jsonb,text,timestamptz,bytea)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.check_postgres_capture_preview(uuid,uuid,text,text,jsonb,text,timestamptz)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.begin_retained_file(uuid,uuid,text,bigint,timestamptz)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_proposal_authorization(uuid,uuid)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_proposal_refresh_authorization(uuid,uuid,text)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_schema_authorization(uuid,uuid,text,text)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_saved_query_authorization(uuid,uuid,text,text)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_pipeline_connector_authorization(uuid,uuid,bigint,text,text,text,text,timestamptz,boolean,text,text)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.claimed_git_branch_authorization(uuid,uuid,text,text)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        before = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.check_reviewed_backend_dispatch(uuid,uuid)', 'EXECUTE');")
        self.assertEqual(before.stdout.strip(), "f")
        self.psql(execution)
        self.psql(execution)
        print("PostgreSQL fixture:", self.psql("SHOW server_version;").stdout.strip())
        for capability in (
            "claim_next_execution_request()", "claim_next_execution_request(boolean)", "heartbeat_execution_request(uuid,uuid)",
            "claim_next_execution_request(boolean,boolean)",
            "complete_execution_request(uuid,uuid,bytea,boolean)", "execution_request_metrics()",
            "connector_execution_admission_metrics()",
            "check_connector_dispatch(uuid,uuid,text,text,text,jsonb,text,timestamptz,boolean)",
            "check_postgres_capture_poll(uuid,uuid,uuid,uuid,text,text,jsonb,text,timestamptz,bytea)",
            "check_postgres_capture_preview(uuid,uuid,text,text,jsonb,text,timestamptz)",
            "check_reviewed_backend_dispatch(uuid,uuid)",
            "claimed_reviewed_backend_authorization(uuid,uuid)",
            "claimed_proposal_authorization(uuid,uuid)", "snowflake_wif_ready(text,text,text,text)",
            "claimed_proposal_refresh_authorization(uuid,uuid,text)",
            "claimed_schema_authorization(uuid,uuid,text,text)",
            "claimed_standing_schema_authorization(uuid,uuid,text,text,text,text,text,text)",
            "claimed_saved_query_authorization(uuid,uuid,text,text)",
            "claimed_git_branch_authorization(uuid,uuid,text,text)",
            "claimed_git_branch_authorization(uuid,uuid,text,text,text)",
            "claimed_odcs_source_authorization(uuid,uuid,text,text)",
            "claimed_project_git_source_authorization(uuid,uuid,text,text,text,text)",
            "claimed_project_git_cleanup_authorization(uuid,uuid,bigint,integer,timestamptz,jsonb,text,text)",
            "claimed_pipeline_connector_authorization(uuid,uuid,bigint,text,text,text,text,timestamptz,boolean,text,text)",
            "begin_retained_file(uuid,uuid,text,bigint,timestamptz)",
            "append_retained_file_chunk(uuid,uuid,text,integer,integer,bytea)",
            "seal_retained_file(uuid,uuid,text,bigint,text)",
            "read_retained_file(uuid,uuid,text,uuid)",
            "read_retained_file_chunk(uuid,uuid,text,uuid,integer)",
            "discard_retained_file(uuid,uuid,text)",
            "spend_ftp_artifact_permit(uuid,uuid,uuid,text,text,jsonb,text,text,timestamptz,jsonb,text,text,bigint,text)",
            "ftp_artifact_producer_authority(uuid,uuid,bigint,text,text)",
            "check_ftp_artifact_read(uuid,uuid,uuid,bigint,bigint,timestamptz,jsonb,text,text,bigint,text)",
        ):
            result = self.psql("SELECT has_function_privilege('braidplane_executor', 'public." + capability + "', 'EXECUTE');")
            self.assertEqual(result.stdout.strip(), "t", capability)
        submit = self.psql("SELECT has_function_privilege('braidplane_executor', 'public.mark_ftp_artifact_submitted(uuid,uuid,text,text,bigint,uuid)', 'EXECUTE');")
        self.assertEqual(submit.stdout.strip(), "f")
        intent = self.psql("SELECT has_table_privilege('braidplane_executor', 'public.pipeline_artifact_deliveries', 'SELECT');")
        self.assertEqual(intent.stdout.strip(), "f")
        unclaimed_producer = self.psql("SET ROLE braidplane_executor; SELECT public.ftp_artifact_producer_authority(NULL,NULL,0,'','') IS NULL;")
        self.assertEqual(unclaimed_producer.stdout.strip().splitlines()[-1], "t")
        for kind, scopes in (("schema", "'',''"), ("saved_query", "'',''"), ("git_branch", "'',''"), ("proposal_refresh", "''")):
            target = self.psql("SELECT has_table_privilege('braidplane_executor', 'public.execution_" + kind + "_targets', 'SELECT');")
            self.assertEqual(target.stdout.strip(), "f", kind)
            unclaimed = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_" + kind + "_authorization(NULL,NULL," + scopes + ") IS NULL;")
            self.assertEqual(unclaimed.stdout.strip().splitlines()[-1], "t", kind)
        unclaimed_probe = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_git_branch_authorization(NULL,NULL,'','','selectDataSourceProviderRepository') IS NULL;")
        self.assertEqual(unclaimed_probe.stdout.strip().splitlines()[-1], "t")
        denied_odcs = self.psql("SET ROLE braidplane_executor; SELECT * FROM public.execution_odcs_source_targets;", check=False)
        self.assertIn("permission denied", denied_odcs.stderr)
        unclaimed_odcs = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_odcs_source_authorization(NULL,NULL,'','') IS NULL;")
        self.assertEqual(unclaimed_odcs.stdout.strip().splitlines()[-1], "t")
        unclaimed_reconcile = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_project_git_source_authorization(NULL,NULL,'','','team/pipelines','pipelines:update') IS NULL;")
        self.assertEqual(unclaimed_reconcile.stdout.strip().splitlines()[-1], "t")
        unclaimed_cleanup = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_project_git_cleanup_authorization(NULL,NULL,0,0,NULL,'{}','','') IS NULL;")
        self.assertEqual(unclaimed_cleanup.stdout.strip().splitlines()[-1], "t")
        denied_cleanup = self.psql("SET ROLE braidplane_executor; SELECT * FROM public.execution_project_git_cleanup_targets;", check=False)
        self.assertIn("permission denied", denied_cleanup.stderr)
        unclaimed_backend = self.psql("SET ROLE braidplane_executor; SELECT public.check_reviewed_backend_dispatch(NULL,NULL);")
        self.assertEqual(unclaimed_backend.stdout.strip().splitlines()[-1], "f")
        unclaimed_backend_authority = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_reviewed_backend_authorization(NULL,NULL) IS NULL;")
        self.assertEqual(unclaimed_backend_authority.stdout.strip().splitlines()[-1], "t")
        denied_backend = self.psql("SET ROLE braidplane_executor; SELECT * FROM public.execution_reviewed_backend_targets;", check=False)
        self.assertIn("permission denied", denied_backend.stderr)
        denied_cleanup_facts = self.psql("SET ROLE braidplane_executor; SELECT public.queued_deleted_project_git_cleanup_facts(0,0,NULL,'','','','','');", check=False)
        self.assertIn("permission denied", denied_cleanup_facts.stderr)
        standing = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_standing_schema_authorization(NULL,NULL,'','','','','','') IS NULL;")
        self.assertEqual(standing.stdout.strip().splitlines()[-1], "t")
        run = self.psql("SET ROLE braidplane_executor; SELECT public.claimed_pipeline_connector_authorization(NULL,NULL,0,'','','','',NULL,false,'','') IS NULL;")
        self.assertEqual(run.stdout.strip().splitlines()[-1], "t")
        self.psql("SET ROLE braidplane_migrator; CREATE FUNCTION public.fixture_future_capability() RETURNS int LANGUAGE sql AS 'SELECT 1';")
        denied = self.psql("SET ROLE braidplane_executor; SELECT public.fixture_future_capability();", check=False)
        self.assertNotEqual(denied.returncode, 0)
        self.assertIn("permission denied", denied.stderr)
        self.psql("SET ROLE braidplane_runtime; SELECT public.fixture_future_capability();")
        for call in ("claim_next_execution_request()", "execution_request_metrics()", "connector_execution_admission_metrics()"):
            self.psql("SET ROLE braidplane_executor; SELECT * FROM " + call)
        self.psql("SET ROLE braidplane_executor; SELECT * FROM core_schema_migrations;")
        request = "11111111-1111-4111-8111-111111111111"
        old_claim = "22222222-2222-4222-8222-222222222222"
        self.psql(f"""
            INSERT INTO organizations (id, name, slug) VALUES (98, 'Inventory fixture', 'inventory-fixture');
            INSERT INTO execution_requests (id, organization_id, kind, state, request_ciphertext,
                deadline_at, lease_expires_at, expires_at, claim_token)
            VALUES ('{request}', 98, 'delegated_git_branch_list', 'running', decode('aa','hex'),
                now()+interval '1 minute', now()-interval '1 second', now()+interval '1 hour', '{old_claim}');
        """)
        reclaimed = self.psql(
            "SET ROLE braidplane_executor; SELECT state, claim_token FROM public.claim_next_execution_request();"
        ).stdout.strip().splitlines()[-1]
        state, new_claim = reclaimed.split("|")
        claim = str(uuid.UUID(new_claim))
        self.assertEqual(state, "running")
        self.assertNotEqual(claim, old_claim)
        self.psql(f"UPDATE execution_requests SET cancel_requested_at=now() WHERE id='{request}';")
        completed = self.psql(
            "SET ROLE braidplane_executor; SELECT "
            f"public.complete_execution_request('{request}','{claim}',decode('bb','hex'),true);"
        ).stdout.strip().splitlines()[-1]
        self.assertEqual(completed, "t")
        final = self.psql(
            f"SELECT state, result_ciphertext IS NULL FROM execution_requests WHERE id='{request}';"
        ).stdout.strip()
        self.assertEqual(final, "cancelled|t")

        request = "33333333-3333-4333-8333-333333333333"
        self.psql(f"""
            INSERT INTO execution_requests (id, organization_id, kind, state, request_ciphertext,
                deadline_at, lease_expires_at, expires_at, claim_token, started_at, cancel_requested_at)
            VALUES ('{request}', 98, 'delegated_odcs_source_snapshot', 'running', decode('aa','hex'),
                now()+interval '1 minute', now()-interval '1 second', now()+interval '1 hour', '{old_claim}', now(), now());
        """)
        recovered = self.psql(
            f"SET ROLE braidplane_executor; SELECT state FROM public.claim_next_execution_request() WHERE id='{request}';"
        ).stdout.strip().splitlines()[-1]
        self.assertEqual(recovered, "cancelled")
        ready_to_delete = self.psql(
            f"SELECT started_at IS NULL AND result_ciphertext IS NULL FROM execution_requests WHERE id='{request}';"
        ).stdout.strip()
        self.assertEqual(ready_to_delete, "t")
        late = self.psql(
            "SET ROLE braidplane_executor; "
            f"SELECT public.complete_execution_request('{request}','{old_claim}',decode('bb','hex'),true) IS NULL;"
        ).stdout.strip().splitlines()[-1]
        self.assertEqual(late, "t")

        unclaimed = self.psql("SET ROLE braidplane_executor; SELECT public.begin_retained_file(NULL,NULL,'fixture',1,now() + interval '1 minute');")
        self.assertEqual(unclaimed.stdout.strip().splitlines()[-1], "f")
        for sql in ("SELECT * FROM execution_proposal_targets", "SELECT * FROM authorization_scoped_grants",
                    "SELECT * FROM active_pipeline_proposal_authorities", "SELECT * FROM pipeline_proposal_refresh_bindings",
                    "SELECT * FROM gitlab_proposal_connection_bindings",
                    "SELECT gitlab_proposal_authority_matches(NULL, NULL)",
                    "SELECT * FROM delegated_proof_pending_creations",
                    "SELECT * FROM execution_pipeline_connector_targets", "SELECT * FROM queued_webhook_replay_provider_authorities",
                    "SELECT * FROM owned_standing_preflight_schema_jobs", "SELECT * FROM standing_preflight_schema_jobs",
                    "SELECT * FROM github_app_installations", "SELECT * FROM github_app_repositories",
                    "SELECT * FROM organization_gitlab_connections", "SELECT * FROM credential_oauth_grants",
                    "SELECT * FROM delegated_pipeline_connector_attempts", "SELECT webhook_replay_provider_digest(NULL, '')",
                    "SELECT * FROM postgres_capture_polls", "SELECT * FROM postgres_capture_checkpoints",
                    "SELECT * FROM credentials", "SELECT * FROM user_sessions", "SELECT * FROM execution_requests",
                    "CREATE TABLE public.forbidden(id int)", "DELETE FROM core_schema_migrations",
                    "SELECT * FROM claim_execution_request(gen_random_uuid())",
                    "SELECT * FROM claim_execution_request(gen_random_uuid(), true)",
                    "SELECT * FROM claim_execution_request(gen_random_uuid(), true, true)",
                    "SELECT * FROM retained_file_streams", "SELECT * FROM retained_file_chunks",
                    "SELECT retained_file_claim(NULL,NULL,NULL)"):
            with self.subTest(denied=sql):
                result = self.psql("SET ROLE braidplane_executor; " + sql, check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("permission denied", result.stderr)
        self.psql("SET ROLE braidplane_runtime; SELECT * FROM execution_request_metrics();")
        self.psql("SET ROLE braidplane_runtime; SELECT * FROM delegated_proof_pending_creations;")
        self.psql("GRANT fixture_inherited TO braidplane_executor;")
        rejected = self.psql(execution, check=False)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("no memberships", rejected.stderr)


if __name__ == "__main__":
    unittest.main()
