package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	s3connector "github.com/Braidplane/braidplane-core/connector/s3"
	pgconnector "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	credentialsrepo "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	queriesrepo "github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestNativeFileStreaming(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL and S3 fixtures")
	}
	endpoint := depsports.S3ConnectorEndpoint()
	fixtureURL, err := url.Parse(endpoint)
	require.NoError(t, err)
	const size = int64(9<<20) + 17
	budget := 3 * time.Minute
	if os.Getenv("BP_SQL_QUALIFICATION_OUTPUT") != "" {
		budget = 30 * time.Minute
	}
	ctx, cancel := context.WithTimeout(transportsecurity.WithPlaintext(t.Context()), budget)
	defer cancel()
	pool := openE2EPool(t)
	org := slug.Slug(fmt.Sprintf("native-file-%d", time.Now().UnixNano()))
	project, environment := defaultProjectSlug, slug.Slug("prod")
	seedOrganization(t, pool, org, "Native file transfer")
	seedPipelineDeploymentEnvironment(t, pool, org, project, environment)
	otherOrg := slug.Slug(org.String() + "-other")
	seedOrganization(t, pool, otherOrg, "Foreign file scope")
	seedPipelineDeploymentEnvironment(t, pool, otherOrg, project, environment)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
		require.NoError(t, err)
		_, err = pool.Exec(context.Background(), `DELETE FROM project_environments WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
		require.NoError(t, err)
		_, err = pool.Exec(context.Background(), `DELETE FROM organizations WHERE slug=$1`, org)
		require.NoError(t, err)
	})
	txm := postgres.NewTransactionManager(pool)
	encryption, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	credentialCipher, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": make([]byte, 32)}, nil)
	require.NoError(t, err)
	credentialsJSON := []byte(`{"access_key_id":"braidplane","secret_access_key":"braidplanepass"}`)
	encrypted, err := credentialCipher.Seal(crypto.CredentialScope{Tenant: org.String(), Resource: "fixture-credential", Purpose: "static-secret", SchemaVersion: 1}, credentialsJSON)
	require.NoError(t, err)
	config, err := json.Marshal(s3connector.Config{Region: "us-east-1", Bucket: "braidplane-fixtures", Endpoint: endpoint, ForcePathStyle: true, AllowPrivateHosts: true, TimeoutSeconds: 300})
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `WITH cred AS (INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload) SELECT id,'fixture-credential','static_secret','s3','active',$2 FROM organizations WHERE slug=$1 RETURNING id,organization_id) INSERT INTO data_sources(organization_id,credential_id,name,slug,type,config,is_active,read_only) SELECT organization_id,id,'Native files','objects','s3',$3,true,false FROM cred`, org, encrypted, config)
	require.NoError(t, err)
	pgConfig := pool.Config().ConnConfig
	// #nosec G117 -- fixture connection config leaves credentials empty; credentials use the encrypted test record below.
	sqlConfig, err := json.Marshal(pgconnector.Config{Host: pgConfig.Host, Port: int(pgConfig.Port), Database: pgConfig.Database, SSLMode: "disable", AllowPrivateHosts: true})
	require.NoError(t, err)
	sources := &fakes.DataSourceService{FindBySlugFn: func(_ context.Context, o, ds slug.Slug) (*datasourcessvc.DataSource, error) {
		require.Equal(t, org, o)
		if ds == "sql-source" {
			return &datasourcessvc.DataSource{Slug: ds, Type: model.DataSourceTypePostgres, Config: sqlConfig, IsActive: true, ReadOnly: true}, nil
		}
		require.Equal(t, slug.Slug("objects"), ds)
		return &datasourcessvc.DataSource{Slug: ds, Type: model.DataSourceTypeS3, Config: config, IsActive: true}, nil
	}}
	credentials, err := credentialssvc.New(txm, credentialsrepo.New(), credentialCipher, credentialssvc.ProviderRegistry{}, clock.New(), true)
	require.NoError(t, err)
	factory := func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
		return connector.NewConnector(transportsecurity.WithPlaintext(ctx), kind, config, credentials)
	}
	broker, err := executionbroker.New(txm, encryption, executionbroker.NewPollerDispatcher(), 5*time.Minute, factory, slog.New(slog.DiscardHandler), testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	defer func() { require.NoError(t, broker.Close()) }()
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer func() { stopWorker() }()
	require.NoError(t, broker.Start(workerCtx, 2))
	limits := queriessvc.ExecutionLimits{MaxFileBytes: size, QueryTimeout: 5 * time.Minute, ConnectorTimeout: 5 * time.Minute, MaxResultRows: 100, MaxResponseBytes: 1 << 20, ConnectorConcurrencyPerDataSource: 2, ConnectorConcurrencyQueueTimeout: time.Minute, ConnectorConcurrencyMaxQueued: 4, HTTPTimeout: 5 * time.Minute, HTTPMaxRedirects: 3, HTTPMaxRequestBytes: 1 << 20, HTTPMaxResponseBytes: 1 << 20, HTTPRetryAttempts: 1}
	queries, err := queriessvc.NewWithExecutionLimits(txm, queriesrepo.New(), sources, broker, credentials, clock.New(), limits, eventtest.NewProducer(nil))
	require.NoError(t, err)

	content := make([]byte, size)
	_, err = rand.Read(content)
	require.NoError(t, err)
	seed := bytes.NewReader(content)
	sourceHash := sha256.Sum256(content)
	independent := awss3.New(awss3.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint), UsePathStyle: true, Credentials: awscredentials.NewStaticCredentialsProvider("braidplane", "braidplanepass", "")})
	prefix := org.String() + "/"
	sourceKey, destinationKey := prefix+"source.bin", prefix+"destination.bin"
	for _, key := range []string{sourceKey, destinationKey} {
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cleanupCancel()
			_, err := independent.DeleteObject(cleanupCtx, &awss3.DeleteObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
			require.NoError(t, err)
		})
	}
	_, err = independent.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(sourceKey), Body: seed, ContentLength: aws.Int64(size)})
	require.NoError(t, err)
	fileContract := &payload.Contract{Name: "native-file", Representation: model.ContractRepresentationFile}
	pipeline := &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: "native-transfer", Name: "Native file transfer"}, Steps: []pipelinespec.Step{
		{Kind: "query", Slug: "read", Query: &pipelinespec.QueryRef{DataSourceSlug: "objects", OperationType: "s3", OperationInline: map[string]any{"type": "s3", "operation": "read", "key": sourceKey, "format": "file"}, OutputContract: fileContract}},
		{Kind: "sink", Slug: "write", Sink: &pipelinespec.SinkSpec{Input: &pipelinespec.StepInput{FromStep: "read"}, InputContract: fileContract, DataSourceSlug: "objects", OperationType: "s3", OperationInline: map[string]any{"type": "s3", "operation": "write", "key": destinationKey, "format": "file", "content": "{{input}}", "overwrite": true}, Config: map[string]any{"key": destinationKey, "format": "file", "overwrite": true}, IdempotencyClass: pipelinespec.SinkIdempotencyClassNaturallyIdempotent}},
	}}
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelinesrepo.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	materializePipelines(t, ctx, store, org, project, pipeline)
	spec, err := store.FindSpec(ctx, org, project, pipeline.Metadata.Slug)
	require.NoError(t, err)
	require.NotNil(t, spec.CurrentVersionID)
	runs := pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New())
	runner, err := pipelineruntime.NewRunner(fileTransferQueryAdapter{queries}, clock.New(), runs, sources, pipelineruntime.NewSinkRuntime(queries, testSinkEffectLedger(t, txm)))
	require.NoError(t, err)
	run, err := runner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "file-transfer", Pipeline: pipeline, PipelineVersionID: *spec.CurrentVersionID})
	require.NoError(t, err)
	require.NotNil(t, run)
	require.Equal(t, "succeeded", run.Timeline.Status)
	got, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey)})
	require.NoError(t, err)
	destinationHash := sha256.New()
	readBytes, err := io.CopyBuffer(destinationHash, got.Body, make([]byte, 64<<10))
	require.NoError(t, err)
	require.NoError(t, got.Body.Close())
	require.Equal(t, size, readBytes)
	require.Equal(t, sourceHash[:], destinationHash.Sum(nil))
	var maxChunk, envelopeBytes, plainBytes, chunks int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT COALESCE(max(octet_length(chunk.ciphertext)),0) FROM retained_file_streams stream JOIN retained_file_chunks chunk ON chunk.request_id=stream.request_id WHERE stream.organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org).Scan(&maxChunk))
	require.NoError(t, pool.QueryRow(ctx, `SELECT COALESCE(sum(size_bytes),0),COALESCE(sum(chunk_count),0) FROM retained_file_streams WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND sealed`, org).Scan(&plainBytes, &chunks))
	require.Equal(t, size, plainBytes)
	require.Equal(t, (size+filestream.ChunkBytes-1)/filestream.ChunkBytes, chunks)
	require.NoError(t, pool.QueryRow(ctx, `SELECT COALESCE(max(octet_length(request_ciphertext)+COALESCE(octet_length(result_ciphertext),0)),0) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org).Scan(&envelopeBytes))
	require.LessOrEqual(t, maxChunk, int64(filestream.ChunkBytes+1024))
	require.Less(t, envelopeBytes, int64(1<<20))
	checkpoint, err := runs.GetCheckpoint(ctx, org, project, environment, "file-transfer")
	require.NoError(t, err)
	checkpointJSON, err := json.Marshal(checkpoint)
	require.NoError(t, err)
	require.Less(t, len(checkpointJSON), 1<<20)
	t.Run("checkpoint and file pins require one snapshot", func(t *testing.T) {
		read := func(ctx context.Context, _ postgres.DBTX) error {
			_, err := runs.GetCheckpoint(ctx, org, project, environment, "file-transfer")
			return err
		}
		require.ErrorContains(t, txm.RunInTx(ctx, read), "consistent snapshot must be selected before the outer transaction")
		require.NoError(t, txm.RunInTx(postgres.WithConsistentSnapshot(ctx), read))
	})
	t.Run("checkpoint recovery refuses missing retained file input", func(t *testing.T) {
		_, err := pool.Exec(ctx, `DELETE FROM pipeline_checkpoint_files pin USING pipeline_checkpoint pc WHERE pin.checkpoint_id=pc.id AND pc.run_slug='file-transfer' AND pc.project_environment_id=(SELECT pe.id FROM project_environments pe JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id JOIN environments e ON e.id=pe.environment_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment)
		require.NoError(t, err)
		var before, after int
		const countRequests = `SELECT count(*) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`
		require.NoError(t, pool.QueryRow(ctx, countRequests, org).Scan(&before))
		_, err = runner.Replay(ctx, pipelineruntime.ReplayRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, SourceRunSlug: "file-transfer", ReplayRunSlug: "refused", FromStep: "read", PipelineVersionID: *spec.CurrentVersionID})
		require.ErrorIs(t, err, pipelineruntime.ErrReplayUnsupportedMode)
		require.Contains(t, xerror.PublicDetail(err), "Retained file bytes are unavailable")
		require.NoError(t, pool.QueryRow(ctx, countRequests, org).Scan(&after))
		require.Equal(t, before, after, "recovery must not reread the source or redispatch the sink")
	})

	t.Run("SQL snapshot crosses retained broker and S3 sink", func(t *testing.T) {
		// #nosec G117 -- synthetic package-owned database credentials are sealed before persistence.
		credentialData, err := json.Marshal(pgconnector.Credentials{Username: pgConfig.User, Password: pgConfig.Password})
		require.NoError(t, err)
		encryptedSQL, err := credentialCipher.Seal(crypto.CredentialScope{Tenant: org.String(), Resource: "sql-credential", Purpose: "static-secret", SchemaVersion: 1}, credentialData)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `WITH cred AS (INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload) SELECT id,'sql-credential','static_secret','postgres','active',$2 FROM organizations WHERE slug=$1 RETURNING id,organization_id) INSERT INTO data_sources(organization_id,credential_id,name,slug,type,config,is_active,read_only) SELECT organization_id,id,'SQL export','sql-source','postgres',$3,true,true FROM cred`, org, encryptedSQL, sqlConfig)
		require.NoError(t, err)
		const rowCount = 1_000_000
		qualificationOutput := os.Getenv("BP_SQL_QUALIFICATION_OUTPUT")
		sqlLimits := limits
		sqlLimits.MaxResultRows = 1000
		sqlLimits.StreamMaxRows = 0
		sqlLimits.MaxFileBytes = 128 << 20
		sqlLimits.QueryTimeout = 30 * time.Second
		sqlLimits.ConnectorTimeout = 30 * time.Second
		if qualificationOutput != "" {
			sqlLimits.MaxFileBytes = 2 << 30
			sqlLimits.QueryTimeout = limits.QueryTimeout
			sqlLimits.ConnectorTimeout = limits.ConnectorTimeout
		}
		t.Logf("million-row SQL-to-S3: stream_max_rows=%d max_result_rows=%d max_file_bytes=%d query_timeout=%s connector_timeout=%s broker_request_timeout=5m; S3 timeout=300s", sqlLimits.StreamMaxRows, sqlLimits.MaxResultRows, sqlLimits.MaxFileBytes, sqlLimits.QueryTimeout, sqlLimits.ConnectorTimeout)
		sqlQueries, err := queriessvc.NewWithExecutionLimits(txm, queriesrepo.New(), sources, broker, credentials, clock.New(), sqlLimits, eventtest.NewProducer(nil))
		require.NoError(t, err)
		sqlRunner, err := pipelineruntime.NewRunner(fileTransferQueryAdapter{sqlQueries}, clock.New(), runs, sources, pipelineruntime.NewSinkRuntime(sqlQueries, testSinkEffectLedger(t, txm)))
		require.NoError(t, err)
		key := prefix + "sql-result.json"
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cleanupCancel()
			_, err := independent.DeleteObject(cleanupCtx, &awss3.DeleteObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
			require.NoError(t, err)
		})
		sqlPipeline := &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: "sql-transfer", Name: "SQL transfer"}, Steps: []pipelinespec.Step{
			{Kind: "query", Slug: "read", Query: &pipelinespec.QueryRef{DataSourceSlug: "sql-source", OperationType: "sql", OperationInline: map[string]any{"type": "postgres", "sql": fmt.Sprintf("SELECT i::integer AS order_id, i %% 100000 AS amount_cents, repeat('x',32) AS payload FROM generate_series(1,%d) i ORDER BY i", rowCount), "format": "file"}, OutputContract: fileContract}},
			{Kind: "sink", Slug: "write", Sink: &pipelinespec.SinkSpec{Input: &pipelinespec.StepInput{FromStep: "read"}, InputContract: fileContract, DataSourceSlug: "objects", OperationType: "s3", OperationInline: map[string]any{"type": "s3", "operation": "write", "key": key, "format": "file", "content": "{{input}}", "overwrite": true}, Config: map[string]any{"key": key, "format": "file", "overwrite": true}, IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe}},
		}}
		if qualificationOutput != "" {
			sqlPipeline.Steps[1].Sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassNaturallyIdempotent
			_, err = pool.Exec(ctx, `CREATE TABLE large_recovery_source(changed boolean NOT NULL); INSERT INTO large_recovery_source VALUES(false)`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := pool.Exec(context.WithoutCancel(ctx), `DROP TABLE large_recovery_source`)
				require.NoError(t, err)
			})
			sqlPipeline.Steps[0].Query.OperationInline["sql"] = "SELECT i::integer AS order_id, i % 100000 AS amount_cents, CASE WHEN changed THEN repeat('changed',146) ELSE repeat(md5(i::text),32) END AS payload FROM generate_series(1,1000000) i CROSS JOIN large_recovery_source ORDER BY i"
			t.Logf("large SQL profile rows=%d limits=%+v broker_workers=2 broker_deadline=5m outer_budget=%s", rowCount, sqlLimits, budget)
		}
		materializePipelines(t, ctx, store, org, project, pipeline, sqlPipeline)
		started := time.Now()
		sqlSpec, err := store.FindSpec(ctx, org, project, sqlPipeline.Metadata.Slug)
		require.NoError(t, err)
		require.NotNil(t, sqlSpec.CurrentVersionID)
		sqlRun, err := sqlRunner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "sql-transfer", Pipeline: sqlPipeline, PipelineVersionID: *sqlSpec.CurrentVersionID})
		require.NoError(t, err)
		require.Equal(t, "succeeded", sqlRun.Timeline.Status)
		object, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
		require.NoError(t, err)
		defer func() { require.NoError(t, object.Body.Close()) }()
		var verifiedBytes int64
		var verifiedDigest string
		if qualificationOutput == "" {
			verifiedBytes, verifiedDigest = checkSQLFile(t, object.Body, rowCount)
		} else {
			// #nosec G703 -- operator-selected synthetic evidence path, not request input.
			output, err := os.Create(qualificationOutput)
			require.NoError(t, err)
			digest := sha256.New()
			verifiedBytes, err = io.Copy(io.MultiWriter(output, digest), object.Body)
			require.NoError(t, err)
			require.NoError(t, output.Close())
			verifiedDigest = hex.EncodeToString(digest.Sum(nil))
			t.Logf("large SQL transfer+download elapsed=%s bytes=%d sha256=%s output=%s", time.Since(started), verifiedBytes, verifiedDigest, qualificationOutput)
		}
		require.Equal(t, verifiedBytes, *object.ContentLength)
		var retainedBytes int64
		var retainedDigest string
		var chunks int
		require.NoError(t, pool.QueryRow(ctx, `SELECT f.size_bytes,f.sha256,f.chunk_count FROM retained_file_streams f JOIN execution_requests r ON r.id=f.request_id JOIN data_sources d ON d.id=r.data_source_id WHERE f.organization_id=(SELECT id FROM organizations WHERE slug=$1) AND d.slug='sql-source' AND f.sealed`, org).Scan(&retainedBytes, &retainedDigest, &chunks))
		require.Equal(t, verifiedBytes, retainedBytes)
		require.Equal(t, verifiedDigest, retainedDigest)
		t.Logf("independent destination verification: rows=%d bytes=%d sha256=%s retained_chunks=%d", rowCount, verifiedBytes, verifiedDigest, chunks)
		t.Logf("SQL retained plaintext_bytes=%d chunks=%d", retainedBytes, chunks)
		t.Run("private file checkpoint scope and atomicity", func(t *testing.T) {
			checkpoint, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
			require.NoError(t, err)
			content, ok := checkpoint.Results["read"].Payload()
			require.True(t, ok)
			require.NotNil(t, content.FileReference)
			encoded, err := json.Marshal(checkpoint)
			require.NoError(t, err)
			require.NotContains(t, string(encoded), content.FileReference.ID, "public checkpoint JSON must omit file capabilities")
			changed := *checkpoint
			changed.Results = map[slug.Slug]*pipelinerun.StepResult{"read": checkpoint.Results["read"].Clone()}
			changedContent, _ := changed.Results["read"].Payload()
			changedContent.FileReference.SizeBytes++
			require.ErrorIs(t, runs.SaveCheckpoint(ctx, org, project, environment, "sql-transfer", changed), filestream.ErrUnavailable)
			preserved, err := runs.GetCheckpoint(ctx, org, project, environment, "sql-transfer")
			require.NoError(t, err)
			preservedContent, _ := preserved.Results["read"].Payload()
			require.Equal(t, content.FileReference, preservedContent.FileReference)
			materializePipelines(t, ctx, store, otherOrg, project, sqlPipeline)
			otherSpec, err := store.FindSpec(ctx, otherOrg, project, sqlPipeline.Metadata.Slug)
			require.NoError(t, err)
			_, err = pipelineruns.New().CreateRun(ctx, pool, otherOrg, project, environment, &pipelineruns.CreateRunParams{PipelineVersionID: *otherSpec.CurrentVersionID, PipelineSlug: sqlPipeline.Metadata.Slug.String(), RunSlug: "sql-transfer", Status: "running", StartedAt: time.Now(), Timeline: []byte(`{"events":[]}`)})
			require.NoError(t, err)
			require.ErrorIs(t, runs.SaveCheckpoint(ctx, otherOrg, project, environment, "sql-transfer", *checkpoint), filestream.ErrUnavailable)
			_, err = runs.GetCheckpoint(ctx, otherOrg, project, environment, "sql-transfer")
			require.ErrorIs(t, err, pipelinerun.ErrReplayCheckpointNotFound, "a rejected foreign file must roll back the checkpoint write")
		})
		t.Run("concurrent checkpoint pin and expiry", func(t *testing.T) {
			checkCheckpointExpiryRace(t, ctx, pool, txm, runs, org, project, environment)
		})
		t.Run("maintenance separates file and request expiry", func(t *testing.T) {
			checkFileMaintenance(t, ctx, pool, txm, broker, org, otherOrg)
		})
		t.Run("checkpoint retention follows current policy", func(t *testing.T) {
			checkCheckpointRetentionPolicy(t, ctx, pool, txm, encryption, runs, org, project, environment)
		})
		if qualificationOutput != "" {
			t.Run("large SQL failure boundaries", func(t *testing.T) {
				qualifyLargeSQLFaults(t, ctx, pool, org, project, environment, sqlPipeline, *sqlSpec.CurrentVersionID, sqlRunner, runs, independent, key, &config, stopWorker, verifiedBytes, verifiedDigest, qualificationOutput)
			})
			workerCtx, stopWorker = context.WithCancel(ctx)
			require.NoError(t, broker.Start(workerCtx, 2))
		}
		_, err = sqlQueries.ExecuteInline(ctx, org, "sql-source", map[string]any{"type": "postgres", "format": "file", "sql": "SELECT 1 AS duplicate, 2 AS duplicate"}, nil)
		require.Error(t, err)
		require.Contains(t, xerror.PublicDetail(err), "unique column names", "unsupported query shapes must retain a safe actionable diagnostic through the broker")

		t.Run("SQL checkpoint recovery refuses reread and redispatch", func(t *testing.T) {
			_, err := pool.Exec(ctx, `DELETE FROM pipeline_checkpoint_files pin USING pipeline_checkpoint pc WHERE pin.checkpoint_id=pc.id AND pc.run_slug='sql-transfer' AND pc.project_environment_id=(SELECT pe.id FROM project_environments pe JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id JOIN environments e ON e.id=pe.environment_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment)
			require.NoError(t, err)
			var before, after int
			const countRequests = `SELECT count(*) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`
			require.NoError(t, pool.QueryRow(ctx, countRequests, org).Scan(&before))
			_, err = sqlRunner.Replay(ctx, pipelineruntime.ReplayRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, SourceRunSlug: "sql-transfer", ReplayRunSlug: "sql-refused", FromStep: "read", PipelineVersionID: *sqlSpec.CurrentVersionID})
			require.ErrorIs(t, err, pipelineruntime.ErrReplayUnsupportedMode)
			require.NoError(t, pool.QueryRow(ctx, countRequests, org).Scan(&after))
			require.Equal(t, before, after)
		})
		t.Run("SQL cancellation releases connector admission", func(t *testing.T) {
			serialLimits := sqlLimits
			serialLimits.ConnectorConcurrencyPerDataSource = 1
			serialLimits.StreamMaxRows = 0
			serialLimits.MaxFileBytes = 8 << 20 // Allow a persisted chunk before the source pauses.
			serialQueries, err := queriessvc.NewWithExecutionLimits(txm, queriesrepo.New(), sources, broker, credentials, clock.New(), serialLimits, eventtest.NewProducer(nil))
			require.NoError(t, err)
			cancelCtx, cancelSource := context.WithCancel(ctx)
			defer cancelSource()
			cancelled := make(chan error, 1)
			go func() {
				_, err := serialQueries.ExecuteInline(cancelCtx, org, "sql-source", map[string]any{"type": "postgres", "format": "file", "sql": "SELECT i AS id, repeat('x',1024) AS payload, CASE WHEN i=2000 THEN pg_sleep(30) END AS paused FROM generate_series(1,4000) i"}, nil)
				cancelled <- err
			}()
			require.Eventually(t, func() bool {
				var chunks int
				err := pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_chunks c JOIN retained_file_streams f ON f.request_id=c.request_id WHERE f.organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT f.sealed`, org).Scan(&chunks)
				return err == nil && chunks > 0
			}, 10*time.Second, 20*time.Millisecond)
			cancelSource()
			select {
			case err := <-cancelled:
				require.Error(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("SQL source did not acknowledge cancellation")
			}
			require.Eventually(t, func() bool {
				var active int
				err := pool.QueryRow(ctx, `SELECT count(*) FROM execution_requests r JOIN data_sources d ON d.id=r.data_source_id WHERE r.organization_id=(SELECT id FROM organizations WHERE slug=$1) AND d.slug='sql-source' AND r.state IN ('pending','running')`, org).Scan(&active)
				return err == nil && active == 0
			}, 10*time.Second, 20*time.Millisecond)
			res, err := serialQueries.ExecuteInline(ctx, org, "sql-source", map[string]any{"type": "postgres", "format": "file", "sql": "SELECT 1 AS id"}, nil)
			require.NoError(t, err)
			require.NoError(t, res.Error())
			// Cancellation invalidates the live claim, so partial input remains
			// unreadable until maintenance expires it rather than weakening claim checks.
			var stagedChunks int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_chunks c JOIN retained_file_streams f ON f.request_id=c.request_id WHERE f.organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT f.sealed`, org).Scan(&stagedChunks))
			require.Positive(t, stagedChunks)
			_, err = pool.Exec(ctx, `UPDATE retained_file_streams SET expires_at=clock_timestamp()-interval '1 second' WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT sealed`, org)
			require.NoError(t, err)
			err = expireFileInputs(ctx, txm)
			require.NoError(t, err)
			var incomplete int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_streams WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT sealed`, org).Scan(&incomplete))
			require.Zero(t, incomplete)
		})

		var smallObjectBytes int64
		for _, limitKind := range []string{"rows", "bytes"} {
			for offset := -1; offset <= 1; offset++ {
				name := fmt.Sprintf("sql-%s-%d", limitKind, offset+1)
				t.Run(name, func(t *testing.T) {
					caseLimits := sqlLimits
					caseLimits.StreamMaxRows = 3
					if limitKind == "rows" {
						caseLimits.StreamMaxRows += offset
					} else {
						caseLimits.MaxFileBytes = smallObjectBytes + int64(offset)
					}
					caseQueries, err := queriessvc.NewWithExecutionLimits(txm, queriesrepo.New(), sources, broker, credentials, clock.New(), caseLimits, eventtest.NewProducer(nil))
					require.NoError(t, err)
					caseRunner, err := pipelineruntime.NewRunner(fileTransferQueryAdapter{caseQueries}, clock.New(), runs, sources, pipelineruntime.NewSinkRuntime(caseQueries, testSinkEffectLedger(t, txm)))
					require.NoError(t, err)
					casePipeline := *sqlPipeline
					casePipeline.Metadata.Slug = slug.Slug(name)
					casePipeline.Steps = append([]pipelinespec.Step(nil), sqlPipeline.Steps...)
					query := *sqlPipeline.Steps[0].Query
					query.OperationInline = map[string]any{"type": "postgres", "format": "file", "sql": "SELECT i::integer AS order_id, i % 100000 AS amount_cents, repeat('x',32) AS payload FROM generate_series(1,3) i ORDER BY i"}
					casePipeline.Steps[0].Query = &query
					materializePipelines(t, ctx, store, org, project, pipeline, sqlPipeline, &casePipeline)
					caseSpec, err := store.FindSpec(ctx, org, project, casePipeline.Metadata.Slug)
					require.NoError(t, err)
					prior, err := independent.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
					require.NoError(t, err)
					_, runErr := caseRunner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: name, Pipeline: &casePipeline, PipelineVersionID: *caseSpec.CurrentVersionID})
					if offset < 0 {
						if limitKind == "rows" {
							require.ErrorIs(t, runErr, xerror.ExecutionRowLimitExceeded())
							require.Contains(t, xerror.PublicDetail(runErr), "execution_limits.stream_max_rows")
						} else {
							require.ErrorIs(t, runErr, xerror.ExecutionResponseSizeExceeded())
							require.Contains(t, xerror.PublicDetail(runErr), "execution_limits.max_file_bytes")
						}
						after, err := independent.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
						require.NoError(t, err)
						require.Equal(t, prior.ETag, after.ETag)
						require.Equal(t, prior.ContentLength, after.ContentLength)
						var incomplete int
						require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_streams WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT sealed`, org).Scan(&incomplete))
						require.Zero(t, incomplete)
						return
					}
					require.NoError(t, runErr)
					got, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(key)})
					require.NoError(t, err)
					smallObjectBytes, _ = checkSQLFile(t, got.Body, 3)
					require.NoError(t, got.Body.Close())
				})
			}
		}
	})

	t.Run("effective byte limits preserve prior good output", func(t *testing.T) {
		// A request can choose a smaller allowance than the operator's ceiling.
		// Keep these boundary cases tiny while exercising the same full pipeline.
		boundedLimits := limits
		boundedLimits.MaxFileBytes = 16
		boundedQueries, err := queriessvc.NewWithExecutionLimits(txm, queriesrepo.New(), sources, broker, credentials, clock.New(), boundedLimits, eventtest.NewProducer(nil))
		require.NoError(t, err)
		boundedRunner, err := pipelineruntime.NewRunner(fileTransferQueryAdapter{boundedQueries}, clock.New(), runs, sources, pipelineruntime.NewSinkRuntime(boundedQueries, testSinkEffectLedger(t, txm)))
		require.NoError(t, err)
		for _, tc := range []struct {
			name string
			size int
		}{{"below", 15}, {"at", 16}, {"above", 17}} {
			t.Run(tc.name, func(t *testing.T) {
				input := bytes.Repeat([]byte("x"), tc.size)
				priorGood := []byte("prior-good")
				inputKey, outputKey := prefix+tc.name+"-source.bin", prefix+tc.name+"-destination.bin"
				for _, object := range []struct {
					key  string
					body []byte
				}{{inputKey, input}, {outputKey, priorGood}} {
					_, err := independent.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(object.key), Body: bytes.NewReader(object.body)})
					require.NoError(t, err)
					t.Cleanup(func() {
						cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
						defer cleanupCancel()
						_, err := independent.DeleteObject(cleanupCtx, &awss3.DeleteObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(object.key)})
						require.NoError(t, err)
					})
				}
				pipeline.Metadata.Slug = slug.Slug("limit-" + tc.name)
				pipeline.Steps[0].Query.OperationInline["key"] = inputKey
				pipeline.Steps[1].Sink.OperationInline["key"] = outputKey
				pipeline.Steps[1].Sink.Config["key"] = outputKey
				materializePipelines(t, ctx, store, org, project, pipeline)
				version, err := store.FindSpec(ctx, org, project, pipeline.Metadata.Slug)
				require.NoError(t, err)
				outcome, err := boundedRunner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "limit-" + tc.name, Pipeline: pipeline, PipelineVersionID: *version.CurrentVersionID})
				expected := input
				if tc.size > 16 {
					require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
					require.Equal(t, "failed", outcome.Timeline.Status)
					expected = priorGood
				} else {
					require.NoError(t, err)
					require.Equal(t, "succeeded", outcome.Timeline.Status)
				}
				readback, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(outputKey)})
				require.NoError(t, err)
				body, err := io.ReadAll(io.LimitReader(readback.Body, 32))
				require.NoError(t, err)
				require.NoError(t, readback.Body.Close())
				require.Equal(t, expected, body)
			})
		}
		var incomplete, active int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_streams WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT sealed`, org).Scan(&incomplete))
		require.Zero(t, incomplete)
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND state='running'`, org).Scan(&active))
		require.Zero(t, active)
	})

	t.Run("BrokenStreamsNeverImplySuccessfulDelivery", func(t *testing.T) {
		faultSize := size
		var cutRead, loseCompletion, holdPart atomic.Bool
		var sourceReads, completions, partRequests atomic.Int32
		var holdPartNumber atomic.Int32
		holdPartNumber.Store(1)
		partBlocked, releasePart := make(chan struct{}, 1), make(chan struct{})
		proxy := httputil.NewSingleHostReverseProxy(fixtureURL) // #nosec G704 -- test entry restricts this operator-selected fixture to HTTP loopback.
		proxy.ModifyResponse = func(response *http.Response) error {
			if response.Request.Method == http.MethodGet && response.StatusCode == http.StatusOK {
				sourceReads.Add(1)
				if cutRead.Load() {
					// Keep the declared full length while cutting the actual socket body.
					response.Body = &cutFileResponseBody{Reader: io.LimitReader(response.Body, min(int64(2<<20), faultSize/2)), Closer: response.Body}
				}
			}
			if response.Request.Method == http.MethodPost && response.Request.URL.Query().Has("uploadId") && response.StatusCode == http.StatusOK {
				completions.Add(1)
				if loseCompletion.Load() {
					_, err := io.Copy(io.Discard, response.Body)
					_ = response.Body.Close()
					if err != nil {
						return err
					}
					return io.ErrUnexpectedEOF
				}
			}
			return nil
		}
		proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = connection.Close()
			}
		}
		faultServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Query().Has("partNumber") {
				partRequests.Add(1)
			}
			if holdPart.Load() && r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == strconv.Itoa(int(holdPartNumber.Load())) {
				select {
				case partBlocked <- struct{}{}:
				default:
				}
				select {
				case <-r.Context().Done():
				case <-releasePart:
				}
				return
			}
			proxy.ServeHTTP(w, r)
		}))
		defer func() {
			close(releasePart)
			faultServer.Close()
		}()
		config, err = json.Marshal(s3connector.Config{Region: "us-east-1", Bucket: "braidplane-fixtures", Endpoint: faultServer.URL, ForcePathStyle: true, AllowPrivateHosts: true, TimeoutSeconds: 300})
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `UPDATE data_sources SET config=$2 WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND slug='objects'`, org, config)
		require.NoError(t, err)
		// At the standard sample sizes, the cut follows two persisted chunks.
		// Keep the multipart failure fixture bounded.
		_, err = independent.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(sourceKey), Body: io.NewSectionReader(seed, 0, faultSize), ContentLength: aws.Int64(faultSize)})
		require.NoError(t, err)
		priorGood := []byte("prior-good-after-interruption")
		_, err = independent.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey), Body: bytes.NewReader(priorGood)})
		require.NoError(t, err)
		pipeline.Metadata.Slug = "stream-faults"
		pipeline.Steps[0].Query.OperationInline["key"] = sourceKey
		pipeline.Steps[1].Sink.OperationInline["key"] = destinationKey
		pipeline.Steps[1].Sink.Config["key"] = destinationKey
		materializePipelines(t, ctx, store, org, project, pipeline)
		version, err := store.FindSpec(ctx, org, project, pipeline.Metadata.Slug)
		require.NoError(t, err)
		cutRead.Store(true)
		failed, err := runner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "cut-source", Pipeline: pipeline, PipelineVersionID: *version.CurrentVersionID})
		require.Error(t, err)
		require.Equal(t, "failed", failed.Timeline.Status)
		require.EqualValues(t, 1, sourceReads.Load(), "a broken body must not silently restart the source")
		require.Zero(t, completions.Load(), "partial source input must never reach sink publication")
		readback, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey)})
		require.NoError(t, err)
		body, err := io.ReadAll(readback.Body)
		require.NoError(t, err)
		require.NoError(t, readback.Body.Close())
		require.Equal(t, priorGood, body)
		var unsealed int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM retained_file_streams WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND NOT sealed`, org).Scan(&unsealed))
		require.Zero(t, unsealed, "failed source chunks must be discarded")

		cutRead.Store(false)
		loseCompletion.Store(true)
		uncertain, err := runner.Run(ctx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "lost-completion", Pipeline: pipeline, PipelineVersionID: *version.CurrentVersionID})
		require.Error(t, err)
		require.Equal(t, "failed", uncertain.Timeline.Status)
		require.EqualValues(t, 2, sourceReads.Load(), "an explicit new run reads the source again")
		require.EqualValues(t, 1, completions.Load(), "a missing completion acknowledgement must not trigger another publication")
		var effectState string
		require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM pipeline_sink_effects WHERE run_slug='lost-completion' AND project_environment_id=(SELECT pe.id FROM project_environments pe JOIN environments e ON e.id=pe.environment_id JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment).Scan(&effectState))
		require.Equal(t, "in_progress", effectState, "uncertain acknowledgement must never mark the effect successful")
		readback, err = independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey)})
		require.NoError(t, err)
		actualHash, expectedHash := sha256.New(), sha256.New()
		n, err := io.Copy(actualHash, readback.Body)
		require.NoError(t, err)
		require.NoError(t, readback.Body.Close())
		_, err = io.Copy(expectedHash, io.NewSectionReader(seed, 0, faultSize))
		require.NoError(t, err)
		require.Equal(t, faultSize, n)
		require.Equal(t, expectedHash.Sum(nil), actualHash.Sum(nil), "provider committed the complete object despite losing its acknowledgement")
		uploads, err := independent.ListMultipartUploads(ctx, &awss3.ListMultipartUploadsInput{Bucket: aws.String("braidplane-fixtures"), Prefix: aws.String(prefix)})
		require.NoError(t, err)
		require.Empty(t, uploads.Uploads, "a committed object must not leave an open multipart upload")
		_, err = pool.Exec(ctx, `DELETE FROM pipeline_checkpoint_files pin USING pipeline_checkpoint pc WHERE pin.checkpoint_id=pc.id AND pc.run_slug='lost-completion' AND pc.project_environment_id=(SELECT pe.id FROM project_environments pe JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id JOIN environments e ON e.id=pe.environment_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment)
		require.NoError(t, err)
		_, err = runner.Replay(ctx, pipelineruntime.ReplayRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, SourceRunSlug: "lost-completion", ReplayRunSlug: "lost-completion-replay", FromStep: "read", PipelineVersionID: *version.CurrentVersionID})
		require.ErrorIs(t, err, pipelineruntime.ErrReplayUnsupportedMode)
		require.EqualValues(t, 2, sourceReads.Load(), "refused recovery must not reread a potentially changed source")
		require.EqualValues(t, 1, completions.Load(), "refused recovery must not repeat an uncertain publication")

		loseCompletion.Store(false)
		holdPart.Store(true)
		priorParts := partRequests.Load()
		cancelCtx, cancelTransfer := context.WithCancel(ctx)
		defer cancelTransfer()
		cancelled := make(chan error, 1)
		go func() {
			_, err := runner.Run(cancelCtx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "cancel-blocked-upload", Pipeline: pipeline, PipelineVersionID: *version.CurrentVersionID})
			cancelled <- err
		}()
		select {
		case <-partBlocked:
		case <-time.After(20 * time.Second):
			t.Fatal("native upload never reached the blocked destination")
		}
		select {
		case err := <-cancelled:
			t.Fatalf("blocked destination unexpectedly completed: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		require.EqualValues(t, 1, completions.Load(), "backpressure must prevent publication")
		require.Equal(t, priorParts+1, partRequests.Load(), "a blocked part must prevent dispatch of subsequent parts")
		cancelTransfer()
		select {
		case err := <-cancelled:
			require.Error(t, err)
		case <-time.After(20 * time.Second):
			t.Fatal("cancelled native upload failed to stop")
		}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			uploads, err := independent.ListMultipartUploads(ctx, &awss3.ListMultipartUploadsInput{Bucket: aws.String("braidplane-fixtures"), Prefix: aws.String(prefix)})
			assert.NoError(c, err)
			if uploads != nil {
				assert.Empty(c, uploads.Uploads, "cancelled upload must abort provider-side partial state")
			}
			var active int
			err = pool.QueryRow(ctx, `SELECT count(*) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND state='running'`, org).Scan(&active)
			assert.NoError(c, err)
			assert.Zero(c, active)
		}, 20*time.Second, 50*time.Millisecond)
		require.EqualValues(t, 1, completions.Load(), "cancellation must not publish the blocked object")
		readback, err = independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey)})
		require.NoError(t, err)
		actualHash.Reset()
		n, err = io.Copy(actualHash, readback.Body)
		require.NoError(t, err)
		require.NoError(t, readback.Body.Close())
		require.Equal(t, faultSize, n)
		require.Equal(t, expectedHash.Sum(nil), actualHash.Sum(nil), "cancelled upload must preserve the prior complete object")

		t.Run("ExecutorLossRefusesRedispatch", func(t *testing.T) {
			// Stop in-process pollers so only the owned child can claim this write.
			stopWorker()
			worker := startNativeFileExecutor(ctx, t)
			t.Cleanup(func() {
				cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
				defer cleanupCancel()
				uploads, err := independent.ListMultipartUploads(cleanupCtx, &awss3.ListMultipartUploadsInput{Bucket: aws.String("braidplane-fixtures"), Prefix: aws.String(prefix)})
				require.NoError(t, err)
				for _, upload := range uploads.Uploads {
					_, err := independent.AbortMultipartUpload(cleanupCtx, &awss3.AbortMultipartUploadInput{Bucket: aws.String("braidplane-fixtures"), Key: upload.Key, UploadId: upload.UploadId})
					require.NoError(t, err)
				}
			})
			readsBefore, partsBefore := sourceReads.Load(), partRequests.Load()
			crashPart := int32(1)
			if faultSize > 8<<20 {
				crashPart = 2
			}
			holdPartNumber.Store(crashPart)
			crashCtx, cancelCrash := context.WithCancel(ctx)
			defer cancelCrash()
			crashed := make(chan error, 1)
			go func() {
				_, err := runner.Run(crashCtx, pipelineruntime.RunRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: "executor-lost", Pipeline: pipeline, PipelineVersionID: *version.CurrentVersionID})
				crashed <- err
			}()
			select {
			case <-partBlocked:
			case <-time.After(time.Minute):
				t.Fatal("child executor did not reach the blocked upload")
			}
			var requestID string
			var leaseExpiry time.Time
			require.NoError(t, pool.QueryRow(ctx, `SELECT id::text,lease_expires_at FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND state='running' AND kind='query'`, org).Scan(&requestID, &leaseExpiry))
			require.Equal(t, readsBefore+1, sourceReads.Load())
			require.Equal(t, partsBefore+crashPart, partRequests.Load())
			require.NoError(t, worker.Process.Kill())
			require.Error(t, worker.Wait(), "the owned executor must actually die")
			_, err := independent.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(sourceKey), Body: bytes.NewReader([]byte("changed-after-executor-loss"))})
			require.NoError(t, err)
			startNativeFileExecutor(ctx, t)
			// Keep the real thirty-second claim lease: a replacement must wait,
			// then fence the uncertain query rather than redispatch its side effect.
			select {
			case err := <-crashed:
				require.ErrorIs(t, err, executionbroker.ErrAmbiguousExecution)
				require.False(t, time.Now().Before(leaseExpiry), "replacement must respect the original live claim lease")
			case <-time.After(45 * time.Second):
				t.Fatal("replacement executor failed to resolve the expired claim")
			}
			var state string
			var hasResult bool
			require.NoError(t, pool.QueryRow(ctx, `SELECT state,result_ciphertext IS NOT NULL FROM execution_requests WHERE id=$1`, requestID).Scan(&state, &hasResult))
			require.Equal(t, "ambiguous", state)
			require.False(t, hasResult)
			timeline, err := runs.Get(ctx, org, project, environment, "executor-lost")
			require.NoError(t, err)
			require.Equal(t, "failed", timeline.Status, "executor loss must never persist a successful run")
			require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM pipeline_sink_effects WHERE run_slug='executor-lost' AND project_environment_id=(SELECT pe.id FROM project_environments pe JOIN environments e ON e.id=pe.environment_id JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment).Scan(&state))
			require.Equal(t, "in_progress", state)
			require.Equal(t, readsBefore+1, sourceReads.Load(), "replacement must not reread the source")
			require.Equal(t, partsBefore+crashPart, partRequests.Load(), "replacement must not upload another part")
			require.EqualValues(t, 1, completions.Load(), "replacement must not publish the interrupted write")
			_, err = pool.Exec(ctx, `DELETE FROM pipeline_checkpoint_files pin USING pipeline_checkpoint pc WHERE pin.checkpoint_id=pc.id AND pc.run_slug='executor-lost' AND pc.project_environment_id=(SELECT pe.id FROM project_environments pe JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id JOIN environments e ON e.id=pe.environment_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3)`, org, project, environment)
			require.NoError(t, err)
			_, err = runner.Replay(ctx, pipelineruntime.ReplayRequest{OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, SourceRunSlug: "executor-lost", ReplayRunSlug: "executor-lost-replay", FromStep: "read", PipelineVersionID: *version.CurrentVersionID})
			require.ErrorIs(t, err, pipelineruntime.ErrReplayUnsupportedMode)
			require.Equal(t, readsBefore+1, sourceReads.Load())
			require.Equal(t, partsBefore+crashPart, partRequests.Load())
			readback, err := independent.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("braidplane-fixtures"), Key: aws.String(destinationKey)})
			require.NoError(t, err)
			actualHash := sha256.New()
			n, err := io.Copy(actualHash, readback.Body)
			require.NoError(t, err)
			require.NoError(t, readback.Body.Close())
			require.Equal(t, faultSize, n)
			require.Equal(t, expectedHash.Sum(nil), actualHash.Sum(nil))
			uploads, err := independent.ListMultipartUploads(ctx, &awss3.ListMultipartUploadsInput{Bucket: aws.String("braidplane-fixtures"), Prefix: aws.String(prefix)})
			require.NoError(t, err)
			require.Len(t, uploads.Uploads, 1, "process death cannot run the in-process abort")
			var uploadedPartBytes int64
			for _, upload := range uploads.Uploads {
				require.Equal(t, destinationKey, aws.ToString(upload.Key))
				parts, err := independent.ListParts(ctx, &awss3.ListPartsInput{Bucket: aws.String("braidplane-fixtures"), Key: upload.Key, UploadId: upload.UploadId})
				require.NoError(t, err)
				require.Len(t, parts.Parts, int(crashPart-1))
				for _, part := range parts.Parts {
					uploadedPartBytes += aws.ToInt64(part.Size)
				}
				_, err = independent.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{Bucket: aws.String("braidplane-fixtures"), Key: upload.Key, UploadId: upload.UploadId})
				require.NoError(t, err, "explicit fixture cleanup substitutes for provider lifecycle cleanup")
			}
			require.Equal(t, int64(crashPart-1)*(8<<20), uploadedPartBytes)
			uploads, err = independent.ListMultipartUploads(ctx, &awss3.ListMultipartUploadsInput{Bucket: aws.String("braidplane-fixtures"), Prefix: aws.String(prefix)})
			require.NoError(t, err)
			require.Empty(t, uploads.Uploads)
		})
	})
}

type cutFileResponseBody struct {
	io.Reader
	io.Closer
}

type fileTransferQueryAdapter struct{ queriessvc.Service }

func (a fileTransferQueryAdapter) Execute(ctx context.Context, org, ds, query slug.Slug, params map[string]any) (*result.ExecutionResult, error) {
	return a.Service.Execute(ctx, org, ds, query, model.SystemEventActor(), params, queriessvc.WithoutExecutionRecording())
}

func checkSQLFile(t *testing.T, body io.Reader, rows int) (int64, string) {
	t.Helper()
	hash := sha256.New()
	counter := &sqlFileCounter{Reader: io.TeeReader(body, hash)}
	decoder := json.NewDecoder(counter)
	token, err := decoder.Token()
	require.NoError(t, err)
	require.Equal(t, json.Delim('{'), token)
	var columns []string
	count, reported := 0, -1
	for decoder.More() {
		key, err := decoder.Token()
		require.NoError(t, err)
		switch key {
		case "column_names":
			require.NoError(t, decoder.Decode(&columns))
		case "rows":
			token, err := decoder.Token()
			require.NoError(t, err)
			require.Equal(t, json.Delim('['), token)
			for decoder.More() {
				var row struct {
					OrderID int64  `json:"order_id"`
					Amount  int64  `json:"amount_cents"`
					Payload string `json:"payload"`
				}
				require.NoError(t, decoder.Decode(&row))
				count++
				require.EqualValues(t, count, row.OrderID)
				require.EqualValues(t, count%100000, row.Amount)
				require.Equal(t, strings.Repeat("x", 32), row.Payload)
			}
			token, err = decoder.Token()
			require.NoError(t, err)
			require.Equal(t, json.Delim(']'), token)
		case "row_count":
			require.NoError(t, decoder.Decode(&reported))
		default:
			t.Fatalf("unexpected SQL file field: %v", key)
		}
	}
	token, err = decoder.Token()
	require.NoError(t, err)
	require.Equal(t, json.Delim('}'), token)
	var extra any
	require.ErrorIs(t, decoder.Decode(&extra), io.EOF)
	require.Equal(t, []string{"order_id", "amount_cents", "payload"}, columns)
	require.Equal(t, rows, count)
	require.Equal(t, rows, reported)
	return counter.bytes, hex.EncodeToString(hash.Sum(nil))
}

type sqlFileCounter struct {
	io.Reader
	bytes int64
}

func (r *sqlFileCounter) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.bytes += int64(n)
	return n, err
}
