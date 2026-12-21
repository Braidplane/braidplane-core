package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/apikeys"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/environments"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/postgres/pats"
	"github.com/Braidplane/braidplane-core/postgres/permissions"
	"github.com/Braidplane/braidplane-core/postgres/pipelinecreations"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/postgres/proofconfig"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/postgres/repositorysetups"
	"github.com/Braidplane/braidplane-core/postgres/retention"
	"github.com/Braidplane/braidplane-core/postgres/roles"
	"github.com/Braidplane/braidplane-core/postgres/runrecency"
	"github.com/Braidplane/braidplane-core/postgres/users"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/apikeyssvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/contractplansvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/environmentssvc"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/inventorysvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/memberssvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/Braidplane/braidplane-core/service/orgsvc"
	"github.com/Braidplane/braidplane-core/service/patssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/reconciliationreportsvc"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
	"github.com/Braidplane/braidplane-core/service/rolessvc"
	"github.com/Braidplane/braidplane-core/service/runrecencysvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type projectAudit struct {
	workerproducer.EventProducer
	actors  []model.EventActor
	clients []string
	records []eventrecorder.Record
}

// Resolving a Git source would require a live repository. This fixture only reads retained artifacts.

func (a *projectAudit) EnqueueRequired(ctx context.Context, _ postgres.DBTX, org slug.Slug, actor model.EventActor, event eventrecorder.Event) (workerproducer.EventRecordJob, error) {
	record, err := event.EventRecord()
	if err != nil {
		return workerproducer.EventRecordJob{}, err
	}
	a.actors = append(a.actors, actor)
	a.clients = append(a.clients, reqctx.AttributedActor(ctx, org, actor).MCPClientFingerprint)
	a.records = append(a.records, record)
	return workerproducer.EventRecordJob{}, nil
}

type observedAdmission struct {
	admissionsvc.Service
	afterWriteCheck      func(context.Context) error
	afterDataSourceCheck func(context.Context) error
}

func (a *observedAdmission) CheckWriteAccess(ctx context.Context, org slug.Slug) error {
	if err := a.Service.CheckWriteAccess(ctx, org); err != nil {
		return err
	}
	if a.afterWriteCheck != nil {
		return a.afterWriteCheck(ctx)
	}
	return nil
}

func (a *observedAdmission) CheckDataSourceAdmission(ctx context.Context, org slug.Slug) error {
	if err := a.Service.CheckDataSourceAdmission(ctx, org); err != nil {
		return err
	}
	if a.afterDataSourceCheck != nil {
		return a.afterDataSourceCheck(ctx)
	}
	return nil
}

func TestDelegatedCoreOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	db := e2edb.OpenIsolatedPostgresPool(t, "delegated Core operations")
	_, err := db.Exec(t.Context(), `
-- Service-created rows must not reuse fixed IDs shared across these subtests.
ALTER SEQUENCE roles_id_seq RESTART WITH 100000;
ALTER SEQUENCE credentials_id_seq RESTART WITH 100000;
ALTER SEQUENCE data_sources_id_seq RESTART WITH 100000;
ALTER SEQUENCE queries_id_seq RESTART WITH 100000;
ALTER SEQUENCE projects_id_seq RESTART WITH 100000;
ALTER SEQUENCE pipeline_specs_id_seq RESTART WITH 100000;
ALTER SEQUENCE environments_id_seq RESTART WITH 100000;
ALTER SEQUENCE project_environments_id_seq RESTART WITH 100000;
INSERT INTO organizations (id,name,slug) VALUES (10,'First','first'),(20,'Second','second');
INSERT INTO projects (id,organization_id,name,slug)
VALUES (11,10,'Visible first','visible'),(12,10,'Hidden first','hidden'),(21,20,'Visible second','visible');
INSERT INTO environments (id,organization_id,slug,name) VALUES (71,10,'catalog-qa','Catalog QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (71,10,11,71);
INSERT INTO roles (id,organization_id,name,slug)
VALUES (13,10,'Visitor','visitor'),(14,10,'Project editor','editor'),(23,20,'Project editor','editor');
INSERT INTO permissions (resource,action)
VALUES ('organizations','read'),('projects','read'),('projects','update'),('projects','delete'),('api_keys','create')
ON CONFLICT (resource,action) DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE (r.slug='visitor' AND (p.resource,p.action) IN (('organizations','read'),('api_keys','create'))) OR
      (r.slug='editor' AND p.resource='projects' AND p.action IN ('read','update'));
INSERT INTO users (id,slug,email,role,verified_at) VALUES (18,'member','member@example.test','super_admin',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (19,10,18,13),(29,20,18,23);
INSERT INTO api_keys (id,organization_id,slug,name,token_hash,token_prefix,role_id,can_manage_api_keys)
VALUES (15,10,'worker','Worker','synthetic-first','synthetic',13,true),(25,20,'worker','Worker','synthetic-second','synthetic',23,true);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,14,'resource','projects',11),(10,NULL,15,14,'resource','projects',11);
`)
	require.NoError(t, err)
	const (
		issuer                            = "https://issuer.example.test/oauth"
		resource                          = "https://api.example.test/mcp"
		clientID                          = "console"
		redirect                          = "https://client.example.test/callback"
		verifier                          = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
		first                             = "/organizations/first"
		second                            = "/organizations/second"
		projectPath                       = "/projects/visible"
		nativeKey                         = "synthetic-native-api-key"
		nativeProfileToken                = "synthetic-native-profile-token"
		profileSubject          slug.Slug = "profile-recipient"
		nativeOrganizationToken           = "synthetic-native-organization-token"
		organizationOwner       slug.Slug = "organization-creator"
	)
	txm := postgres.NewTransactionManager(db)
	deployment, err := mcpauthsvc.New(issuer, resource, []mcpauthsvc.Client{{ID: clientID, Name: "Console", RedirectURIs: []string{redirect}}})
	require.NoError(t, err)
	tokens, err := mcpauthsvc.NewTokenService(deployment, txm)
	require.NoError(t, err)
	issueBrowserToken := func(t *testing.T, user, org slug.Slug, decision mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair {
		t.Helper()
		browser := mcpauthsvc.BrowserIdentity{User: user, Organization: org, SessionID: "synthetic-session", AuthenticationVersion: 1}
		prompt, err := tokens.BeginUserConsent(t.Context(), mcpauthsvc.AuthorizationRequest{
			ClientID: clientID, RedirectURI: redirect, Resource: resource, ResponseType: "code",
			Challenge: oauthflow.S256Challenge(verifier), ChallengeMethod: oauthflow.PKCES256,
		}, "", browser)
		require.NoError(t, err)
		if org == "" {
			require.ElementsMatch(t, []string{
				"View your profile, including your email address",
				"List personal access token metadata",
				"View details of one of your personal access tokens",
				"List pending invitations addressed to your verified email",
				"List the organizations you belong to",
			}, prompt.ReadOperations)
			require.ElementsMatch(t, []string{
				"Decline pending invitations addressed to your verified email",
				"Edit your profile details",
				"Open first-party review of your email MFA setting",
				"Create organizations and become their administrator",
				"Revoke your personal access tokens",
			}, prompt.ChangeOperations)
		} else {
			require.Subset(t, prompt.ReadOperations, []string{
				"List data contracts in a project",
				"View a data contract",
				"List revisions of a data contract",
				"View a data contract revision and its document",
				"Inspect a data contract revision and its declaration coverage",
				"Download an original data contract file, including its comments",
				"Compare data contract revisions and inspect project pipeline impacts",
				"List environments in the organization",
				"View an environment",
				"List environments enabled for a project",
			})
		}
		callback, err := tokens.CompleteUserConsent(t.Context(), prompt.ID, browser, decision)
		require.NoError(t, err)
		uri, err := url.Parse(callback)
		require.NoError(t, err)
		pair, err := tokens.RedeemUserCode(t.Context(), mcpauthsvc.CodeRedemption{
			Code: uri.Query().Get("code"), ClientID: clientID, RedirectURI: redirect, Resource: resource, Verifier: verifier,
		})
		require.NoError(t, err)
		return pair
	}
	issueUserToken := func(t *testing.T, org slug.Slug, decision mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair {
		t.Helper()
		return issueBrowserToken(t, "member", org, decision)
	}
	userToken, accountToken := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken, issueUserToken(t, "", mcpauthsvc.ConsentReadOnly).AccessToken
	machine, err := tokens.RegisterMachineClient(t.Context(), "first", "worker")
	require.NoError(t, err)
	machineTokens, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
	require.NoError(t, err)
	machineToken := machineTokens.AccessToken
	// These three fixtures must outlast the 25-minute CI test timeout.
	// Expiry cases create their own credentials.
	updated, err := db.Exec(t.Context(), `
UPDATE mcp_oauth_credentials
SET expires_at = clock_timestamp() + interval '30 minutes'
WHERE credential_hash = ANY($1)`, []string{
		oauthflow.HashState(userToken), oauthflow.HashState(accountToken), oauthflow.HashState(machineToken),
	})
	require.NoError(t, err)
	require.EqualValues(t, 3, updated.RowsAffected())
	// Simulate a previously consented account grant that never approved any MCP operations.
	updated, err = db.Exec(t.Context(), `UPDATE mcp_oauth_grants g SET operation_scope_keys = '{}'
FROM mcp_oauth_credentials c WHERE c.grant_id = g.grant_id AND c.credential_hash = $1`, oauthflow.HashState(accountToken))
	require.NoError(t, err)
	require.EqualValues(t, 1, updated.RowsAffected())
	usersService := userssvc.New(txm, nil, users.NewRepository(), nil, nil, "https://api.example.test")
	var beforeResolve, afterResolve func(context.Context, model.AuthorizationTarget) error
	policy, err := authorization.New(usersService, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		if target.Slug == "policy-unavailable" {
			return model.AuthorizationFacts{}, xerror.Unexpected().Detail("synthetic policy facts error")
		}
		if beforeResolve != nil {
			if err := beforeResolve(ctx, target); err != nil {
				return model.AuthorizationFacts{}, err
			}
		}
		facts, err := postgres.InRead(ctx, txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, db, org, user, key, target)
		})
		if err == nil && afterResolve != nil {
			err = afterResolve(ctx, target)
		}
		return facts, err
	})
	require.NoError(t, err)
	orgRepo, projectRepo := organizations.NewRepository(), projects.NewRepository()
	environmentRepo := environments.NewRepository()
	admission := &observedAdmission{Service: admissionsvc.New(txm, orgRepo)}
	audit := &projectAudit{}
	queueClient, err := queue.NewEnqueueOnly(db)
	require.NoError(t, err)
	enqueuer := queue.NewEnqueuer(queueClient)
	projectCleanupJobs, err := workerproducer.NewPipelineGitProducer(enqueuer)
	require.NoError(t, err)
	projectService := &projectBackendAdoptionFixture{Service: projectssvc.New(txm, projectRepo, orgRepo, environmentRepo, nil, nil, projectCleanupJobs, nil, audit,
		projectssvc.WithRemotePipelineBackendExecution(&availableProjectGitCleanupExecutor{}, 1024))}
	schemaJobs, err := workerproducer.NewDataSourceSchemaImportProducer(enqueuer)
	require.NoError(t, err)
	providerFixtures := credentialssvc.ProviderRegistry{}
	sourceStack := datasourcee2e.NewStack(t, db, providerFixtures)
	githubReadProvider := &githubFileReadProvider{}
	eventsService := eventssvc.New(txm, events.New(), nil)
	githubApps, err := githubappsvc.New(txm, githubapps.New(), githubReadProvider, eventtest.NewProducer(eventsService), "https://github.com/apps/braidplane-test/installations/new")
	require.NoError(t, err)
	var schemaIntrospection func(context.Context) (*sqlconnector.Schema, error)
	var testDataSourceConnection func(context.Context) error
	sourceUpdateAudit := &dataSourceUpdateAudit{EventProducer: eventtest.NewProducer(eventsService)}
	var delegatedBranchExecutor datasourcessvc.GitBranchExecutor
	dataSources := sourceStack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{
		GitBranchExecutor: datasourcee2e.GitBranchExecutorFunc(func(ctx context.Context, args datasourcessvc.GitBranchRequest) ([]datasourcessvc.DataSourceBranch, error) {
			if delegatedBranchExecutor != nil {
				return delegatedBranchExecutor.ListGitBranches(ctx, args)
			}
			return datasourcessvc.ExecuteGitBranchList(ctx, connector.NewConnector, args)
		}),
		EventProducer:        sourceUpdateAudit,
		SchemaImportProducer: schemaJobs,
		GitHubApps:           githubApps,
		SnowflakeWIFIssuer:   "https://snowflake-issuer.example.test",
		ConnectorFactory: func(ctx context.Context, dsType model.DataSourceType, config, credential []byte) (connector.Connector, error) {
			if dsType == model.DataSourceTypePostgres && strings.Contains(string(config), "queued-schema.example.test") {
				synthetic := testutil.NewFakeSQLConnector()
				synthetic.IntrospectSchemaFn = schemaIntrospection
				synthetic.TestConnectionFn = testDataSourceConnection
				return synthetic, nil
			}
			return connector.NewConnector(ctx, dsType, config, credential)
		},
	})
	var executePipelineQuery func(context.Context) (*result.ExecutionResult, error)
	var delegatedQueryExecutor queriessvc.ConnectorExecutor
	var queuedConnectorExecutor queriessvc.ConnectorExecutor
	var nativeConnectorExecutor queriessvc.ConnectorExecutor
	queryService := newQueryCatalog(t, sourceStack, queries.New(), dataSources, queuedRunConnector(func(ctx context.Context, req queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
		if req.DataSourceSlug == "queued-sink-source" && executePipelineQuery != nil {
			return executePipelineQuery(ctx)
		}
		if req.DelegatedQuery != nil && delegatedQueryExecutor != nil {
			return delegatedQueryExecutor.ExecuteConnector(ctx, req)
		}
		if req.QueuedSource != nil && queuedConnectorExecutor != nil {
			return queuedConnectorExecutor.ExecuteConnector(ctx, req)
		}
		if req.DelegatedQuery == nil && req.QueuedSource == nil && nativeConnectorExecutor != nil {
			return nativeConnectorExecutor.ExecuteConnector(ctx, req)
		}
		if (req.DataSourceSlug != "queued-run-source" && req.DataSourceSlug != "queued-replay-source") || executePipelineQuery == nil {
			return nil, xerror.Unexpected().Detail("unexpected connector execution in delegated API fixture")
		}
		return executePipelineQuery(ctx)
	}))
	bindingService := datasourcerefssvc.New(txm, datasourcerefs.NewRepository(), dataSources, eventtest.NewProducer(nil))
	contractRepo := odcscontracts.NewRepository()
	contracts := odcscontractsvc.New(txm, contractRepo, projectRepo, compiledplans.NewRepository())
	artifactSource := &odcsImportSourceFixture{TransactionManager: txm}
	artifacts := odcscontractsvc.NewArtifactImporter(artifactSource, contractRepo, projectRepo, artifactSource)
	environmentService := environmentssvc.New(txm, environmentRepo, audit, environmentssvc.WithCredentialService(sourceStack.Credentials))
	roleService := rolessvc.New(txm, roles.NewRepository(), permissions.NewRepository(), eventtest.NewProducer(eventsService))
	apiKeyRepository := &observedAPIKeyMetadata{Repository: apikeys.NewRepository()}
	apiKeyService := apikeyssvc.New(txm, apiKeyRepository, roleService, eventtest.NewProducer(eventsService))
	invitationAudit := &projectAudit{}
	memberService := memberssvc.New(txm, members.NewRepository(), memberinvitations.NewRepository(), orgRepo, roleService, usersService, nil, invitationAudit, "", nil)
	orgService := orgsvc.New(txm, orgRepo, environmentService, memberService, roleService, audit, admission)
	retentionService := retentionsvc.New(txm, retention.New(), nil)
	slackTest := newQueuedSlackTest(t, db)
	type lifecycleEvent struct {
		Actor  model.EventActor
		Action model.EventAction
	}
	var notificationEvents []lifecycleEvent
	var notificationAuditErrors []error
	notificationAudit := notificationsvc.LifecycleEventProducerFunc(func(_ context.Context, _ postgres.DBTX, _ slug.Slug, actor model.EventActor, event eventrecorder.Event) {
		record, err := event.EventRecord()
		if err != nil {
			notificationAuditErrors = append(notificationAuditErrors, err)
			return
		}
		notificationEvents = append(notificationEvents, lifecycleEvent{actor, record.Action})
	})
	notificationBatchQueue, ok := enqueuer.(queue.BatchEnqueuer)
	require.True(t, ok)
	notificationDeliveries, err := workerproducer.NewNotificationDeliveryProducer(enqueuer)
	require.NoError(t, err)
	fixtureEmailCipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	notificationEmails, err := workerproducer.NewEmailProducer(enqueuer, fixtureEmailCipher)
	require.NoError(t, err)
	notificationService := newNotificationCatalog(txm, reversedNotificationQueue{notificationBatchQueue}, slackTest.adapter, notificationAudit, notificationDeliveries, notificationEmails)
	gitJobs, err := workerproducer.NewPipelineGitProducer(enqueuer)
	require.NoError(t, err)
	runJobs, err := workerproducer.NewPipelineRunProducer(enqueuer, pipelineruns.New())
	require.NoError(t, err)
	validationCandidates, err := workerproducer.NewNotificationCandidateProducer(enqueuer)
	require.NoError(t, err)
	pipelineService, pipelineStore := newPipelineCatalog(t, db, txm, policy, admission, dataSources, bindingService, queryService, projectService, artifactSource, eventtest.NewProducer(nil), gitJobs, runJobs, validationCandidates)
	compiledPlans, err := contractplansvc.New(pipelines.New(), txm, compiledplans.NewRepository(), queries.New(), contractRepo, pipelineStore, bindingService)
	require.NoError(t, err)
	creations, err := pipelinesvc.NewCreationService(txm, pipelinecreations.New(), projectService, pipelineStore, policy, gitJobs, audit)
	require.NoError(t, err)
	retentionLocks := &proofRetentionLocker{SessionLocker: postgres.NewSessionLocker(db)}
	proofObservationService, proofReceiptService, observationAudit := newProofObservationCatalog(t, txm, retentionLocks, bindingService, environmentService, eventrecorder.New(eventsService))
	webhookSecrets, ok := sourceStack.Credentials.(credentialssvc.PipelineWebhookSecretLifecycleService)
	require.True(t, ok)
	triggerService := pipelinetriggersvc.New(true, txm, pipelinetriggers.NewRepository(), pipelineService, eventtest.NewProducer(eventsService), webhookSecrets)
	webhookJobs, err := workerproducer.NewPipelineWebhookProducer(enqueuer)
	require.NoError(t, err)
	scheduleJobs, err := workerproducer.NewPipelineScheduleProducer(enqueuer)
	require.NoError(t, err)
	webhookCipher, err := crypto.NewCredentialKeyring("test", map[string][]byte{"test": []byte("0123456789abcdef0123456789abcdef")}, nil)
	require.NoError(t, err)
	webhookExecutor := &queuedWebhookExecutor{PipelineExecutor: pipelineService}
	webhookService := newWebhookCatalog(t, txm, webhookJobs, webhookExecutor, webhookCipher)
	runRecencyService := runrecencysvc.New(txm, runrecency.New(), notificationService)
	proofSources := &gitLabProofSourceFixture{DataSources: dataSources}
	proofConfigurationService, err := proofconfigsvc.New(txm, proofconfig.New(), proofSources, audit)
	require.NoError(t, err)
	setupAudit := &projectAudit{}
	setupBootstrap := &delegatedSetupBootstrap{}
	repositorySetupService, err := projectssvc.NewRepositorySetupService(txm, repositorysetups.New(), projectService, dataSources,
		setupBootstrap, githubApps, sourceStack.Credentials, setupAudit, unavailableRepositorySetupPolicy{})
	require.NoError(t, err)
	personalTokens := patssvc.New(txm, pats.NewRepository())
	reconciliationReports, err := reconciliationreportsvc.New(txm, policy, webhookCipher)
	require.NoError(t, err)
	server := transport.NewServer(usersService, nil, nil, nil, policy, orgService, admission, projectService,
		repositorySetupService, creations, contracts, compiledPlans, artifacts, environmentService, memberService, roleService, apiKeyService, personalTokens, sourceStack.Credentials, dataSources,
		bindingService, queryService, eventsService, githubApps, notificationService, retentionService, pipelineService, proofReceiptService, proofConfigurationService, proofObservationService, triggerService, webhookService, runRecencyService,
		"https://api.example.test", "", false, false, nil).WithSnowflakeWorkloadIdentity(true).WithInventoryService(inventorysvc.New(txm)).
		WithGitHubProofActivation(true).WithReconciliationReportService(reconciliationReports)
	authenticate, err := transport.NewMCPDelegatedOperationAuth(tokens)
	require.NoError(t, err)
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
	api.RegisterHandlersWithOptions(app, server, api.FiberServerOptions{
		HandlerMiddlewares: []api.HandlerMiddlewareFunc{transport.RequireMappedOperation, func(c fiber.Ctx, next fiber.Handler) error {
			switch c.Get(fiber.HeaderAuthorization) {
			case "Bearer " + browserProofPreviewToken:
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: "member", Source: reqctx.UserPrincipalSourceSession})
				return next(c)
			case "Bearer " + otherBrowserProofPreviewToken:
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: "other-proof-reviewer", Source: reqctx.UserPrincipalSourceSession})
				return next(c)
			}
			if c.Get(fiber.HeaderAuthorization) == "Bearer "+nativeProofPreviewToken {
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: "member", Source: reqctx.UserPrincipalSourcePersonalAccessToken})
				return next(c)
			}
			if c.Get(fiber.HeaderAuthorization) == "Bearer "+nativeKey {
				reqctx.SetAPIKeyPrincipal(c, reqctx.APIKeyPrincipal{Slug: "worker", OrgSlug: "first", Role: "visitor"})
				return next(c)
			}
			if c.Get(fiber.HeaderAuthorization) == "Bearer "+nativeProfileToken {
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: profileSubject, Source: reqctx.UserPrincipalSourcePersonalAccessToken})
				return next(c)
			}
			if c.Get(fiber.HeaderAuthorization) == "Bearer "+nativeOrganizationToken {
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: organizationOwner, Source: reqctx.UserPrincipalSourcePersonalAccessToken})
				return next(c)
			}
			if token, isPAT := strings.CutPrefix(c.Get(fiber.HeaderAuthorization), "Bearer "); isPAT && strings.HasPrefix(token, patssvc.TokenPrefix) {
				principal, err := personalTokens.Authenticate(c.Context(), token)
				if xerror.Is(err, patssvc.ErrInvalidToken) {
					return apierror.Unauthorized()
				}
				if err != nil {
					return apierror.InternalServerError()
				}
				reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{
					Slug: principal.UserSlug, Source: reqctx.UserPrincipalSourcePersonalAccessToken,
					PersonalAccessTokenSlug: principal.PersonalAccessTokenSlug, CanManagePersonalAccessTokens: principal.CanManagePersonalAccessTokens,
				})
				return next(c)
			}
			return authenticate(c, next)
		}},
	})
	request := func(t *testing.T, method, path, token, body string, wantStatus int) string {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := app.Test(req, fiber.TestConfig{Timeout: 12 * time.Second, FailOnTimeout: true})
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, wantStatus, resp.StatusCode, "%s %s: %s", method, path, data)
		if wantStatus == http.StatusUnauthorized {
			challenge := `Bearer resource_metadata="https://api.example.test/.well-known/oauth-protected-resource/mcp"`
			if token == nativeKey || strings.Contains(string(data), jobs.ErrPipelineProposalAuthorityDenied.Code()) {
				challenge = ""
			}
			require.Equal(t, challenge, resp.Header.Get("WWW-Authenticate"))
		}
		return string(data)
	}
	t.Run("Proof activation uses exact targets and retains the initiating authority", func(t *testing.T) {
		auditStart := len(audit.actors)
		t.Cleanup(func() { audit.actors = audit.actors[:auditStart] })
		checkDelegatedProofActivation(t, db, policy, githubApps, enqueuer, userToken, machineToken, nativeKey, request,
			func(enabled bool) { server.WithGitHubProofActivation(enabled) }, func(enabled bool) { server.WithStandingProofChecksActivation(enabled) }, newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
		require.Equal(t, []model.EventActor{
			model.UserEventActor("member"), model.UserEventActor("member"), model.UserEventActor("member"),
			model.UserEventActor("member"), model.UserEventActor("member"), model.UserEventActor("member"), model.APIKeyEventActor("worker"),
			model.UserEventActor("member"), model.UserEventActor("member"), model.APIKeyEventActor("worker"),
			model.APIKeyEventActor("worker"), model.UserEventActor("member"),
		}, audit.actors[auditStart:])
	})
	t.Run("GitLab Proof activation needs separate consent and installation support", func(t *testing.T) {
		auditStart := len(audit.actors)
		t.Cleanup(func() { audit.actors = audit.actors[:auditStart] })
		checkDelegatedGitLabProofActivation(t, db, proofSources, userToken, machineToken, request,
			func(enabled bool) { server.WithGitLabProofActivation(enabled) },
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("instance organization inventory uses explicit read-only consent and live role", func(t *testing.T) {
		ctx := t.Context()
		browser := mcpauthsvc.BrowserIdentity{User: "member", InstanceInventory: true, SessionID: "synthetic-session", AuthenticationVersion: 1}
		allowed, err := tokens.CanSelectInstanceInventory(ctx, browser)
		require.NoError(t, err)
		require.True(t, allowed)
		authorizationRequest := mcpauthsvc.AuthorizationRequest{
			ClientID: clientID, RedirectURI: redirect, Resource: resource, ResponseType: "code",
			Challenge: oauthflow.S256Challenge(verifier), ChallengeMethod: oauthflow.PKCES256,
		}
		prompt, err := tokens.BeginUserConsent(ctx, authorizationRequest, "", browser)
		require.NoError(t, err)
		require.True(t, prompt.InstanceInventory)
		require.ElementsMatch(t, []string{
			"List instance user metadata",
			"List organizations across the installation",
			"List projects in one selected organization",
			"List redacted data source metadata in one selected organization",
			"List pipelines in one selected organization",
			"List pipeline deployments in one selected organization",
		}, prompt.ReadOperations)
		require.Empty(t, prompt.ChangeOperations)
		_, err = tokens.CompleteUserConsent(ctx, prompt.ID, browser, mcpauthsvc.ConsentReadWrite)
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidGrant)
		account := browser
		account.InstanceInventory = false
		_, err = tokens.CompleteUserConsent(ctx, prompt.ID, account, mcpauthsvc.ConsentReadOnly)
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidGrant)
		callback, err := tokens.CompleteUserConsent(ctx, prompt.ID, browser, mcpauthsvc.ConsentReadOnly)
		require.NoError(t, err)
		uri, err := url.Parse(callback)
		require.NoError(t, err)
		pair, err := tokens.RedeemUserCode(ctx, mcpauthsvc.CodeRedemption{
			Code: uri.Query().Get("code"), ClientID: clientID, RedirectURI: redirect, Resource: resource, Verifier: verifier,
		})
		require.NoError(t, err)
		_, _, err = tokens.AuthenticateDelegatedRequest(ctx, pair.AccessToken, resource, "first")
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidAccessToken)
		_, err = tokens.AuthenticateUserAccessToken(ctx, pair.AccessToken, resource, "")
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidAccessToken)

		_, err = db.Exec(ctx, `
INSERT INTO credentials (id,organization_id,slug,kind,status,encrypted_payload)
VALUES (7511,10,'inventory-source-secret','static_secret','active','synthetic-inventory-ciphertext'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (7511,10,7511,'inventory-source','Inventory source','postgres','{"host":"inventory-secret.example.test"}',true);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (7511,11,'inventory-first','Inventory first','{}','pipelines/inventory-first.json','refs/heads/main',repeat('a',40)),
       (7512,11,'inventory-second','Inventory second','{}','pipelines/inventory-second.json','refs/heads/main',repeat('b',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
VALUES (7511,11,'inventory-first','{}',repeat('a',64)),(7512,11,'inventory-second','{}',repeat('b',64));
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
VALUES (7511,11,71,'inventory-first',7511,'user','member'),(7512,11,71,'inventory-second',7512,'user','member');
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `
DELETE FROM pipeline_deployments WHERE id IN (7511,7512);
DELETE FROM pipeline_versions WHERE id IN (7511,7512);
DELETE FROM pipeline_specs WHERE id IN (7511,7512);
DELETE FROM data_sources WHERE id=7511;
DELETE FROM credentials WHERE id=7511;
`)
			require.NoError(t, err)
		})
		var audit bytes.Buffer
		beforeAudit := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&audit, nil)))
		t.Cleanup(func() { slog.SetDefault(beforeAudit) })
		const tool = "list_instance_organizations"
		const org = `"path":{"organization_slug":"first"}`
		cases := []struct{ tool, route, args, expected string }{
			{tool, "/organizations?limit=1&cursor=first", `{"query":{"limit":1,"cursor":"first"}}`, `"slug":"second"`},
			{"list_instance_users", "/users?email=member%40example.test", `{"query":{"email":"member@example.test"}}`, `"slug":"member"`},
			{"list_instance_organization_projects", "/organizations/first/projects?limit=1", `{` + org + `,"query":{"limit":1}}`, `"next_cursor":"hidden"`},
			{"list_instance_organization_data_sources", "/organizations/first/data-sources?cursor=inventory", `{` + org + `,"query":{"cursor":"inventory"}}`, `"slug":"inventory-source"`},
			{"list_instance_organization_pipelines", "/organizations/first/pipelines?cursor=visible:inventory-first", `{` + org + `,"query":{"cursor":"visible:inventory-first"}}`, `"slug":"inventory-second"`},
			{"list_instance_organization_deployments", "/organizations/first/deployments?limit=1&cursor=visible:catalog-qa:inventory-first", `{` + org + `,"query":{"limit":1,"cursor":"visible:catalog-qa:inventory-first"}}`, `"pipeline_slug":"inventory-second"`},
		}
		ordinaryAccount := issueUserToken(t, "", mcpauthsvc.ConsentReadOnly).AccessToken
		for _, version := range []string{"2026-07-28", "2025-11-25"} {
			app := newMCPDiscoveryApp(t, server, tokens)
			list := func(token string) []string {
				session := openMCPDiscoverySession(t, app, version, token)
				var names []string
				for entry, err := range session.Tools(t.Context(), nil) {
					require.NoError(t, err)
					names = append(names, entry.Name)
				}
				return names
			}
			call := newMCPFixtureCallForVersion(t, server, tokens, version)
			names := list(pair.AccessToken)
			require.Len(t, names, len(cases))
			for _, inventory := range cases {
				require.Contains(t, names, inventory.tool)
				body := mcpStructuredResult(t, call(pair.AccessToken, inventory.tool, inventory.args, http.StatusOK))
				require.Contains(t, body, inventory.expected)
				require.JSONEq(t, request(t, http.MethodGet, "/admin/inventory"+inventory.route, nativeProofPreviewToken, "", http.StatusOK), body)
				for _, secret := range []string{"member@example.test", "inventory-secret.example.test", "synthetic-inventory-ciphertext", "inventory-source-secret"} {
					require.NotContains(t, body, secret)
				}
			}
			for _, other := range []string{ordinaryAccount, userToken, machineToken} {
				otherNames := list(other)
				for _, inventory := range cases {
					require.NotContains(t, otherNames, inventory.tool)
					requireMCPErrorCode(t, call(other, inventory.tool, inventory.args, http.StatusOK), "AUTH_FORBIDDEN")
				}
			}
			const route = "/admin/inventory/organizations"
			body := mcpStructuredResult(t, call(pair.AccessToken, tool, `{"query":{"limit":1}}`, http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, route+"?limit=1", nativeProofPreviewToken, "", http.StatusOK), body)
			require.Contains(t, body, `"next_cursor":"first"`)
			body = mcpStructuredResult(t, call(pair.AccessToken, tool, `{"query":{"limit":1,"cursor":"first"}}`, http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, route+"?limit=1&cursor=first", nativeProofPreviewToken, "", http.StatusOK), body)
			require.Contains(t, body, `"slug":"second"`)
			requireMCPErrorCode(t, call(pair.AccessToken, tool, `{"query":{"limit":101}}`, http.StatusOK), "VALIDATION_FAILED")
			requireMCPErrorCode(t, call(pair.AccessToken, "list_instance_organization_deployments", `{`+org+`,"query":{"cursor":"visible:incomplete"}}`, http.StatusOK), "VALIDATION_FAILED")
			for _, barred := range []string{"list_my_organizations", "list_projects"} {
				requireMCPErrorCode(t, call(pair.AccessToken, barred, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			}
		}
		// Simulate a grant issued before these five additional reads were mapped.
		_, err = db.Exec(ctx, `
UPDATE mcp_oauth_grants g
SET operation_scope_keys = ARRAY(SELECT key FROM unnest(g.operation_scope_keys) AS key WHERE key LIKE 'listInventoryOrganizations:%')
FROM mcp_oauth_credentials c WHERE c.grant_id = g.grant_id AND c.credential_hash = $1`, oauthflow.HashState(pair.AccessToken))
		require.NoError(t, err)
		priorCall := newMCPFixtureCall(t, server, tokens)
		require.Contains(t, mcpStructuredResult(t, priorCall(pair.AccessToken, tool, `{}`, http.StatusOK)), `"slug":"second"`)
		requireMCPErrorCode(t, priorCall(pair.AccessToken, "list_instance_users", `{"query":{"email":"frozen-grant@example.test"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		auditLog := audit.String()
		require.Regexp(t, `"action":"listInventoryDataSources"[^
]*"outcome":"success"[^
]*"target_organization_slug":"first"`, auditLog)
		require.Regexp(t, `"action":"listInventoryDeployments"[^
]*"outcome":"error"[^
]*"target_organization_slug":"first"`, auditLog)
		require.Regexp(t, `"action":"listInventoryUsers"[^
]*"outcome":"error"[^
]*"actor_slug":"member"`, auditLog)
		require.Regexp(t, `"action":"listInventoryProjects"[^
]*"outcome":"error"[^
]*"actor_slug":"worker"`, auditLog)
		for _, secret := range []string{"member@example.test", "frozen-grant@example.test", "visible:incomplete", pair.AccessToken} {
			require.NotContains(t, auditLog, secret)
		}
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "UPDATE users SET role='super_admin' WHERE slug='member'")
			require.NoError(t, err)
		})
		_, err = db.Exec(ctx, "UPDATE users SET role='user' WHERE slug='member'")
		require.NoError(t, err)
		allowed, err = tokens.CanSelectInstanceInventory(ctx, browser)
		require.NoError(t, err)
		require.False(t, allowed)
		_, err = tokens.BeginUserConsent(ctx, authorizationRequest, "", browser)
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidGrant)
		_, _, err = tokens.AuthenticateResourceRequest(ctx, pair.AccessToken, resource)
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidAccessToken)
		_, _, err = tokens.AuthenticateResourceRequest(ctx, ordinaryAccount, resource)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "UPDATE users SET role='super_admin' WHERE slug='member'")
		require.NoError(t, err)
		_, err = tokens.RotateUserRefreshToken(ctx, pair.RefreshToken, clientID, resource)
		require.ErrorIs(t, err, mcpauthsvc.ErrInvalidGrant)
	})

	t.Run("project deletion uses exact authority when remote cleanup is unavailable", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
INSERT INTO projects (id,organization_id,name,slug)
VALUES (6021,10,'Delete test user project','delete-user-project'),
       (6022,10,'Delete test machine project','delete-machine-project'),
       (6023,20,'Delete test foreign project','delete-user-project');
INSERT INTO roles (id,organization_id,name,slug) VALUES (6021,10,'Project deleter','project-deleter');
INSERT INTO permissions (resource,action) VALUES ('projects','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 6021,id FROM permissions WHERE (resource,action)=('projects','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6021,'resource','projects',6021),(10,NULL,15,6021,'resource','projects',6022);
`)
		require.NoError(t, err)
		auditStart := len(audit.actors)
		t.Cleanup(func() {
			audit.actors = audit.actors[:auditStart]
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=6021;
DELETE FROM projects WHERE id IN (6021,6022,6023); DELETE FROM roles WHERE id=6021;`)
			require.NoError(t, err)
		})
		const tool = "delete_project"
		const userArgs = `{"path":{"project_slug":"delete-user-project"}}`
		const machineArgs = `{"path":{"project_slug":"delete-machine-project"}}`
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		requireMCPErrorCode(t, modern(readOnly, tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(userToken, tool, machineArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, legacy(machineToken, tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(userToken, tool, `{"path":{"project_slug":"delete-user-project"},"query":{"cleanup_remote":true}}`, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		require.Contains(t, request(t, http.MethodDelete, first+"/projects/delete-user-project?cleanup_remote=true", userToken, "", http.StatusUnprocessableEntity), "PROJECT_REMOTE_CLEANUP_UNAVAILABLE")
		request(t, http.MethodDelete, second+"/projects/delete-user-project", userToken, "", http.StatusUnauthorized)
		require.Empty(t, audit.actors[auditStart:])
		require.JSONEq(t, "{}", mcpStructuredResult(t, modern(userToken, tool, userArgs, http.StatusOK)))
		require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machineToken, tool, machineArgs, http.StatusOK)))
		var remaining []int32
		require.NoError(t, db.QueryRow(t.Context(), `SELECT array_agg(id ORDER BY id) FROM projects WHERE id IN (6021,6022,6023)`).Scan(&remaining))
		require.Equal(t, []int32{6023}, remaining)
		require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors[auditStart:])
	})
	t.Run("delegated remote cleanup queues only the saved project Git files", func(t *testing.T) {
		withoutCleanup := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkDelegatedProjectGitCleanupTransport(t, db, server, tokens, userToken, machineToken, withoutCleanup, request, audit)
	})
	for _, subject := range []struct{ label, token string }{{"user", userToken}, {"machine", machineToken}} {
		t.Run(subject.label+" scoped permissions", func(t *testing.T) {
			require.Contains(t, request(t, http.MethodGet, first, subject.token, "", http.StatusOK), `"slug":"first"`)
			require.Contains(t, request(t, http.MethodGet, first+projectPath, subject.token, "", http.StatusOK), "Visible first")
			request(t, http.MethodGet, first+"/projects/hidden", subject.token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+"/projects", subject.token, "", http.StatusForbidden)
			request(t, http.MethodGet, second+projectPath, subject.token, "", http.StatusUnauthorized)
			request(t, http.MethodDelete, first+projectPath, subject.token, "", http.StatusForbidden)
			request(t, http.MethodPost, first+"/api-keys", subject.token, `{}`, http.StatusForbidden)
			request(t, http.MethodGet, "/organizations", subject.token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+"/projects/policy-unavailable", subject.token, "", http.StatusInternalServerError)
			for _, inventory := range []string{
				"/users", "/organizations", "/organizations/first/projects", "/organizations/first/data-sources",
				"/organizations/first/pipelines", "/organizations/first/deployments",
			} {
				request(t, http.MethodGet, "/admin/inventory"+inventory+"?slug=first", subject.token, "", http.StatusForbidden)
			}
		})
	}
	t.Run("MCP resource uses the same scoped authorization as REST", func(t *testing.T) {
		checkMCPResource(t, server, tokens, userToken, machineToken, accountToken, nativeKey, machineTokens.RefreshToken, request)
	})
	t.Run("environment secret review keeps plaintext in first-party form", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkEnvironmentSecretReview(t, db, server, tokens, writer, machineToken, readOnly, request)
	})
	t.Run("account personal token metadata and revocation stay bound to the owner", func(t *testing.T) {
		checkAccountPersonalAccessTokens(t, db, server, tokens, personalTokens, issueBrowserToken, request, userToken, machineToken)
	})
	t.Run("account grant reads only the consenting user and pending invitations", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
INSERT INTO users (id,slug,email,role,verified_at)
VALUES (6021,'account-reader','account-reader@example.test','user',now());
INSERT INTO organization_member_invitations (id,organization_id,slug,email,role_id,token_hash,expires_at)
VALUES (6021,10,'own-pending-invitation','account-reader@example.test',13,'synthetic-own-token',now()+interval '1 day'),
       (6022,20,'own-expired-invitation','account-reader@example.test',23,'synthetic-expired-token',now()-interval '1 day'),
       (6023,20,'another-users-invitation','someone-else@example.test',23,'synthetic-foreign-token',now()+interval '1 day');
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM organization_member_invitations WHERE id IN (6021,6022,6023); DELETE FROM users WHERE id = 6021;`)
			require.NoError(t, err)
		})
		token := issueBrowserToken(t, "account-reader", "", mcpauthsvc.ConsentReadOnly).AccessToken
		for _, version := range []string{"2026-07-28", "2025-11-25"} {
			call := newMCPFixtureCallForVersion(t, server, tokens, version)
			profile := mcpStructuredResult(t, call(token, "get_user_profile", `{}`, http.StatusOK))
			require.Contains(t, profile, `"slug":"account-reader"`)
			require.Contains(t, profile, `"email":"account-reader@example.test"`)
			require.NotContains(t, profile, "authentication_version")
			invitations := mcpStructuredResult(t, call(token, "list_my_pending_member_invitations", `{"query":{"limit":1}}`, http.StatusOK))
			require.Contains(t, invitations, "own-pending-invitation")
			require.NotContains(t, invitations, "own-expired-invitation")
			require.NotContains(t, invitations, "another-users-invitation")
			require.NotContains(t, invitations, "synthetic-own-token")
			requireMCPErrorCode(t, call(token, "get_user_profile", `{"user_slug":"member"}`, http.StatusOK), "VALIDATION_FAILED")
			requireMCPErrorCode(t, call(token, "get_organization", `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			for _, actor := range []string{userToken, machineToken} {
				requireMCPErrorCode(t, call(actor, "get_user_profile", `{}`, http.StatusOK), "AUTH_FORBIDDEN")
				requireMCPErrorCode(t, call(actor, "list_my_pending_member_invitations", `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			}
			call(accountToken, "get_user_profile", `{}`, http.StatusUnauthorized)
		}
		request(t, http.MethodGet, first+projectPath, token, "", http.StatusUnauthorized)
	})
	t.Run("account change consent declines only its own listed invitations", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
INSERT INTO users (id,slug,email,role,verified_at) VALUES
    (6211,'invitation-recipient','invited@example.test','user',now());
INSERT INTO organization_member_invitations (id,organization_id,slug,email,role_id,token_hash,expires_at) VALUES
    (6211,10,'own-invitation','invited@example.test',13,'synthetic-modern-invitation',now()+interval '1 day'),
    (6212,20,'own-invitation','invited@example.test',23,'synthetic-legacy-invitation',now()+interval '1 day'),
    (6213,20,'foreign-invitation','someone-else@example.test',23,'synthetic-foreign-invitation',now()+interval '1 day');`)
		require.NoError(t, err)
		auditStart := len(invitationAudit.actors)
		t.Cleanup(func() {
			invitationAudit.actors = invitationAudit.actors[:auditStart]
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM organization_member_invitations WHERE id IN (6211,6212,6213);
DELETE FROM users WHERE id=6211;`)
			require.NoError(t, err)
		})
		writer := issueBrowserToken(t, "invitation-recipient", "", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueBrowserToken(t, "invitation-recipient", "", mcpauthsvc.ConsentReadOnly).AccessToken
		const tool = "decline_my_member_invitation"
		for _, target := range []struct{ protocol, org string }{{"2026-07-28", "first"}, {"2025-11-25", "second"}} {
			call := newMCPFixtureCallForVersion(t, server, tokens, target.protocol)
			args := fmt.Sprintf(`{"path":{"slug":%q,"invitation_slug":"own-invitation"}}`, target.org)
			for _, token := range []string{reader, userToken, machineToken} {
				requireMCPErrorCode(t, call(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
			}
			requireMCPErrorCode(t, call(writer, tool, `{"path":{"slug":"second","invitation_slug":"foreign-invitation"}}`, http.StatusOK), "NOT_FOUND")
			requireMCPErrorCode(t, call(writer, tool, `{"path":{"invitation_slug":"own-invitation"}}`, http.StatusOK), "VALIDATION_FAILED")
			requireMCPErrorCode(t, call(writer, tool, `{"body":{"token":"synthetic-modern-invitation"}}`, http.StatusOK), "VALIDATION_FAILED")
			result := mcpStructuredResult(t, call(writer, tool, args, http.StatusOK))
			require.Contains(t, result, `"status":"declined"`)
			require.Contains(t, result, fmt.Sprintf(`"organization_slug":%q`, target.org))
			require.NotContains(t, result, "synthetic-")
			require.JSONEq(t, result, mcpStructuredResult(t, call(writer, tool, args, http.StatusOK)))
		}
		var declined, memberships int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT
  (SELECT count(*) FROM organization_member_invitations WHERE id IN (6211,6212,6213) AND status='declined'),
  (SELECT count(*) FROM organization_members WHERE user_id=6211)`).Scan(&declined, &memberships))
		require.Equal(t, 2, declined)
		require.Zero(t, memberships)
		require.Equal(t, []model.EventActor{model.UserEventActor("invitation-recipient"), model.UserEventActor("invitation-recipient")}, invitationAudit.actors[auditStart:])
	})
	t.Run("account change consent updates profile details without changing MFA", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `INSERT INTO users (id,slug,email,role,verified_at,mfa_email_enabled)
VALUES (6221,$1,'profile-recipient@example.test','user',now(),true)`, profileSubject)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM users WHERE id=6221`)
			require.NoError(t, err)
		})
		writer := issueBrowserToken(t, profileSubject, "", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueBrowserToken(t, profileSubject, "", mcpauthsvc.ConsentReadOnly).AccessToken
		previous := issueBrowserToken(t, profileSubject, "", mcpauthsvc.ConsentReadWrite).AccessToken
		_, err = db.Exec(t.Context(), `UPDATE mcp_oauth_grants SET operation_scope_keys = array_remove(array_remove(operation_scope_keys,$1),$2)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$3)`,
			authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, "patchUsersProfile"),
			authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, "prepareUserEmailMFAReview"), oauthflow.HashState(previous))
		require.NoError(t, err)
		const (
			tool        = "update_user_profile"
			path        = "/users/profile"
			update      = `{"full_name":"Synthetic Display Name","locale":"pl-PL","avatar_url":"https://avatar.example.test/photo.png","phone_number":"+48123123123","job_title":"Operator","timezone":"Europe/Warsaw"}`
			clearFields = `{"avatar_url":"","phone_number":"","job_title":"","timezone":""}`
		)
		nativeUpdate := request(t, http.MethodPatch, path, nativeProfileToken, update, http.StatusOK)
		nativeClear := request(t, http.MethodPatch, path, nativeProfileToken, clearFields, http.StatusOK)
		request(t, http.MethodPatch, path, nativeProfileToken, `{"mfa_email_enabled":false}`, http.StatusForbidden)
		const reviewPath = "/users/profile/mfa/review"
		const reviewArgs = `{"body":{"enabled":false}}`
		const reviewAction = "prepare_email_mfa_change"
		for _, subject := range []string{writer, reader, userToken, machineToken, nativeProfileToken} {
			request(t, http.MethodPost, reviewPath, subject, `{"enabled":false}`, http.StatusForbidden)
		}
		review := fmt.Sprintf(`{"review_url":"https://api.example.test/account/security/mfa/review/%s/disable"}`, profileSubject)
		for _, version := range []string{"2026-07-28", "2025-11-25"} {
			call := newMCPFixtureCallForVersion(t, server, tokens, version)
			for _, subject := range []string{reader, previous, userToken, machineToken} {
				requireMCPErrorCode(t, call(subject, reviewAction, reviewArgs, http.StatusOK), "AUTH_FORBIDDEN")
			}
			requireMCPErrorCode(t, call(writer, reviewAction, `{"body":{"enabled":false,"user_slug":"member"}}`, http.StatusOK), "VALIDATION_FAILED")
			requireMCPErrorCode(t, call(writer, reviewAction, `{"body":{}}`, http.StatusOK), "VALIDATION_FAILED")
			require.JSONEq(t, review, mcpStructuredResult(t, call(writer, reviewAction, reviewArgs, http.StatusOK)))
			request(t, http.MethodPatch, path, writer, `{"mfa_email_enabled":false}`, http.StatusForbidden)
			for _, token := range []string{reader, previous, userToken, machineToken} {
				requireMCPErrorCode(t, call(token, tool, `{"body":`+update+`}`, http.StatusOK), "AUTH_FORBIDDEN")
			}
			for _, body := range []string{`{"mfa_email_enabled":false}`, `{"slug":"member","full_name":"Other"}`, `{"avatar_url":"relative.png"}`, `{"avatar_url":"http://[fe80::1%25utun0]/avatar.png"}`, `{}`} {
				requireMCPErrorCode(t, call(writer, tool, `{"body":`+body+`}`, http.StatusOK), "VALIDATION_FAILED")
			}
			unchanged := mcpStructuredResult(t, call(writer, "get_user_profile", `{}`, http.StatusOK))
			require.NotContains(t, unchanged, "avatar_url")
			mcpUpdate := mcpStructuredResult(t, call(writer, tool, `{"body":`+update+`}`, http.StatusOK))
			mcpClear := mcpStructuredResult(t, call(writer, tool, `{"body":`+clearFields+`}`, http.StatusOK))
			for _, result := range []struct{ native, delegated string }{{nativeUpdate, mcpUpdate}, {nativeClear, mcpClear}} {
				var want, got api.User
				require.NoError(t, json.Unmarshal([]byte(result.native), &want))
				require.NoError(t, json.Unmarshal([]byte(result.delegated), &got))
				want.AuthenticationVersion, want.UpdatedAt = got.AuthenticationVersion, got.UpdatedAt
				require.Equal(t, want, got)
				require.Equal(t, profileSubject.String(), got.Slug)
				require.Equal(t, "pl", got.Locale)
				require.True(t, got.MfaEmailEnabled)
				require.NotContains(t, result.delegated, "authentication_version")
			}
			require.NotContains(t, mcpClear, "avatar_url")

			// A native or older profile can already have an address with a zone identifier.
			const legacyAvatar = "http://[fe80::1%25utun0]/avatar.png"
			_, err := db.Exec(t.Context(), `UPDATE users SET avatar_url=$1 WHERE id=6221`, legacyAvatar)
			require.NoError(t, err)
			legacyUpdate := mcpStructuredResult(t, call(writer, tool, `{"body":{"job_title":"Compatibility fixture"}}`, http.StatusOK))
			require.Contains(t, legacyUpdate, legacyAvatar)
			require.Contains(t, legacyUpdate, `"job_title":"Compatibility fixture"`)
			legacyRead := mcpStructuredResult(t, call(writer, "get_user_profile", `{}`, http.StatusOK))
			require.Contains(t, legacyRead, legacyAvatar)
			legacyClear := mcpStructuredResult(t, call(writer, tool, `{"body":{"avatar_url":""}}`, http.StatusOK))
			require.NotContains(t, legacyClear, "avatar_url")
		}
	})
	t.Run("account separately consents to create an organization without tenant authority", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `INSERT INTO users (id,slug,email,role,verified_at)
VALUES (6241,$1,'organization-creator@example.test','user',now())`, organizationOwner)
		require.NoError(t, err)
		const modernOrg = "mcp-new-org-modern"
		const legacyOrg = "mcp-new-org-legacy"
		const restOrg = "mcp-new-org-rest"
		createdOrganizations := []string{modernOrg, legacyOrg, restOrg}
		auditStart := len(audit.actors)
		t.Cleanup(func() {
			audit.actors = audit.actors[:auditStart]
			ctx := context.WithoutCancel(t.Context())
			_, err := db.Exec(ctx, `DELETE FROM organizations WHERE slug=ANY($1)`, createdOrganizations)
			require.NoError(t, err)
			_, err = db.Exec(ctx, `DELETE FROM users WHERE id=6241`)
			require.NoError(t, err)
		})
		readOnly := issueBrowserToken(t, organizationOwner, "", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueBrowserToken(t, organizationOwner, "", mcpauthsvc.ConsentReadWrite).AccessToken
		const tool = "create_organization"
		for _, fixture := range []struct{ protocol, body, slug string }{
			{"2026-07-28", `{"name":"MCP New Org Modern"}`, modernOrg},
			{"2025-11-25", `{"name":"MCP new organization on legacy","slug":"mcp-new-org-legacy"}`, legacyOrg},
		} {
			call := newMCPFixtureCallForVersion(t, server, tokens, fixture.protocol)
			args := `{"body":` + fixture.body + `}`
			for _, token := range []string{readOnly, userToken, machineToken} {
				requireMCPErrorCode(t, call(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
			}
			requireMCPErrorCode(t, call(writer, tool, `{"body":{"name":"Foreign owner","user_slug":"member"}}`, http.StatusOK), "VALIDATION_FAILED")
			result := mcpStructuredResult(t, call(writer, tool, args, http.StatusOK))
			require.Contains(t, result, fmt.Sprintf(`"slug":%q`, fixture.slug))
			requireMCPErrorCode(t, call(writer, "get_organization", `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			organizationGrant := issueBrowserToken(t, organizationOwner, slug.Slug(fixture.slug), mcpauthsvc.ConsentReadOnly).AccessToken
			result = mcpStructuredResult(t, call(organizationGrant, "get_organization", `{}`, http.StatusOK))
			require.Contains(t, result, fmt.Sprintf(`"slug":%q`, fixture.slug))
		}
		call := newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
		requireMCPErrorCode(t, call(writer, tool, `{"body":{"name":"MCP collision fixture","slug":"first"}}`, http.StatusOK), "CONFLICT")
		collision := mcpStructuredResult(t, call(writer, tool, `{"body":{"name":"First"}}`, http.StatusOK))
		var organization api.Organization
		require.NoError(t, json.Unmarshal([]byte(collision), &organization))
		require.Regexp(t, `^first-[a-z0-9]{6}$`, organization.Slug)
		createdOrganizations = append(createdOrganizations, organization.Slug)
		listed := mcpStructuredResult(t, call(writer, "list_my_organizations", `{}`, http.StatusOK))
		require.Contains(t, listed, fmt.Sprintf(`"slug":%q`, organization.Slug))
		require.Contains(t, request(t, http.MethodPost, "/organizations", nativeOrganizationToken,
			`{"name":"MCP new organization on REST","slug":"mcp-new-org-rest"}`, http.StatusCreated), fmt.Sprintf(`"slug":%q`, restOrg))
		var admins, environments int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT
  (SELECT count(*) FROM organizations o JOIN organization_members m ON m.organization_id=o.id
   JOIN roles r ON r.id=m.role_id AND r.organization_id=o.id WHERE o.slug=ANY($1) AND m.user_id=6241 AND r.slug='admin'),
  (SELECT count(*) FROM environments e JOIN organizations o ON o.id=e.organization_id WHERE o.slug=ANY($1))`,
			createdOrganizations).Scan(&admins, &environments))
		require.Len(t, createdOrganizations, 4)
		require.Equal(t, len(createdOrganizations), admins)
		require.Equal(t, len(createdOrganizations)*len(model.DefaultEnvironmentDefinitions()), environments)
		require.Len(t, audit.actors[auditStart:], len(createdOrganizations))
		for _, actor := range audit.actors[auditStart:] {
			require.Equal(t, model.UserEventActor(organizationOwner), actor)
		}
	})
	t.Run("account organization listing follows present membership and pagination", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
INSERT INTO users (id,slug,email,role,verified_at)
VALUES (6151,'directory-reader','directory-reader@example.test','user',now());
INSERT INTO organizations (id,slug,name) VALUES (6151,'unjoined-workspace','Unjoined workspace');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (6151,10,6151,13),(6152,20,6151,23);
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM organization_members WHERE id IN (6151,6152);
DELETE FROM users WHERE id=6151; DELETE FROM organizations WHERE id=6151;`)
			require.NoError(t, err)
		})
		token := issueBrowserToken(t, "directory-reader", "", mcpauthsvc.ConsentReadOnly).AccessToken
		old := issueBrowserToken(t, "directory-reader", "", mcpauthsvc.ConsentReadOnly).AccessToken
		_, err = db.Exec(t.Context(), `UPDATE mcp_oauth_grants SET operation_scope_keys = array_remove(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`,
			authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, "listOrganizations"), oauthflow.HashState(old))
		require.NoError(t, err)
		const tool = "list_my_organizations"
		list := func(call mcpFixtureCall, args string) api.OrganizationListResponse {
			t.Helper()
			var result api.OrganizationListResponse
			raw := mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
			require.NoError(t, json.Unmarshal([]byte(raw), &result))
			return result
		}
		calls := []mcpFixtureCall{newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")}
		for _, call := range calls {
			const firstArgs = `{"query":{"limit":1,"sort_by":"organization_name","order":"asc"}}`
			page := list(call, firstArgs)
			require.Len(t, page.Organizations, 1)
			require.Equal(t, "first", page.Organizations[0].Slug)
			require.True(t, page.HasMore)
			require.NotNil(t, page.NextCursor)
			next := list(call, fmt.Sprintf(`{"query":{"limit":1,"sort_by":"organization_name","order":"asc","cursor":%q}}`, *page.NextCursor))
			require.Len(t, next.Organizations, 1)
			require.Equal(t, "second", next.Organizations[0].Slug)
			require.False(t, next.HasMore)
			requireMCPErrorCode(t, call(old, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(userToken, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(machineToken, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(token, tool, `{"user_slug":"member"}`, http.StatusOK), "VALIDATION_FAILED")
		}
		_, err = db.Exec(t.Context(), `DELETE FROM organization_members WHERE id=6152`)
		require.NoError(t, err)
		for _, call := range calls {
			result := list(call, `{}`)
			require.Len(t, result.Organizations, 1)
			require.Equal(t, "first", result.Organizations[0].Slug)
		}
	})
	t.Run("MCP environment catalog and project runtime selection", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		auditStart := len(audit.actors)
		t.Cleanup(func() { audit.actors = audit.actors[:auditStart] })
		checkMCPEnvironmentCatalog(t, db, server, tokens, userToken, machineToken, readOnly, nativeKey, request, audit)
	})
	t.Run("environment secret deletion uses exact scoped authority", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkMCPEnvironmentSecretDeletion(t, db, server, tokens, userToken, machineToken, readOnly, request, audit)
	})
	request(t, http.MethodGet, first+projectPath, accountToken, "", http.StatusUnauthorized)
	request(t, http.MethodGet, first+projectPath, "", "", http.StatusUnauthorized)
	request(t, http.MethodGet, first+projectPath, machineTokens.RefreshToken, "", http.StatusUnauthorized)
	t.Run("archive and restore data sources through scoped MCP", func(t *testing.T) {
		const tool = "restore_data_source"
		const userArgs = `{"path":{"ds_slug":"restore-user"}}`
		const machineArgs = `{"path":{"ds_slug":"restore-machine"}}`
		const userPath = "/data-sources/restore-user/restore"
		modern := newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		exec := func(statement string) {
			t.Helper()
			_, err := db.Exec(t.Context(), statement)
			require.NoError(t, err)
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (6278,10,'Restore source','restore-source-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','restore'), ('datasources','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 6278,id FROM permissions WHERE resource='datasources' AND action IN ('restore','delete');
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
    (6278,10,'restore-user-key','static_secret','postgres','active','synthetic'::bytea),
    (6279,10,'restore-machine-key','static_secret','postgres','active','synthetic'::bytea),
    (6280,20,'restore-user-key','static_secret','postgres','active','synthetic'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,deleted_at,delete_reason) VALUES
    (6278,10,6278,'restore-user','Archived user source','postgres','{}',true,now(),'fixture'),
    (6279,10,6279,'restore-machine','Archived machine source','postgres','{}',true,now(),'fixture'),
    (6280,20,6280,'restore-user','Archived foreign source','postgres','{}',true,now(),'fixture');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6278,'resource','datasources',6278),(10,NULL,15,6278,'resource','datasources',6279);
`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM events WHERE entity_type='data_source' AND entity_slug IN ('restore-user','restore-machine');
DELETE FROM projects WHERE id=6278 AND organization_id=10 AND slug='archive-backend-fixture';
DELETE FROM authorization_scoped_grants WHERE role_id=6278;
DELETE FROM data_sources WHERE id BETWEEN 6278 AND 6280;
DELETE FROM credentials WHERE id BETWEEN 6278 AND 6280;
DELETE FROM roles WHERE id=6278;
`)
			require.NoError(t, err)
		})
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		requireMCPErrorCode(t, modern(readOnly, tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(userToken, tool, machineArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, legacy(machineToken, tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPost, second+userPath, userToken, "", http.StatusUnauthorized)
		var deniedByAdmission int
		admission.afterDataSourceCheck = func(context.Context) error {
			deniedByAdmission++
			return admissionsvc.ErrAdmissionDenied
		}
		t.Cleanup(func() { admission.afterDataSourceCheck = nil })
		request(t, http.MethodPost, first+userPath, userToken, "", http.StatusForbidden)
		requireMCPErrorCode(t, modern(userToken, tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, 2, deniedByAdmission)
		admission.afterDataSourceCheck = nil
		require.JSONEq(t, `{}`, mcpStructuredResult(t, modern(userToken, tool, userArgs, http.StatusOK)))
		require.JSONEq(t, `{}`, mcpStructuredResult(t, legacy(machineToken, tool, machineArgs, http.StatusOK)))

		var restored, foreignArchived int
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE organization_id=10 AND deleted_at IS NULL AND delete_reason IS NULL),
       count(*) FILTER (WHERE organization_id=20 AND deleted_at IS NOT NULL AND delete_reason='fixture')
FROM data_sources WHERE id BETWEEN 6278 AND 6280
`).Scan(&restored, &foreignArchived))
		require.Equal(t, 2, restored)
		require.Equal(t, 1, foreignArchived)
		rows, err := db.Query(t.Context(), `
SELECT entity_slug, actor_type || ':' || actor_slug FROM events
WHERE organization_id=10 AND event_class='security_audit' AND entity_type='data_source' AND action='restore'
    AND entity_slug IN ('restore-user','restore-machine')
`)
		require.NoError(t, err)
		defer rows.Close()
		actors := make(map[string]string)
		for rows.Next() {
			var source, actor string
			require.NoError(t, rows.Scan(&source, &actor))
			require.NotContains(t, actors, source)
			actors[source] = actor
		}
		require.NoError(t, rows.Err())
		require.Equal(t, map[string]string{"restore-user": "user:member", "restore-machine": "api_key:worker"}, actors)

		const archive = "archive_data_source"
		archivePath := strings.TrimSuffix(userPath, "/restore")
		requireMCPErrorCode(t, modern(readOnly, archive, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(userToken, archive, machineArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, legacy(machineToken, archive, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodDelete, second+archivePath, userToken, "", http.StatusUnauthorized)
		admission.afterWriteCheck = func(context.Context) error { return admissionsvc.ErrAdmissionDenied }
		t.Cleanup(func() { admission.afterWriteCheck = nil })
		request(t, http.MethodDelete, first+archivePath, userToken, "", http.StatusForbidden)
		requireMCPErrorCode(t, modern(userToken, archive, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
		admission.afterWriteCheck = nil
		exec(`INSERT INTO projects (id,organization_id,slug,name,pipeline_backend_data_source_id)
VALUES (6278,10,'archive-backend-fixture','Archive backend fixture',6278)`)
		request(t, http.MethodDelete, first+archivePath, userToken, "", http.StatusBadRequest)
		requireMCPErrorCode(t, modern(userToken, archive, userArgs, http.StatusOK), "VALIDATION_FAILED")
		exec(`DELETE FROM projects WHERE id=6278 AND organization_id=10 AND slug='archive-backend-fixture'`)
		require.JSONEq(t, `{}`, mcpStructuredResult(t, modern(userToken, archive, userArgs, http.StatusOK)))
		require.JSONEq(t, `{}`, mcpStructuredResult(t, legacy(machineToken, archive, machineArgs, http.StatusOK)))

		var archived, archiveActors int
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE organization_id=10 AND deleted_at IS NOT NULL),
       count(*) FILTER (WHERE organization_id=20 AND deleted_at IS NOT NULL AND delete_reason='fixture')
FROM data_sources WHERE id BETWEEN 6278 AND 6280
`).Scan(&archived, &foreignArchived))
		require.Equal(t, 2, archived)
		require.Equal(t, 1, foreignArchived)
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FROM events
WHERE organization_id=10 AND event_class='security_audit' AND entity_type='data_source' AND action='delete'
    AND (entity_slug, actor_type, actor_slug) IN (('restore-user','user','member'), ('restore-machine','api_key','worker'))
`).Scan(&archiveActors))
		require.Equal(t, 2, archiveActors)
	})

	t.Run("data source update requires exact read and write authority with a durable audit", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"postgres", "git", "snowflake"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkDataSourceUpdate(t, db, sourceUpdateAudit, reader, userToken, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
		server.WithConnectorRegistry(nil)
		response := request(t, http.MethodGet, first+"/data-sources/update-connection/configuration-edit", userToken, "", http.StatusServiceUnavailable)
		require.Contains(t, response, "DATA_SOURCE_SETTINGS_UNAVAILABLE")
		requireMCPErrorCode(t, newMCPFixtureCall(t, server, tokens)(userToken, "prepare_data_source_configuration_edit", `{"path":{"ds_slug":"update-connection"}}`, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	})
	t.Run("first-party data source setup", func(t *testing.T) {
		const path = "/data-source-setup"
		const tool = "prepare_data_source_setup"
		const settings = `"type":"postgres","config":{"host":"db.example.test","port":5432,"database":"app","ssl_mode":"verify-full"},"credentials":{"username":"fixture","password":"synthetic-setup-value"}`
		enabled, err := connector.NewRegistry([]string{"postgres"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(enabled)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		require.Contains(t, modern(writer, tool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		_, err = db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (6177,10,'Data source creator','source-setup-creator');
INSERT INTO permissions (resource,action) VALUES ('datasources','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 6177,id FROM permissions WHERE (resource,action)=('datasources','create');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6177,'organization','organizations',10),(10,NULL,15,6177,'organization','organizations',10);
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=6177`)
			require.NoError(t, err)
		})
		for _, token := range []string{writer, machineToken} {
			setup := request(t, http.MethodGet, first+path, token, "", http.StatusOK)
			require.JSONEq(t, `{"setup_url":"https://api.example.test/orgs/first/data-sources?create=true#create-data-source"}`, setup)
			require.JSONEq(t, setup, mcpStructuredResult(t, modern(token, tool, "{}", http.StatusOK)))
			require.JSONEq(t, setup, mcpStructuredResult(t, legacy(token, tool, "{}", http.StatusOK)))
			request(t, http.MethodGet, second+path, token, "", http.StatusUnauthorized)
			request(t, http.MethodPost, first+"/data-sources/test-connection", token, "{"+settings+"}", http.StatusForbidden)
			request(t, http.MethodPost, first+"/data-sources", token, `{"slug":"setup-fixture","name":"Setup fixture",`+settings+"}", http.StatusForbidden)
		}
		require.Contains(t, modern(reader, tool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, request(t, http.MethodGet, first+path, nativeKey, "", http.StatusOK), `"connectors"`)
		var count int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM data_sources WHERE organization_id=10 AND slug='setup-fixture'`).Scan(&count))
		require.Zero(t, count)
		server.WithConnectorRegistry(nil)
		require.Contains(t, modern(writer, tool, "{}", http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		request(t, http.MethodGet, first+path, writer, "", http.StatusServiceUnavailable)
	})
	t.Run("first-party provider grant revocation review", func(t *testing.T) {
		const path = "/data-sources/revoke-review-fixture/provider-grant/revoke"
		const tool = "prepare_data_source_provider_grant_revocation"
		const args = `{"path":{"ds_slug":"revoke-review-fixture"}}`
		const want = `{"review_url":"https://api.example.test/orgs/first/data-sources/revoke-review-fixture/provider-grant/revoke/review"}`
		_, err := db.Exec(t.Context(), `
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type)
VALUES (6290,10,'revoke-review-credential','oauth2_grant','active','hubspot_oauth');
INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,scopes,account)
VALUES (6290,'hubspot',decode('66616b65','hex'),ARRAY['oauth'],'{}');
INSERT INTO data_sources (id,organization_id,credential_id,name,slug,type,config,is_active,read_only)
VALUES (6290,10,6290,'Revocation review fixture','revoke-review-fixture','hubspot','{}',true,true);
INSERT INTO roles (id,organization_id,name,slug) VALUES (6290,10,'Review revocation','review-revocation');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 6290,id FROM permissions WHERE (resource,action)=('datasources','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6290,'resource','datasources',6290),(10,NULL,15,6290,'resource','datasources',6290);
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=6290;
DELETE FROM roles WHERE id=6290; DELETE FROM data_sources WHERE id=6290; DELETE FROM credentials WHERE id=6290;`)
			require.NoError(t, err)
		})
		admission.afterWriteCheck = func(context.Context) error { return admissionsvc.ErrAdmissionDenied }
		t.Cleanup(func() { admission.afterWriteCheck = nil })
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		requireMCPErrorCode(t, modern(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		for _, token := range []string{writer, machineToken} {
			require.JSONEq(t, want, request(t, http.MethodGet, first+path, token, "", http.StatusOK))
			require.JSONEq(t, want, mcpStructuredResult(t, modern(token, tool, args, http.StatusOK)))
			require.JSONEq(t, want, mcpStructuredResult(t, legacy(token, tool, args, http.StatusOK)))
			request(t, http.MethodGet, second+path, token, "", http.StatusUnauthorized)
			request(t, http.MethodPost, first+path, token, "", http.StatusForbidden)
		}
		_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=6290 AND api_key_id=15`)
		require.NoError(t, err)
		requireMCPErrorCode(t, modern(machineToken, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		var active bool
		require.NoError(t, db.QueryRow(t.Context(), `SELECT status='active' AND octet_length(encrypted_token_set)>0
FROM credentials c JOIN credential_oauth_grants g ON g.credential_id=c.id WHERE c.id=6290`).Scan(&active))
		require.True(t, active)
	})
	t.Run("first-party stored data source connection review", func(t *testing.T) {
		const path = "/data-sources/stored-review-fixture/test-connection"
		const tool = "prepare_stored_data_source_connection_test"
		const args = `{"path":{"ds_slug":"stored-review-fixture"}}`
		const want = `{"review_url":"https://api.example.test/orgs/first/data-sources/stored-review-fixture/test-connection/review"}`
		configured, err := connector.NewRegistry([]string{"postgres"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(configured)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		tests := 0
		testDataSourceConnection = func(context.Context) error {
			tests++
			return nil
		}
		t.Cleanup(func() { testDataSourceConnection = nil })
		_, err = dataSources.Create(t.Context(), "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
			Name: "Stored review fixture", Slug: "stored-review-fixture", Type: model.DataSourceTypePostgres,
			ConfigJSON:  json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"fixture","ssl_mode":"verify-full"}`),
			Credentials: map[string]any{"username": "fixture", "password": "synthetic-stored-review"},
		})
		require.NoError(t, err)
		tests = 0
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		_, err = db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (6178,10,'Connection tester','connection-tester');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 6178,id FROM permissions WHERE (resource,action)=('datasources','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,6178,'resource','datasources',id FROM data_sources WHERE organization_id=10 AND slug='stored-review-fixture'
UNION ALL SELECT 10,NULL,15,6178,'resource','datasources',id FROM data_sources WHERE organization_id=10 AND slug='stored-review-fixture';
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=6178;
DELETE FROM roles WHERE id=6178;
DELETE FROM river_job WHERE kind='data_source_schema_import' AND args->>'data_source_slug'='stored-review-fixture'
    AND args->>'organization_slug'='first';
DELETE FROM data_sources WHERE organization_id=10 AND slug='stored-review-fixture';`)
			require.NoError(t, err)
		})
		for _, token := range []string{writer, machineToken} {
			require.JSONEq(t, want, request(t, http.MethodGet, first+path, token, "", http.StatusOK))
			require.JSONEq(t, want, mcpStructuredResult(t, modern(token, tool, args, http.StatusOK)))
			require.JSONEq(t, want, mcpStructuredResult(t, legacy(token, tool, args, http.StatusOK)))
			requireMCPErrorCode(t, modern(token, tool, `{"path":{"ds_slug":"warehouse"}}`, http.StatusOK), "AUTH_FORBIDDEN")
			request(t, http.MethodGet, second+path, token, "", http.StatusUnauthorized)
			request(t, http.MethodPost, first+path, token, "", http.StatusForbidden)
		}
		requireMCPErrorCode(t, modern(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		require.Zero(t, tests)
		other, err := connector.NewRegistry([]string{"mysql"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(other)
		requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		request(t, http.MethodGet, first+path, writer, "", http.StatusBadRequest)
		require.Zero(t, tests)
		server.WithConnectorRegistry(configured)
		request(t, http.MethodPost, first+path, nativeKey, "", http.StatusNoContent)
		require.Equal(t, 1, tests)
	})
	t.Run("role inventory uses organization authority and live restore permission", func(t *testing.T) {
		const rolesPath, grantsPath = first + "/roles", first + "/authorization/grants"
		const rolesTool, grantsTool = "list_roles", "list_role_grants"
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		require.Contains(t, modern(reader, rolesTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, legacy(machineToken, grantsTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		_, err := db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug,deleted_at) VALUES
    (6201,10,'Role inventory reader','inventory-reader',NULL),
    (6202,10,'Role inventory restorer','inventory-restorer',NULL),
    (6203,10,'Archived role fixture','archived-role-fixture',now()),
    (6204,20,'Foreign role fixture','foreign-role-fixture',NULL);
INSERT INTO permissions (resource,action) VALUES ('roles','read'),('roles','restore') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 6201,id FROM permissions WHERE (resource,action)=('roles','read')
UNION ALL SELECT 6202,id FROM permissions WHERE (resource,action)=('roles','restore');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6201,'organization','organizations',10),(10,NULL,15,6201,'organization','organizations',10);
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (6201,6202);
DELETE FROM roles WHERE id IN (6201,6202,6203,6204);`)
			require.NoError(t, err)
		})
		for _, token := range []string{reader, machineToken} {
			active := request(t, http.MethodGet, rolesPath, token, "", http.StatusOK)
			require.NotContains(t, active, "archived-role-fixture")
			require.NotContains(t, active, "foreign-role-fixture")
			rolePage := request(t, http.MethodGet, rolesPath+"?limit=1", token, "", http.StatusOK)
			grantPage := request(t, http.MethodGet, grantsPath+"?direction=next", token, "", http.StatusOK)
			filteredGrants := request(t, http.MethodGet, grantsPath+"?subject_kind=member&subject_slug=member&limit=1", token, "", http.StatusOK)
			require.Contains(t, filteredGrants, `"subject_slug":"member"`)
			for _, call := range []func(string, string, string, int) string{modern, legacy} {
				require.JSONEq(t, active, mcpStructuredResult(t, call(token, rolesTool, "{}", http.StatusOK)))
				require.JSONEq(t, rolePage, mcpStructuredResult(t, call(token, rolesTool, `{"query":{"limit":1e0}}`, http.StatusOK)))
				require.JSONEq(t, grantPage, mcpStructuredResult(t, call(token, grantsTool, "{}", http.StatusOK)))
				require.JSONEq(t, filteredGrants, mcpStructuredResult(t, call(token, grantsTool, `{"query":{"subject_kind":"member","subject_slug":"member","limit":1}}`, http.StatusOK)))
				require.Contains(t, call(token, rolesTool, `{"query":{"include_deleted":true}}`, http.StatusOK), "AUTH_FORBIDDEN")
				require.Contains(t, call(token, rolesTool, `{"query":{"only_deleted":true}}`, http.StatusOK), "AUTH_FORBIDDEN")
			}
			request(t, http.MethodGet, rolesPath+"?only_deleted=true", token, "", http.StatusForbidden)
			request(t, http.MethodGet, second+"/roles", token, "", http.StatusUnauthorized)
		}
		_, err = db.Exec(t.Context(), `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6202,'organization','organizations',10),(10,NULL,15,6202,'organization','organizations',10);
`)
		require.NoError(t, err)
		for _, token := range []string{reader, machineToken} {
			archived := request(t, http.MethodGet, rolesPath+"?only_deleted=true", token, "", http.StatusOK)
			require.Contains(t, archived, "archived-role-fixture")
			require.JSONEq(t, archived, mcpStructuredResult(t, modern(token, rolesTool, `{"query":{"only_deleted":true}}`, http.StatusOK)))
			require.JSONEq(t, archived, mcpStructuredResult(t, legacy(token, rolesTool, `{"query":{"only_deleted":true}}`, http.StatusOK)))
		}
	})
	t.Run("invitation reads and revocation use exact delegated scope", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkInvitationCatalog(t, db, invitationAudit, readOnly, writer, machineToken, nativeKey, request, func(token, name, args string, status int) string {
			if token == machineToken {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		})
	})
	t.Run("member removal revokes the exact membership and its grant", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		checkMemberRemoval(t, db, invitationAudit, readOnly, writer, machineToken, func(t *testing.T) string {
			return issueBrowserToken(t, "member-to-remove", "first", mcpauthsvc.ConsentReadOnly).AccessToken
		}, request, func(token, name, args string, status int) string {
			if token == machineToken {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		})
	})
	t.Run("Snowflake onboarding reads the selected saved identity without provider contact", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"snowflake"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkSnowflakeOnboarding(t, db, server, dataSources, readOnly, userToken, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("organization event history requires organization authority and returns bounded fields", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkAuditCatalog(t, db, readOnly, machineToken, nativeKey, request, newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("effective permissions intersect current facts with the exact grant", func(t *testing.T) {
		const discovery = "/authorization/permissions"
		const target = discovery + "?target_kind=projects&target_slug="
		const tool = "get_effective_permissions"
		const args = `{"query":{"target_kind":"projects","target_slug":"visible"}}`
		call := newMCPFixtureCall(t, server, tokens)
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		for _, token := range []string{readOnly, userToken, machineToken} {
			raw := request(t, http.MethodGet, first+target+"visible", token, "", http.StatusOK)
			var permissions api.GetEffectivePermissions200JSONResponse
			require.NoError(t, json.Unmarshal([]byte(raw), &permissions))
			expected := []api.Permission{{Resource: "projects", Action: "read"}}
			if token != readOnly {
				expected = append(expected, api.Permission{Resource: "projects", Action: "update"})
			}
			require.ElementsMatch(t, expected, permissions.Permissions)
			require.JSONEq(t, raw, mcpStructuredResult(t, call(token, tool, args, http.StatusOK)))
			require.JSONEq(t, `{"permissions":[]}`, request(t, http.MethodGet, first+target+"hidden", token, "", http.StatusOK))
			require.JSONEq(t, `{"permissions":[]}`, request(t, http.MethodGet, first+target+"missing", token, "", http.StatusOK))
			for _, selector := range []string{"hidden", "missing"} {
				require.JSONEq(t, `{"permissions":[]}`, mcpStructuredResult(t, call(token, tool, strings.Replace(args, "visible", selector, 1), http.StatusOK)))
			}
			require.JSONEq(t, `{"permissions":[{"resource":"organizations","action":"read"}]}`,
				request(t, http.MethodGet, first+discovery, token, "", http.StatusOK))
			require.JSONEq(t, `{"permissions":[{"resource":"organizations","action":"read"}]}`,
				mcpStructuredResult(t, call(token, tool, "{}", http.StatusOK)))
			request(t, http.MethodGet, second+target+"visible", token, "", http.StatusUnauthorized)
			request(t, http.MethodGet, first+target+"policy-unavailable", token, "", http.StatusInternalServerError)
			unavailable := call(token, tool, strings.Replace(args, "visible", "policy-unavailable", 1), http.StatusOK)
			require.Contains(t, unavailable, "INTERNAL_SERVER_ERROR")
			require.NotContains(t, unavailable, "synthetic policy facts error")
		}
		request(t, http.MethodGet, first+discovery, accountToken, "", http.StatusUnauthorized)
		call(accountToken, tool, args, http.StatusUnauthorized)
		require.Contains(t, call(readOnly, tool, `{"path":{"org_slug":"second"}}`, http.StatusOK), "VALIDATION_FAILED")
		require.Contains(t, call(readOnly, tool, `{"query":{"target_kind":"projects"}}`, http.StatusOK), "VALIDATION_FAILED")
		grantToRevoke := readOnly
		revokeInspectionScope := func(ctx context.Context, target model.AuthorizationTarget) error {
			if target.Slug != "visible" {
				return xerror.Unexpected().Detailf("expected visible project, got %q", target.Slug)
			}
			_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT key FROM unnest(g.operation_scope_keys) key WHERE key NOT LIKE 'getEffectivePermissions:%')
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$1`, oauthflow.HashState(grantToRevoke))
			return err
		}
		t.Cleanup(func() { beforeResolve = nil })
		beforeResolve = revokeInspectionScope
		require.Contains(t, request(t, http.MethodGet, first+target+"visible", readOnly, "", http.StatusForbidden), "MCP_DELEGATION_CHANGED")
		beforeResolve = nil
		request(t, http.MethodGet, first+target+"visible", readOnly, "", http.StatusForbidden)
		require.Contains(t, call(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		mcpReadOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		grantToRevoke = mcpReadOnly
		beforeResolve = revokeInspectionScope
		require.Contains(t, call(mcpReadOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	})
	t.Run("create a pending notification connection without provider authorization", func(t *testing.T) {
		const tool = "create_notification_connection"
		const requestBody = `{"slug":"fixture-pending-denied","name":"Synthetic Slack","provider":"slack"}`
		const denied = `{"body":` + requestBody + `}`
		calls := []mcpFixtureCall{newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")}
		for _, call := range calls {
			requireMCPErrorCode(t, call(userToken, tool, denied, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		}
		// An adapter is installed, but any provider operation would fail the fixture.
		providerFixtures["slack"] = struct{ credentialssvc.ProviderAdapter }{}
		t.Cleanup(func() { delete(providerFixtures, "slack") })
		for _, call := range calls {
			requireMCPErrorCode(t, call(userToken, tool, denied, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(machineToken, tool, denied, http.StatusOK), "AUTH_FORBIDDEN")
		}
		_, err := db.Exec(t.Context(), `INSERT INTO permissions (resource,action)
VALUES ('alert_destinations','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 13,id FROM permissions
WHERE (resource,action)=('alert_destinations','create')`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM role_permissions WHERE role_id=13
AND permission_id=(SELECT id FROM permissions WHERE (resource,action)=('alert_destinations','create'))`)
			require.NoError(t, err)
		})
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		for _, call := range calls {
			requireMCPErrorCode(t, call(readOnly, tool, denied, http.StatusOK), "AUTH_FORBIDDEN")
		}
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM events
WHERE organization_id=10 AND entity_slug LIKE 'fixture-pending-%';
WITH removed AS (
 DELETE FROM notification_connections WHERE organization_id=10 AND slug LIKE 'fixture-pending-%' RETURNING credential_id
)
DELETE FROM credentials WHERE id IN (SELECT credential_id FROM removed)`)
			require.NoError(t, err)
		})
		for i, call := range calls {
			token := []string{userToken, machineToken}[i]
			name := fmt.Sprintf("fixture-pending-%d", i)
			args := fmt.Sprintf(`{"body":{"slug":%q,"name":"Synthetic Slack","provider":"slack"}}`, name)
			var connection api.NotificationConnection
			raw := mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
			require.NoError(t, json.Unmarshal([]byte(raw), &connection))
			require.Equal(t, name, connection.Slug)
			require.Equal(t, "pending", string(connection.Status))
		}
		native := request(t, http.MethodPost, first+"/notification-connections", nativeKey,
			`{"slug":"fixture-pending-rest","name":"Synthetic Slack","provider":"slack"}`, http.StatusCreated)
		require.Contains(t, native, `"status":"pending"`)
		var pending, providerEffects, audited int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT
 count(*) FILTER (WHERE n.organization_id=10 AND c.status='pending'),
 count(*) FILTER (WHERE i.id IS NOT NULL OR g.id IS NOT NULL)
FROM notification_connections n JOIN credentials c ON c.id=n.credential_id
LEFT JOIN credential_oauth_installs i ON i.notification_connection_id=n.id
LEFT JOIN credential_oauth_grants g ON g.credential_id=c.id
WHERE n.slug LIKE 'fixture-pending-%'`).Scan(&pending, &providerEffects))
		require.Equal(t, 3, pending)
		require.Zero(t, providerEffects)
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events
WHERE organization_id=10 AND action='create' AND metadata->>'outcome'='pending'
AND (entity_slug,actor_type,actor_slug) IN (
 ('fixture-pending-0','user','member'), ('fixture-pending-1','api_key','worker'), ('fixture-pending-rest','api_key','worker'))`).Scan(&audited))
		require.Equal(t, 3, audited)
	})
	t.Run("notification and alert policy catalogs use current selected scopes", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		checkNotificationCatalog(t, db, eventsService, readOnly.AccessToken, userToken, machineToken, nativeKey, request, func(t *testing.T) mcpFixtureCall {
			return newMCPFixtureCall(t, server, tokens)
		}, func(t *testing.T) mcpFixtureCall {
			return newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		})
		require.Empty(t, notificationAuditErrors)
		require.Equal(t, []lifecycleEvent{
			{model.UserEventActor("member"), model.EventActionAcknowledge},
			{model.APIKeyEventActor("worker"), model.EventActionResolve},
			{model.UserEventActor("member"), model.EventActionDelete},
			{model.APIKeyEventActor("worker"), model.EventActionDelete},
			{model.UserEventActor("member"), model.EventActionDelete},
			{model.APIKeyEventActor("worker"), model.EventActionDelete},
			{model.UserEventActor("member"), model.EventActionCreate},
			{model.APIKeyEventActor("worker"), model.EventActionCreate},
			{model.UserEventActor("member"), model.EventActionUpdate},
			{model.APIKeyEventActor("worker"), model.EventActionUpdate},
		}, notificationEvents)
	})
	t.Run("alert destination writes check the selected notification connection", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkAlertDestinationWrites(t, db, server, tokens, writer, machineToken, readOnly, request)
	})
	t.Run("notification disconnect revokes only the scoped local grant", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		checkNotificationDisconnect(t, db, readOnly.AccessToken, userToken, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("provider connection status uses retained organization metadata", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkOrganizationConnectionReads(t, db, readOnly, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("GitHub App disconnect uses approved organization authority", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkGitHubAppDisconnect(t, db, reader, writer, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("GitLab repository discovery checks its issuer account and live delegation", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkGitLabRepositoryDiscovery(t, db, sourceStack.Credentials, providerFixtures, admission, reader, writer, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"), server)
	})
	t.Run("GitLab disconnect rechecks authority before provider revocation", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkGitLabDisconnect(t, db, sourceStack.Credentials, providerFixtures, reader, writer, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("repository template review requires the exact project and static GitHub source", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"github"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkPipelineBackendTemplateReview(t, db, sourceStack, projectService, pipelineStore, request,
			reader, writer, browserProofPreviewToken, newMCPFixtureCall(t, server, tokens),
			newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("repository setup status uses the project and exact retained attempt", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		registry, err := connector.NewRegistry([]string{"github", "gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		checkRepositorySetupPreparation(t, db, userToken, machineToken, browserProofPreviewToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
		checkRepositorySetup(t, db, readOnly.AccessToken, userToken, machineToken, nativeKey, request, func(token, name, args string, status int) string {
			if token == machineToken {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		})
		require.Equal(t, []model.EventActor{
			model.UserEventActor("member"), model.APIKeyEventActor("worker"), model.APIKeyEventActor("worker"),
			model.UserEventActor("member"), model.APIKeyEventActor("worker"),
		}, setupAudit.actors)
	})
	t.Run("saved GitLab repository provisioning is independently authorized", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		registry, err := connector.NewRegistry([]string{"gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		gitLabWriter := &gitLabSetupWriterFixture{issuer: "https://gitlab.example.test/scm"}
		providerFixtures["gitlab"] = gitLabWriter
		t.Cleanup(func() {
			server.WithConnectorRegistry(nil)
			delete(providerFixtures, "gitlab")
		})
		writer := configureGitLabSetupWriter(t, db, sourceStack.Credentials)
		delegatedBranchExecutor = datasourcee2e.GitBranchExecutorFunc(func(_ context.Context, args datasourcessvc.GitBranchRequest) ([]datasourcessvc.DataSourceBranch, error) {
			if args.Delegated == nil || !args.Delegated.IsConnectionProbe() {
				return nil, xerror.Unexpected().Detail("the fixture expected a guarded connection probe")
			}
			return []datasourcessvc.DataSourceBranch{{Name: "main", IsDefault: true}}, nil
		})
		t.Cleanup(func() { delegatedBranchExecutor = nil })
		configureGitLabSetupBackend(t, sourceStack.Txm, projectService, dataSources, pipelineStore)
		checkGitLabRepositoryProvisioning(t, db, setupBootstrap, setupAudit, admission, writer, gitLabWriter, sourceStack.Credentials, reader, userToken, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("role reductions preserve exact authority and audit", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkRoleReductions(t, db, reader, userToken, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("API key metadata follows management opt-in and exact role", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkAPIKeyMetadata(t, db, reader, userToken, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"), &afterResolve, apiKeyRepository)
	})
	t.Run("API key revocation preserves the exact grant and audit actor", func(t *testing.T) {
		reader := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkAPIKeyRevocation(t, db, tokens, resource, reader, userToken, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"), &afterResolve)
	})
	t.Run("organization deletion requires exact confirmation and preserves blockers", func(t *testing.T) {
		checkMCPOrganizationDeletion(t, db, server, tokens, admission, clientID, resource, issueBrowserToken, request)
	})
	t.Run("pipeline catalog uses project, pipeline and organization authority", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		checkPipelineCatalog(t, db, bindingService, readOnly.AccessToken, userToken, machineToken, nativeKey, request, server, tokens, admission, notificationService, slackTest)
	})
	t.Run("readiness requires each bound source, environment and operation", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkReadinessCatalog(t, db, readOnly, machineToken, nativeKey, request, server, tokens)
	})
	t.Run("Proof observation reads and writes require a scoped audited user", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		checkProofObservationCatalog(t, db, proofObservationService, observationAudit, readOnly.AccessToken, userToken, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("operational Proof compilation authorizes retained evidence and saved inputs", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		checkOperationalProofReceipt(t, db, bindingService, proofObservationService, observationAudit, retentionLocks, userToken, readOnly, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("Proof receipts require live authority on the recorded repository source", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		modern := newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		call := func(token, name, args string, status int) string {
			if token == machineToken {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		}
		checkProofReceiptCatalog(t, db, readOnly.AccessToken, machineToken, nativeKey, request, call)
	})
	t.Run("environment catalog reads use the selected scope", func(t *testing.T) {
		const catalog = "/environments"
		const environment = catalog + "/qa"
		const projectCatalog = projectPath + catalog
		const variables = environment + "/runtime-variables"
		const secrets = environment + "/secrets"
		const compare = "/runtime-variable-comparison"
		exec := func(sql string, args ...any) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql, args...)
			require.NoError(t, err)
		}
		exec(`
INSERT INTO environments (id,organization_id,slug,name) VALUES
    (51,10,'qa','First QA'),(52,10,'staging','First staging'),(53,20,'qa','Foreign QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES
    (51,10,11,51),(52,10,12,52),(53,20,21,53);
INSERT INTO environment_runtime_variables (id,organization_id,environment_id,key,value_type,value_text) VALUES
    (51,10,51,'REGION','text','fixture-qa'),(52,10,52,'REGION','text','fixture-staging'),(53,20,53,'REGION','text','fixture-foreign');
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
    (61,10,'environment-secret','static_secret','environment_secret','active','synthetic-encrypted-secret'::bytea);
INSERT INTO environment_secrets (id,organization_id,environment_id,credential_id,key,description) VALUES
    (61,10,51,61,'API_TOKEN','Synthetic API key metadata');
INSERT INTO roles (id,organization_id,name,slug) VALUES (17,10,'Environment reader','environment-reader');
INSERT INTO permissions (resource,action) VALUES ('environments','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 17,id FROM permissions WHERE (resource,action)=('environments','read');
`)
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			request(t, http.MethodGet, first+environment, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+projectCatalog, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+variables, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+secrets, token, "", http.StatusForbidden)
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,17,'resource','environment_runtime_variables',51),(10,NULL,15,17,'resource','environment_runtime_variables',51),
       (10,19,NULL,17,'resource','environment_secrets',61),(10,NULL,15,17,'resource','environment_secrets',61);
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			require.Contains(t, request(t, http.MethodGet, first+variables+"/REGION", token, "", http.StatusOK), "fixture-qa")
			metadata := request(t, http.MethodGet, first+secrets+"/API_TOKEN", token, "", http.StatusOK)
			require.Contains(t, metadata, "Synthetic API key metadata")
			require.NotContains(t, metadata, "synthetic-encrypted-secret")
			require.NotContains(t, metadata, `"value"`)
			request(t, http.MethodGet, first+variables, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+secrets, token, "", http.StatusForbidden)
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,17,'environment','environments',51),(10,NULL,15,17,'environment','environments',51),
       (10,19,NULL,17,'project','projects',11),(10,NULL,15,17,'project','projects',11);
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			require.Contains(t, request(t, http.MethodGet, first+environment, token, "", http.StatusOK), "First QA")
			list := request(t, http.MethodGet, first+projectCatalog, token, "", http.StatusOK)
			require.Contains(t, list, "First QA")
			require.NotContains(t, list, "First staging")
			require.Contains(t, request(t, http.MethodGet, first+variables, token, "", http.StatusOK), "fixture-qa")
			require.Contains(t, request(t, http.MethodGet, first+secrets, token, "", http.StatusOK), "Synthetic API key metadata")
			request(t, http.MethodGet, first+compare, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+strings.Replace(variables, "/qa/", "/staging/", 1)+"/REGION", token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+catalog, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+catalog+"/staging", token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+"/projects/hidden"+catalog, token, "", http.StatusForbidden)
		}
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodGet, second+environment, token, "", http.StatusUnauthorized)
			request(t, http.MethodGet, second+projectCatalog, token, "", http.StatusUnauthorized)
			request(t, http.MethodGet, second+variables+"/REGION", token, "", http.StatusUnauthorized)
			request(t, http.MethodPut, first+secrets+"/API_TOKEN", token, `{}`, http.StatusForbidden)
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,17,'organization','organizations',10),(10,NULL,15,17,'organization','organizations',10);
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			list := request(t, http.MethodGet, first+catalog, token, "", http.StatusOK)
			require.Contains(t, list, "First QA")
			require.Contains(t, list, "First staging")
			require.NotContains(t, list, "Foreign QA")
			comparison := request(t, http.MethodGet, first+compare, token, "", http.StatusOK)
			require.Contains(t, comparison, "fixture-qa")
			require.Contains(t, comparison, "fixture-staging")
			require.NotContains(t, comparison, "fixture-foreign")
			require.NotContains(t, comparison, "API_TOKEN")
		}
		exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT key FROM unnest(g.operation_scope_keys) key WHERE key NOT LIKE 'getEnvironment:%')
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$1`, oauthflow.HashState(readOnly.AccessToken))
		request(t, http.MethodGet, first+environment, readOnly.AccessToken, "", http.StatusForbidden)
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=17`)
		request(t, http.MethodGet, first+catalog, readOnly.AccessToken, "", http.StatusForbidden)
		request(t, http.MethodGet, first+environment, machineToken, "", http.StatusForbidden)
	})
	t.Run("data source reads keep the exact tenant scope and public fields", func(t *testing.T) {
		const sourceList = "/data-sources"
		const warehouse = sourceList + "/warehouse"
		const repository = sourceList + "/repository"
		const cachedSchema = sourceList + "/http-cache/schema"
		const cachedSchemaPage = cachedSchema + "/page"
		const pageTool = "get_cached_data_source_schema_page"
		const proofDetail = repository + "/proof"
		const proofList = "/proof-configurations"
		const proofArgs = `{"path":{"ds_slug":"repository"}}`
		exec := func(sql string, args ...any) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql, args...)
			require.NoError(t, err)
		}
		exec(`
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
    (31,10,'warehouse-key','static_secret','postgres','active','synthetic-warehouse-secret'::bytea),
    (32,10,'repository-key','static_secret','git','active','synthetic-repository-secret'::bytea),
    (33,20,'warehouse-key','static_secret','postgres','active','synthetic-foreign-secret'::bytea),
    (34,10,'http-cache-key','static_secret','http','active','synthetic-http-secret'::bytea),
    (35,20,'http-cache-key','static_secret','http','active','synthetic-http-secret'::bytea),
    (36,20,'repository-key','static_secret','git','active','synthetic-repository-secret'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,test_error) VALUES
    (41,10,31,'warehouse','Local warehouse','postgres','{"host":"db.example.test","port":5432,"database":"orders","password":"legacy-fixture-secret"}',true,'legacy-fixture-diagnostic'),
    (42,10,32,'repository','Local repository','git','{"repo_url":"https://fixture:legacy-fixture-secret@git.example.test/local.git?secret=legacy-fixture-secret"}',true,NULL),
    (43,20,33,'warehouse','Foreign warehouse','postgres','{"host":"other.example.test","port":5432,"database":"orders"}',true,NULL),
    (44,10,34,'http-cache','Local HTTP cache','http','{"base_url":"https://api.example.test"}',true,NULL),
    (45,20,35,'http-cache','Foreign HTTP cache','http','{"base_url":"https://other.example.test"}',true,NULL),
    (46,20,36,'repository','Foreign repository','git','{"repo_url":"https://other.example.test/foreign.git"}',true,NULL);
UPDATE data_sources SET
    created_at=CASE id WHEN 41 THEN '2099-01-01T10:00:00.900Z'::timestamptz ELSE '2099-01-01T10:00:00.100Z'::timestamptz END,
    updated_at=CASE id WHEN 41 THEN '2099-01-01T10:00:00.900Z'::timestamptz ELSE '2099-01-01T10:00:00.100Z'::timestamptz END
WHERE id IN (41,42);
INSERT INTO schema_metadata (slug,data_source_id,schema_data) VALUES
    ('first-cache',44,'{"schema_type":"http","type":"http","payload":{"operations":[{"id":"local-orders","path":"/orders","method":"GET","diagnostics":["synthetic-private-diagnostic"]}]}}'),
    ('second-cache',45,'{"schema_type":"http","type":"http","payload":{"operations":[{"id":"foreign-orders","path":"/orders","method":"GET"}]}}');
INSERT INTO roles (id,organization_id,name,slug) VALUES (16,10,'Source reader','source-reader');
INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 16,id FROM permissions WHERE (resource,action)=('datasources','read');
`)
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		subjects := []string{readOnly.AccessToken, machineToken}
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		call := func(token, name, args string, status int) string {
			if token == machineToken {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		}
		const warehouseArgs = `{"path":{"ds_slug":"warehouse"}}`
		const cacheArgs = `{"path":{"ds_slug":"http-cache"}}`
		for _, token := range subjects {
			request(t, http.MethodGet, first+warehouse, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+sourceList, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+cachedSchema, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+cachedSchemaPage, token, "", http.StatusForbidden)
			require.Contains(t, call(token, "get_data_source", warehouseArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, call(token, "get_cached_data_source_schema", cacheArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, call(token, pageTool, cacheArgs, http.StatusOK), "AUTH_FORBIDDEN")
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,16,'resource','datasources',41),(10,NULL,15,16,'resource','datasources',41),
       (10,19,NULL,16,'resource','datasources',44),(10,NULL,15,16,'resource','datasources',44);
`)
		for _, token := range subjects {
			detail := request(t, http.MethodGet, first+warehouse, token, "", http.StatusOK)
			require.Contains(t, detail, "db.example.test")
			require.Contains(t, detail, "Connection test failed.")
			require.NotContains(t, detail, "legacy-fixture-")
			require.NotContains(t, detail, "synthetic-warehouse-secret")
			require.JSONEq(t, detail, mcpStructuredResult(t, call(token, "get_data_source", warehouseArgs, http.StatusOK)))
			require.Contains(t, call(token, "get_data_source", `{"path":{"ds_slug":"repository"}}`, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, call(token, "list_data_sources", "{}", http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, call(token, "get_data_source", `{"path":{"slug":"second","ds_slug":"warehouse"}}`, http.StatusOK), "VALIDATION_FAILED")
			request(t, http.MethodGet, first+repository, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+sourceList, token, "", http.StatusForbidden)
			request(t, http.MethodGet, second+warehouse, token, "", http.StatusUnauthorized)
			schema := request(t, http.MethodGet, first+cachedSchema, token, "", http.StatusOK)
			require.Contains(t, schema, "local-orders")
			require.NotContains(t, schema, "synthetic-private-diagnostic")
			require.JSONEq(t, schema, mcpStructuredResult(t, call(token, "get_cached_data_source_schema", cacheArgs, http.StatusOK)))
			request(t, http.MethodPost, first+cachedSchema, token, "", http.StatusForbidden)
			request(t, http.MethodGet, second+cachedSchema, token, "", http.StatusUnauthorized)
		}
		require.Contains(t, request(t, http.MethodGet, first+cachedSchema, nativeKey, "", http.StatusOK), "synthetic-private-diagnostic")
		older := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT key FROM unnest(g.operation_scope_keys) key WHERE key NOT LIKE 'getDataSource:%')
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$1`, oauthflow.HashState(older.AccessToken))
		refreshed, err := tokens.RotateUserRefreshToken(t.Context(), older.RefreshToken, clientID, resource)
		require.NoError(t, err)
		request(t, http.MethodGet, first+warehouse, refreshed.AccessToken, "", http.StatusForbidden)
		require.Contains(t, call(refreshed.AccessToken, "get_data_source", warehouseArgs, http.StatusOK), "AUTH_FORBIDDEN")
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,16,'organization','organizations',10),(10,NULL,15,16,'organization','organizations',10);
`)
		for _, token := range subjects {
			list := request(t, http.MethodGet, first+sourceList, token, "", http.StatusOK)
			require.Contains(t, list, "Local warehouse")
			require.Contains(t, list, "https://git.example.test/local.git")
			require.NotContains(t, list, "Foreign warehouse")
			require.NotContains(t, list, "legacy-fixture-")
			require.JSONEq(t, list, mcpStructuredResult(t, call(token, "list_data_sources", "{}", http.StatusOK)))
			firstPage := request(t, http.MethodGet, first+sourceList+"?limit=1", token, "", http.StatusOK)
			for _, limit := range []string{"1", "1.0", "1e0"} {
				require.JSONEq(t, firstPage, mcpStructuredResult(t, call(token, "list_data_sources", `{"query":{"limit":`+limit+`}}`, http.StatusOK)))
			}
			for _, sort := range []string{"data_source_created_at", "data_source_updated_at"} {
				firstArgs := fmt.Sprintf(`{"query":{"limit":1,"sort_by":%q,"order":"desc"}}`, sort)
				var firstPage, secondPage, previous api.DataSourceListResponse
				firstBody := mcpStructuredResult(t, call(token, "list_data_sources", firstArgs, http.StatusOK))
				require.NoError(t, json.Unmarshal([]byte(firstBody), &firstPage))
				require.Len(t, firstPage.DataSources, 1)
				require.Equal(t, "warehouse", firstPage.DataSources[0].Slug)
				require.NotNil(t, firstPage.NextCursor)

				nextArgs := fmt.Sprintf(`{"query":{"limit":1,"sort_by":%q,"order":"desc","cursor":%q}}`, sort, *firstPage.NextCursor)
				nextBody := mcpStructuredResult(t, call(token, "list_data_sources", nextArgs, http.StatusOK))
				require.NoError(t, json.Unmarshal([]byte(nextBody), &secondPage))
				require.Len(t, secondPage.DataSources, 1)
				require.Equal(t, "repository", secondPage.DataSources[0].Slug)
				require.NotNil(t, secondPage.PrevCursor)

				prevArgs := fmt.Sprintf(`{"query":{"limit":1,"sort_by":%q,"order":"desc","direction":"prev","cursor":%q}}`, sort, *secondPage.PrevCursor)
				prevBody := mcpStructuredResult(t, call(token, "list_data_sources", prevArgs, http.StatusOK))
				require.NoError(t, json.Unmarshal([]byte(prevBody), &previous))
				require.Equal(t, firstPage.NextCursor, previous.NextCursor)
				require.Nil(t, previous.PrevCursor)
				require.JSONEq(t, firstBody, prevBody)
				restPrev := first + sourceList + "?limit=1&order=desc&direction=prev&sort_by=" + sort + "&cursor=" + url.QueryEscape(*secondPage.PrevCursor)
				require.JSONEq(t, request(t, http.MethodGet, restPrev, token, "", http.StatusOK), prevBody)
				lastArgs := fmt.Sprintf(`{"query":{"limit":1,"sort_by":%q,"order":"desc","direction":"prev"}}`, sort)
				lastBody := mcpStructuredResult(t, call(token, "list_data_sources", lastArgs, http.StatusOK))
				var last api.DataSourceListResponse
				require.NoError(t, json.Unmarshal([]byte(lastBody), &last))
				require.NotNil(t, last.PrevCursor)
				require.Nil(t, last.NextCursor)
				require.False(t, last.HasMore)
				require.JSONEq(t, request(t, http.MethodGet, first+sourceList+"?limit=1&order=desc&direction=prev&sort_by="+sort, token, "", http.StatusOK), lastBody)
			}
			require.Contains(t, call(token, "list_data_sources", `{"query":{"limit":1.5}}`, http.StatusOK), "VALIDATION_FAILED")
			request(t, http.MethodGet, second+sourceList, token, "", http.StatusUnauthorized)
			request(t, http.MethodGet, first+proofDetail, token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+proofList, token, "", http.StatusForbidden)
			require.Contains(t, call(token, "get_data_source_proof_configuration", proofArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, call(token, "list_proof_configurations", "{}", http.StatusOK), "AUTH_FORBIDDEN")
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (123,10,'Proof pipeline reader','proof-pipeline-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 123,id FROM permissions WHERE (resource,action)=('pipelines','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,123,'organization','organizations',10),(10,NULL,15,123,'organization','organizations',10);
DELETE FROM authorization_scoped_grants WHERE role_id=16 AND scope='organization';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,16,'resource','datasources',42),(10,NULL,15,16,'resource','datasources',42);
`)
		for _, token := range subjects {
			detail := request(t, http.MethodGet, first+proofDetail, token, "", http.StatusOK)
			require.JSONEq(t, detail, mcpStructuredResult(t, call(token, "get_data_source_proof_configuration", proofArgs, http.StatusOK)))
			require.Contains(t, call(token, "list_proof_configurations", "{}", http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, detail, "Local repository")
			require.NotContains(t, detail, "legacy-fixture-")
			request(t, http.MethodGet, first+proofList, token, "", http.StatusForbidden)
			request(t, http.MethodGet, second+proofDetail, token, "", http.StatusUnauthorized)
			request(t, http.MethodPut, first+proofDetail, token, "{}", http.StatusForbidden)
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,16,'organization','organizations',10),(10,NULL,15,16,'organization','organizations',10);
`)
		for _, token := range subjects {
			list := request(t, http.MethodGet, first+proofList, token, "", http.StatusOK)
			require.JSONEq(t, `{"configurations":`+list+`}`, mcpStructuredResult(t, call(token, "list_proof_configurations", "{}", http.StatusOK)))
			require.Contains(t, list, "Local repository")
			require.NotContains(t, list, "Foreign repository")
		}
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=123`)
		t.Run("saved query definitions use source and query scopes", func(t *testing.T) {
			checkQueryCatalog(t, db, readOnly.AccessToken, userToken, machineToken, nativeKey, request, server, tokens)
		})
		t.Run("large cached schema pages reconstruct the exact redacted result", func(t *testing.T) {
			modern := newMCPFixtureCall(t, server, tokens)
			legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
			call := func(token, name, args string, status int) string {
				if token == machineToken {
					return legacy(token, name, args, status)
				}
				return modern(token, name, args, status)
			}
			exec := func(sql string, args ...any) {
				t.Helper()
				_, err := db.Exec(t.Context(), sql, args...)
				require.NoError(t, err)
			}
			const cacheDetail = first + "/data-sources/http-cache"
			const updateCache = `UPDATE schema_metadata SET schema_data=$1::jsonb WHERE data_source_id=44`
			var original json.RawMessage
			require.NoError(t, db.QueryRow(t.Context(), `SELECT schema_data FROM schema_metadata WHERE data_source_id=44`).Scan(&original))
			t.Cleanup(func() {
				_, err := db.Exec(context.WithoutCancel(t.Context()), updateCache, original)
				require.NoError(t, err)
			})
			exec(`UPDATE schema_metadata SET schema_data=jsonb_build_object('schema_type','http','type','http','payload',jsonb_build_object('operations',(
SELECT jsonb_agg(jsonb_build_object('id','fixture-'||n,'path','/fixture-'||n,'method','GET',
    'description',repeat('é',31),'diagnostics',jsonb_build_array('synthetic-private-diagnostic')) ORDER BY n)
FROM generate_series(1,1200) AS fixture(n)))) WHERE data_source_id=44`)
			var largeSchema json.RawMessage
			require.NoError(t, db.QueryRow(t.Context(), `SELECT schema_data FROM schema_metadata WHERE data_source_id=44`).Scan(&largeSchema))
			initialCursors := make(map[string]string, len(subjects))
			for _, token := range subjects {
				full := request(t, http.MethodGet, first+cachedSchema, token, "", http.StatusOK)
				require.Greater(t, len(full), 96*1024)
				require.NotContains(t, full, "synthetic-private-diagnostic")
				detail := mcpStructuredResult(t, call(token, "get_data_source", cacheArgs, http.StatusOK))
				var metadata api.DataSource
				require.NoError(t, json.Unmarshal([]byte(detail), &metadata))
				require.Equal(t, "Local HTTP cache", metadata.Name)
				require.NotNil(t, metadata.SchemaIncluded)
				require.False(t, *metadata.SchemaIncluded)
				placeholder, err := metadata.Schema.AsHTTPSchemaResponse()
				require.NoError(t, err)
				require.Empty(t, placeholder.Operations)
				restDetail := request(t, http.MethodGet, cacheDetail, token, "", http.StatusOK)
				require.NotContains(t, restDetail, "schema_included")
				require.Contains(t, restDetail, "fixture-1200")
				tooLarge := call(token, "get_cached_data_source_schema", cacheArgs, http.StatusOK)
				require.Contains(t, tooLarge, "MCP_RESULT_TOO_LARGE")
				require.Contains(t, tooLarge, pageTool)
				var assembled strings.Builder
				var cursor string
				for pageNumber := 0; ; pageNumber++ {
					require.LessOrEqual(t, pageNumber, len(full)/(16*1024-3)+1)
					path, args := first+cachedSchemaPage, cacheArgs
					if cursor != "" {
						path += "?cursor=" + url.QueryEscape(cursor)
						args = fmt.Sprintf(`{"path":{"ds_slug":"http-cache"},"query":{"cursor":%q}}`, cursor)
					}
					pageJSON := mcpStructuredResult(t, call(token, pageTool, args, http.StatusOK))
					require.JSONEq(t, request(t, http.MethodGet, path, token, "", http.StatusOK), pageJSON)
					var page api.CachedDataSourceSchemaPage
					require.NoError(t, json.Unmarshal([]byte(pageJSON), &page))
					require.NotEmpty(t, page.SchemaFragment)
					require.LessOrEqual(t, len(page.SchemaFragment), 16*1024)
					assembled.WriteString(page.SchemaFragment)
					if page.NextCursor == nil {
						require.Positive(t, pageNumber)
						break
					}
					cursor = *page.NextCursor
					if pageNumber == 0 {
						initialCursors[token] = cursor
					}
				}
				require.JSONEq(t, full, assembled.String())
			}
			exec(updateCache, `{"schema_type":"http","type":"http","payload":{"operations":[{"id":"bad","request_body":[]}]}}`)
			for _, token := range subjects {
				unpaged := request(t, http.MethodGet, first+cachedSchema, token, "", http.StatusBadRequest)
				require.JSONEq(t, unpaged, request(t, http.MethodGet, first+cachedSchemaPage, token, "", http.StatusBadRequest))
				require.Contains(t, call(token, pageTool, cacheArgs, http.StatusOK), "VALIDATION_FAILED")
				detail := mcpStructuredResult(t, call(token, "get_data_source", cacheArgs, http.StatusOK))
				var metadata api.DataSource
				require.NoError(t, json.Unmarshal([]byte(detail), &metadata))
				require.Equal(t, "Local HTTP cache", metadata.Name)
				require.Equal(t, api.DataSourceSchemaStatusFailed, metadata.SchemaStatus)
				require.NotNil(t, metadata.SchemaDiagnostic)
				require.Equal(t, "SCHEMA_RESPONSE_MAPPING_FAILED", metadata.SchemaDiagnostic.Code)
				require.Nil(t, metadata.SchemaIncluded)
				placeholder, err := metadata.Schema.AsHTTPSchemaResponse()
				require.NoError(t, err)
				require.Empty(t, placeholder.Operations)
			}
			exec(`UPDATE schema_metadata
				SET schema_data=jsonb_set($1::jsonb, '{payload,operations,0,description}', to_jsonb('changed visible description'::text))
				WHERE data_source_id=44`, largeSchema)
			for _, token := range subjects {
				initialCursor := initialCursors[token]
				require.NotEmpty(t, initialCursor)
				args := fmt.Sprintf(`{"path":{"ds_slug":"http-cache"},"query":{"cursor":%q}}`, initialCursor)
				require.Contains(t, call(token, pageTool, args, http.StatusOK), "CACHED_SCHEMA_CURSOR_INVALID")
				request(t, http.MethodGet, first+cachedSchemaPage+"?cursor="+url.QueryEscape(initialCursor), token, "", http.StatusBadRequest)
				request(t, http.MethodGet, second+cachedSchemaPage, token, "", http.StatusUnauthorized)
			}
		})
	})
	t.Run("delegated ODCS import binds the exact Git backend", func(t *testing.T) {
		checkDelegatedODCSImport(t, db, projectService, pipelineStore, artifactSource,
			request, userToken, machineToken, func(t *testing.T, user slug.Slug) string {
				return issueBrowserToken(t, user, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			}, newMCPFixtureCall(t, server, tokens),
			newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("ODCS reads use project and contract authority", func(t *testing.T) {
		const (
			visible  = first + projectPath + "/contracts"
			hidden   = first + "/projects/hidden/contracts"
			foreign  = second + projectPath + "/contracts"
			document = `{"kind":"DataContract","apiVersion":"v3.2.0","id":"read-orders","version":"1","schema":[{"name":"Orders","id":"order","properties":[{"name":"amount","logicalType":"integer"}]}]}`
		)
		for _, fixture := range []struct{ org, project, contract slug.Slug }{
			{"first", "visible", "read-orders"},
			{"first", "visible", "read-sibling"},
			{"first", "hidden", "read-orders"},
			{"first", "hidden", "read-sibling"},
			{"second", "visible", "read-orders"},
		} {
			identity := fixture.contract.String()
			_, err := contracts.CreateContract(t.Context(), fixture.org, fixture.project, model.NewODCSContract{Slug: fixture.contract, Name: identity, ODCSID: identity})
			require.NoError(t, err)
			_, err = contracts.CreateRevision(t.Context(), fixture.org, fixture.project, fixture.contract, "v1", []byte(strings.Replace(document, "read-orders", identity, 1)))
			require.NoError(t, err)
		}
		_, err := contracts.CreateRevision(t.Context(), "first", "visible", "read-orders", "paging-revision",
			[]byte(strings.Replace(document, `"version":"1"`, `"version":"paging"`, 1)))
		require.NoError(t, err)
		exec := func(sql string, args ...any) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql, args...)
			require.NoError(t, err)
		}
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		call := newMCPFixtureCall(t, server, tokens)
		reads := []struct {
			tool, suffix, field, revision string
			query                         map[string]string
		}{
			{"get_odcs_contract", "/read-orders", `"odcs_id":"read-orders"`, "", nil},
			{"list_odcs_revisions", "/read-orders/revisions", `"revisions"`, "", nil},
			{"get_odcs_revision", "/read-orders/revisions/v1", `"document"`, "v1", nil},
			{"inspect_odcs_revision", "/read-orders/revisions/v1/inspection?schema_object_id=order", `"document_valid":true`, "v1", map[string]string{"schema_object_id": "order"}},
		}
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			list := request(t, http.MethodGet, visible, token, "", http.StatusOK)
			require.Contains(t, list, "read-orders")
			require.Contains(t, list, "read-sibling")
			request(t, http.MethodGet, hidden, token, "", http.StatusForbidden)
			if token != nativeKey {
				require.JSONEq(t, list, mcpStructuredResult(t, call(token, "list_odcs_contracts", mcpODCSArguments(t, "visible", "", "", "", nil), http.StatusOK)))
				require.Contains(t, call(token, "list_odcs_contracts", mcpODCSArguments(t, "hidden", "", "", "", nil), http.StatusOK), "AUTH_FORBIDDEN")
			}
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (1965,10,'ODCS reader','odcs-reader');
INSERT INTO role_permissions (role_id,permission_id)
SELECT 1965,id FROM permissions WHERE (resource,action)=('projects','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,1965,'project','projects',11),(10,NULL,15,1965,'project','projects',11);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, subject.member_id, subject.api_key_id, 1965, 'resource', 'contracts', c.id
FROM odcs_contracts c CROSS JOIN (VALUES (19,NULL::integer),(NULL::integer,15)) subject(member_id,api_key_id)
WHERE c.organization_id=10 AND c.project_id=12 AND c.slug='read-orders';
`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=1965`)
			require.NoError(t, err)
		})
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			for _, read := range reads {
				require.Contains(t, request(t, http.MethodGet, visible+read.suffix, token, "", http.StatusOK), read.field)
				require.Contains(t, request(t, http.MethodGet, hidden+read.suffix, token, "", http.StatusOK), read.field)
			}
			request(t, http.MethodGet, hidden, token, "", http.StatusForbidden)
		}
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodGet, foreign, token, "", http.StatusUnauthorized)
			for _, read := range reads {
				request(t, http.MethodGet, foreign+read.suffix, token, "", http.StatusUnauthorized)
				request(t, http.MethodGet, hidden+strings.Replace(read.suffix, "read-orders", "read-sibling", 1), token, "", http.StatusForbidden)
				for _, project := range []struct{ slug, base string }{{"visible", visible}, {"hidden", hidden}} {
					args := mcpODCSArguments(t, project.slug, "read-orders", read.revision, "", read.query)
					expected := request(t, http.MethodGet, project.base+read.suffix, token, "", http.StatusOK)
					require.JSONEq(t, expected, mcpStructuredResult(t, call(token, read.tool, args, http.StatusOK)))
				}
				args := mcpODCSArguments(t, "hidden", "read-sibling", read.revision, "", read.query)
				require.Contains(t, call(token, read.tool, args, http.StatusOK), "AUTH_FORBIDDEN")
			}
			request(t, http.MethodPost, visible+"/read-orders/impact", token, `{}`, http.StatusForbidden)
		}
		type pageMetadata struct {
			Next    *string `json:"next_cursor"`
			Prev    *string `json:"prev_cursor"`
			HasMore bool    `json:"has_more"`
		}
		legacyCall := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		for _, subject := range []struct {
			token string
			call  func(string, string, string, int) string
		}{{readOnly.AccessToken, call}, {machineToken, legacyCall}} {
			for _, target := range []struct{ tool, path, contract string }{
				{"list_odcs_contracts", visible, ""},
				{"list_odcs_revisions", visible + "/read-orders/revisions", "read-orders"},
			} {
				readPage := func(direction, cursor string) (string, pageMetadata) {
					t.Helper()
					var args map[string]any
					require.NoError(t, json.Unmarshal([]byte(mcpODCSArguments(t, "visible", target.contract, "", "", nil)), &args))
					query := map[string]any{"limit": 1, "direction": direction}
					suffix := "?limit=1&direction=" + direction
					if cursor != "" {
						query["cursor"] = cursor
						suffix += "&cursor=" + url.QueryEscape(cursor)
					}
					args["query"] = query
					wire, err := json.Marshal(args)
					require.NoError(t, err)
					result := mcpStructuredResult(t, subject.call(subject.token, target.tool, string(wire), http.StatusOK))
					require.JSONEq(t, request(t, http.MethodGet, target.path+suffix, subject.token, "", http.StatusOK), result)
					var metadata pageMetadata
					require.NoError(t, json.Unmarshal([]byte(result), &metadata))
					return result, metadata
				}
				initial, firstPage := readPage("next", "")
				require.NotNil(t, firstPage.Next)
				_, secondPage := readPage("next", *firstPage.Next)
				require.NotNil(t, secondPage.Prev)
				back, previous := readPage("prev", *secondPage.Prev)
				require.JSONEq(t, initial, back)
				require.Nil(t, previous.Prev)
				_, last := readPage("prev", "")
				require.NotNil(t, last.Prev)
				require.Nil(t, last.Next)
				require.False(t, last.HasMore)
			}
		}
		older := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT key FROM unnest(g.operation_scope_keys) key WHERE key NOT LIKE '%ODCS%')
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$1`, oauthflow.HashState(older.AccessToken))
		refreshed, err := tokens.RotateUserRefreshToken(t.Context(), older.RefreshToken, clientID, resource)
		require.NoError(t, err)
		request(t, http.MethodGet, visible, refreshed.AccessToken, "", http.StatusForbidden)
		for _, read := range reads {
			request(t, http.MethodGet, visible+read.suffix, refreshed.AccessToken, "", http.StatusForbidden)
			args := mcpODCSArguments(t, "visible", "read-orders", read.revision, "", read.query)
			require.Contains(t, call(refreshed.AccessToken, read.tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		}

		// Insert synthetic corruption without disabling the revision immutability trigger.
		original, err := odcs.Record([]byte(strings.Replace(document, `"version":"1"`, `"version":"2"`, 1)), "read-orders")
		require.NoError(t, err)
		exec(`INSERT INTO odcs_contract_revisions
(organization_id,project_id,contract_id,slug,digest,odcs_version,document_version,declared_status,document,schema_objects)
SELECT 10,11,c.id,fixture.slug,fixture.digest,'v3.2.0','2','',fixture.document,'[]'
FROM odcs_contracts c CROSS JOIN (VALUES
    ('damaged',$1::text,$2::bytea),
    ('inadmissible','sha256:invalid-fixture',convert_to('{}','UTF8'))
) fixture(slug,digest,document)
WHERE c.organization_id=10 AND c.project_id=11 AND c.slug='read-orders'`,
			original.Digest, []byte(strings.Replace(document, `"version":"1"`, `"version":"3"`, 1)))
		damaged := visible + "/read-orders/revisions/damaged"
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			for _, path := range []string{damaged, damaged + "/inspection?schema_object_id=order", visible + "/read-orders/revisions/inadmissible"} {
				body := request(t, http.MethodGet, path, token, "", http.StatusInternalServerError)
				require.NotContains(t, body, `"document"`)
				require.NotContains(t, body, `"amount"`)
			}
			for _, tool := range []string{"get_odcs_revision", "inspect_odcs_revision"} {
				body := call(token, tool, mcpODCSArguments(t, "visible", "read-orders", "damaged", "", nil), http.StatusOK)
				require.Contains(t, body, "INTERNAL_SERVER_ERROR")
				require.NotContains(t, body, "amount")
			}
		}
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=1965`)
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodGet, hidden+reads[0].suffix, token, "", http.StatusForbidden)
		}
		require.NoError(t, tokens.RevokeUserToken(t.Context(), readOnly.AccessToken, clientID, resource))
		request(t, http.MethodGet, visible, readOnly.AccessToken, "", http.StatusUnauthorized)
	})
	t.Run("ODCS original download binds the bytes to the selected contract revision", func(t *testing.T) {
		const (
			contractsPath = "/projects/hidden/contracts/"
			commit        = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			legacyRepo    = "https://git.example.test/orders?label=synthetic-private"
			document      = `{"kind":"DataContract","apiVersion":"v3.2.0","id":"artifact-orders","version":"1","schema":[{"name":"Orders","id":"order","properties":[{"name":"amount","logicalType":"integer"}]}]}`
		)
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		call := newMCPFixtureCall(t, server, tokens)
		artifactArgs := func(contract, revision, repo, file string) string {
			return mcpODCSArguments(t, "hidden", contract, revision, "", map[string]string{"source_repo": repo, "commit": commit, "path": file})
		}
		exec := func(sql string, args ...any) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql, args...)
			require.NoError(t, err)
		}
		store := func(file, revision, digest string, raw []byte) {
			t.Helper()
			require.NoError(t, contractRepo.CreateArtifact(t.Context(), db, "first", "hidden", model.ODCSArtifact{
				ContractSlug: "artifact-orders", RevisionSlug: slug.Slug(revision), Path: file, SourceRepo: legacyRepo,
				Commit: commit, Format: "json", ArtifactDigest: digest, Original: raw,
			}))
		}
		path := func(contract, revision, repo, file string) string {
			query := url.Values{"source_repo": {repo}, "commit": {commit}, "path": {file}}
			return contractsPath + contract + "/revisions/" + revision + "/artifact?" + query.Encode()
		}
		for _, fixture := range []struct{ org, project, contract slug.Slug }{
			{"first", "hidden", "artifact-orders"},
			{"first", "hidden", "artifact-sibling"},
			{"second", "visible", "artifact-orders"},
		} {
			identity := fixture.contract.String()
			_, err := contracts.CreateContract(t.Context(), fixture.org, fixture.project, model.NewODCSContract{Slug: fixture.contract, Name: identity, ODCSID: identity})
			require.NoError(t, err)
			_, err = contracts.CreateRevision(t.Context(), fixture.org, fixture.project, fixture.contract, "v1", []byte(strings.Replace(document, "artifact-orders", identity, 1)))
			require.NoError(t, err)
		}
		original := []byte(document + "\n")
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(original))
		valid := path("artifact-orders", "v1", legacyRepo, "contracts/orders.json")
		store("contracts/orders.json", "v1", digest, original)
		largeArtifact := []byte(document + strings.Repeat(" ", odcs.MaxDocumentBytes-len(document)))
		store("contracts/large.json", "v1", fmt.Sprintf("sha256:%x", sha256.Sum256(largeArtifact)), largeArtifact)
		store("contracts/damaged.json", "v1", "sha256:invalid-fixture", original)
		changed := []byte(strings.Replace(document, `"version":"1"`, `"version":"2"`, 1))
		store("contracts/mismatched.json", "v1", fmt.Sprintf("sha256:%x", sha256.Sum256(changed)), changed)
		_, err := contracts.CreateRevision(t.Context(), "first", "hidden", "artifact-orders", "v2", changed)
		require.NoError(t, err)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			request(t, http.MethodGet, first+valid, token, "", http.StatusForbidden)
			if token != nativeKey {
				args := artifactArgs("artifact-orders", "v1", legacyRepo, "contracts/orders.json")
				require.Contains(t, call(token, "get_odcs_artifact", args, http.StatusOK), "AUTH_FORBIDDEN")
			}
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (1966,10,'ODCS artifact reader','odcs-artifact-reader');
INSERT INTO role_permissions (role_id,permission_id)
SELECT 1966,id FROM permissions WHERE (resource,action)=('projects','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, subject.member_id, subject.api_key_id, 1966, 'resource', 'contracts', c.id
FROM odcs_contracts c CROSS JOIN (VALUES (19,NULL::integer),(NULL::integer,15)) subject(member_id,api_key_id)
WHERE c.organization_id=10 AND c.project_id=12 AND c.slug='artifact-orders';
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			body := request(t, http.MethodGet, first+valid, token, "", http.StatusOK)
			var artifact model.ODCSArtifact
			require.NoError(t, json.Unmarshal([]byte(body), &artifact))
			require.Equal(t, original, artifact.Original)
			require.Equal(t, digest, artifact.ArtifactDigest)
			require.True(t, strings.HasPrefix(artifact.SourceRepo, "odcs-artifact:"))
			require.NotContains(t, body, "synthetic-private")
			request(t, http.MethodGet, first+path("artifact-orders", "v1", artifact.SourceRepo, "contracts/orders.json"), token, "", http.StatusOK)
			request(t, http.MethodGet, first+path("artifact-orders", "v2", legacyRepo, "contracts/orders.json"), token, "", http.StatusNotFound)
			request(t, http.MethodGet, first+path("artifact-sibling", "v1", legacyRepo, "contracts/orders.json"), token, "", http.StatusForbidden)
			if token != nativeKey {
				args := artifactArgs("artifact-orders", "v1", artifact.SourceRepo, "contracts/orders.json")
				require.JSONEq(t, body, mcpStructuredResult(t, call(token, "get_odcs_artifact", args, http.StatusOK)))
				args = artifactArgs("artifact-orders", "v2", artifact.SourceRepo, "contracts/orders.json")
				require.Contains(t, call(token, "get_odcs_artifact", args, http.StatusOK), "NOT_FOUND")
				args = artifactArgs("artifact-sibling", "v1", artifact.SourceRepo, "contracts/orders.json")
				require.Contains(t, call(token, "get_odcs_artifact", args, http.StatusOK), "AUTH_FORBIDDEN")
			}
		}
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodGet, second+strings.Replace(valid, "/hidden/", "/visible/", 1), token, "", http.StatusUnauthorized)
			for _, fixture := range []struct {
				file    string
				content []byte
			}{{"contracts/damaged.json", original}, {"contracts/mismatched.json", changed}} {
				body := request(t, http.MethodGet, first+path("artifact-orders", "v1", legacyRepo, fixture.file), token, "", http.StatusInternalServerError)
				require.NotContains(t, body, `"original"`)
				args := artifactArgs("artifact-orders", "v1", legacyRepo, fixture.file)
				reply := call(token, "get_odcs_artifact", args, http.StatusOK)
				require.Contains(t, reply, "INTERNAL_SERVER_ERROR")
				require.NotContains(t, reply, `"original"`)
				require.NotContains(t, reply, base64.StdEncoding.EncodeToString(fixture.content))
				require.NotContains(t, reply, "synthetic-private")
			}
		}
		legacyCall := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		args := artifactArgs("artifact-orders", "v1", legacyRepo, "contracts/large.json")
		for _, fixture := range []struct {
			token string
			call  func(string, string, string, int) string
		}{{readOnly.AccessToken, call}, {machineToken, legacyCall}} {
			var artifact model.ODCSArtifact
			reply := fixture.call(fixture.token, "get_odcs_artifact", args, http.StatusOK)
			require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, reply)), &artifact))
			require.Equal(t, sha256.Sum256(largeArtifact), sha256.Sum256(artifact.Original))
		}
		exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT key FROM unnest(g.operation_scope_keys) key WHERE key NOT LIKE 'getODCSArtifact:%')
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$1`, oauthflow.HashState(readOnly.AccessToken))
		request(t, http.MethodGet, first+valid, readOnly.AccessToken, "", http.StatusForbidden)
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=1966`)
	})
	t.Run("ODCS impact preview protects the project consumer inventory", func(t *testing.T) {
		const (
			impactPath  = projectPath + "/contracts/impact-orders/impact"
			requestBody = `{"from_revision_slug":"v1","to_revision_slug":"v2"}`
			document    = `{"kind":"DataContract","apiVersion":"v3.2.0","id":"impact-orders","version":"1","schema":[{"name":"Orders","id":"orders","properties":[{"name":"amount","logicalType":"integer"}]}]}`
			candidate   = `{"metadata":{"slug":"impact-candidate","name":"Synthetic impact"},"steps":[{"kind":"input","slug":"candidate-input","input":{"output_contract_ref":{"contract_slug":"impact-orders","revision_slug":"v1","schema_object_id":"orders"}}}]}`
		)
		for _, org := range []slug.Slug{"first", "second"} {
			_, err := contracts.CreateContract(t.Context(), org, "visible", model.NewODCSContract{Slug: "impact-orders", Name: "Impact Orders", ODCSID: "impact-orders"})
			require.NoError(t, err)
			_, err = contracts.CreateRevision(t.Context(), org, "visible", "impact-orders", "v1", []byte(document))
			require.NoError(t, err)
			_, err = contracts.CreateRevision(t.Context(), org, "visible", "impact-orders", "v2", []byte(strings.Replace(document, `"version":"1"`, `"version":"2"`, 1)))
			require.NoError(t, err)
		}
		exec := func(sql string, args ...any) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql, args...)
			require.NoError(t, err)
		}
		exec(`INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit) VALUES
    (81,11,'impact-candidate','Synthetic impact',$1,'pipelines/impact.json','refs/heads/main',repeat('b',40)),
    (82,21,'impact-candidate','Foreign impact',$2,'pipelines/impact.json','refs/heads/main',repeat('b',40))`,
			candidate, strings.Replace(candidate, "candidate-input", "foreign-input", 1))
		exec(`
INSERT INTO users (id,slug,email,role,verified_at) VALUES (87,'other-member','other-member@example.test','user',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (87,10,87,13);
INSERT INTO roles (id,organization_id,name,slug) VALUES (81,10,'Impact reader','impact-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 81,id FROM permissions WHERE (resource,action)=('pipelines','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, subject.member_id, subject.api_key_id, 14, 'resource', 'contracts', c.id
FROM odcs_contracts c CROSS JOIN (VALUES (19,NULL::integer),(NULL::integer,15)) subject(member_id,api_key_id)
WHERE c.organization_id=10 AND c.project_id=11 AND c.slug='impact-orders';
`)
		exec(`INSERT INTO pipeline_drafts (id,organization_id,project_id,pipeline_slug,member_id,spec_jsonb) VALUES (81,10,11,'impact-candidate',87,$1)`,
			strings.Replace(candidate, "candidate-input", "private-draft-input", 1))
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		call := newMCPFixtureCall(t, server, tokens)
		previewMCP := func(token, payload string) string {
			t.Helper()
			return call(token, "preview_odcs_revision_impact", mcpODCSArguments(t, "visible", "impact-orders", "", payload, nil), http.StatusOK)
		}
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodPost, first+impactPath, token, requestBody, http.StatusForbidden)
			require.Contains(t, previewMCP(token, requestBody), "AUTH_FORBIDDEN")
		}
		require.Contains(t, request(t, http.MethodPost, first+impactPath, nativeKey, requestBody, http.StatusOK), "private-draft-input")
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,81,'project','projects',11),(10,NULL,15,81,'project','projects',11);
`)
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			preview := request(t, http.MethodPost, first+impactPath, token, requestBody, http.StatusOK)
			require.Contains(t, preview, "candidate-input")
			require.NotContains(t, preview, "private-draft-input")
			require.NotContains(t, preview, "foreign-input")
			admissionChecks := 0
			admission.afterWriteCheck = func(context.Context) error { admissionChecks++; return nil }
			reply := previewMCP(token, requestBody)
			admission.afterWriteCheck = nil
			require.Equal(t, 1, admissionChecks)
			require.JSONEq(t, preview, mcpStructuredResult(t, reply))
			const duplicateField = `{"from_revision_slug":"v1","to_revision_slug":"v2","to_revision_slug":"v2"}`
			request(t, http.MethodPost, first+impactPath, token, duplicateField, http.StatusBadRequest)
			require.Contains(t, previewMCP(token, duplicateField), "VALIDATION_FAILED")
			request(t, http.MethodPost, second+impactPath, token, requestBody, http.StatusUnauthorized)
			// With both pipeline targets authorized, the request reaches retained plan lookup.
			missingPlan := fmt.Sprintf(`{"from_revision_slug":"v1","to_revision_slug":"v2",
"from_plan":{"pipeline_slug":"impact-candidate","digest":"sha256:%[1]s"},"to_plan":{"pipeline_slug":"impact-candidate","digest":"sha256:%[1]s"}}`, strings.Repeat("a", 64))
			result := request(t, http.MethodPost, first+impactPath, token, missingPlan, http.StatusBadRequest)
			require.Contains(t, result, "ODCS_IMPACT_SELECTION_UNAVAILABLE")
			require.Contains(t, previewMCP(token, missingPlan), "VALIDATION_FAILED")
			missingPlanTarget := strings.Replace(missingPlan, `"to_plan":{"pipeline_slug":"impact-candidate"`, `"to_plan":{"pipeline_slug":"missing"`, 1)
			request(t, http.MethodPost, first+impactPath, token, missingPlanTarget, http.StatusForbidden)
			decimalProjection := strings.ReplaceAll(missingPlanTarget, `"digest":`, `"projection_input":0.0,"digest":`)
			require.Contains(t, previewMCP(token, decimalProjection), "AUTH_FORBIDDEN")
		}
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=14 AND target_kind='contracts'
AND target_id=(SELECT id FROM odcs_contracts WHERE organization_id=10 AND project_id=11 AND slug='impact-orders')`)
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			request(t, http.MethodPost, first+impactPath, token, requestBody, http.StatusForbidden)
		}
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=81`)
	})
	t.Run("delegated ODCS writes preserve catalog scope and immutability", func(t *testing.T) {
		const (
			visible = first + projectPath + "/contracts"
			hidden  = first + "/projects/hidden/contracts"
			foreign = second + projectPath + "/contracts"
			create  = `{"slug":"denied","name":"Denied","odcs_id":"denied"}`
			rename  = `{"name":"Renamed contract","status":"active"}`
			archive = `{"name":"Archived contract","status":"archived"}`
		)
		for _, fixture := range []struct{ org, project slug.Slug }{{"first", "visible"}, {"first", "hidden"}, {"second", "visible"}} {
			_, err := contracts.CreateContract(t.Context(), fixture.org, fixture.project, model.NewODCSContract{Slug: "orders", Name: "Orders", ODCSID: "orders"})
			require.NoError(t, err)
		}
		revision := func(identity, version string) string {
			return fmt.Sprintf(`{"slug":"%s","document":{"kind":"DataContract","apiVersion":"v3.2.0","id":"%s","version":"%s","schema":[]}}`,
				version, identity, version)
		}
		_, err := db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (1964,10,'ODCS writer','odcs-writer');
INSERT INTO permissions (resource,action) VALUES ('projects','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 1964,id FROM permissions WHERE resource='projects' AND action IN ('read','create','update');
INSERT INTO authorization_scoped_grants (slug,organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES ('odcs-write-user-project',10,19,NULL,1964,'project','projects',11),
       ('odcs-write-machine-project',10,NULL,15,1964,'project','projects',11);`)
		require.NoError(t, err)
		t.Cleanup(func() {
			admission.afterWriteCheck = nil
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=1964`)
			require.NoError(t, err)
		})
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		call := newMCPFixtureCall(t, server, tokens)
		writeMCP := func(token, tool, project, contract, body string) string {
			t.Helper()
			return call(token, tool, mcpODCSArguments(t, project, contract, "", body, nil), http.StatusOK)
		}
		request(t, http.MethodPost, visible, readOnly, create, http.StatusForbidden)
		request(t, http.MethodPut, visible+"/orders", readOnly, rename, http.StatusForbidden)
		request(t, http.MethodPost, visible+"/orders/revisions", readOnly, revision("orders", "readonly"), http.StatusForbidden)
		request(t, http.MethodPost, visible, accountToken, create, http.StatusUnauthorized)
		require.Contains(t, writeMCP(readOnly, "create_odcs_contract", "visible", "", create), "AUTH_FORBIDDEN")
		require.Contains(t, writeMCP(readOnly, "update_odcs_contract", "visible", "orders", rename), "AUTH_FORBIDDEN")
		require.Contains(t, writeMCP(readOnly, "create_odcs_revision", "visible", "orders", revision("orders", "readonly")), "AUTH_FORBIDDEN")
		for _, subject := range []struct{ identity, token string }{{"user-orders", userToken}, {"machine-orders", machineToken}} {
			for _, scope := range []struct {
				path   string
				status int
			}{{hidden, http.StatusForbidden}, {foreign, http.StatusUnauthorized}} {
				request(t, http.MethodPost, scope.path, subject.token, create, scope.status)
				request(t, http.MethodPut, scope.path+"/orders", subject.token, rename, scope.status)
				request(t, http.MethodPost, scope.path+"/orders/revisions", subject.token, revision("orders", "barred"), scope.status)
			}
			path := visible + "/" + subject.identity
			body := fmt.Sprintf(`{"slug":"%[1]s","name":"New contract","odcs_id":"%[1]s"}`, subject.identity)
			request(t, http.MethodPost, visible, subject.token, body, http.StatusCreated)
			require.Contains(t, request(t, http.MethodPut, path, subject.token, rename, http.StatusOK), "Renamed contract")
			request(t, http.MethodPost, path+"/revisions", subject.token, revision(subject.identity, "v1"), http.StatusCreated)
			request(t, http.MethodPost, path+"/revisions", subject.token, revision(subject.identity, "v1"), http.StatusConflict)
			request(t, http.MethodPut, path, subject.token, archive, http.StatusOK)
			request(t, http.MethodPost, path+"/revisions", subject.token, revision(subject.identity, "v2"), http.StatusConflict)
			stored, err := contracts.GetRevision(t.Context(), "first", "visible", slug.Slug(subject.identity), "v1")
			require.NoError(t, err)
			require.Equal(t, "v1", stored.DocumentVersion)

			identity := "mcp-" + subject.identity
			path = visible + "/" + identity
			body = fmt.Sprintf(`{"slug":"%[1]s","name":"MCP contract","odcs_id":"%[1]s"}`, identity)
			require.Contains(t, writeMCP(subject.token, "create_odcs_contract", "hidden", "", body), "AUTH_FORBIDDEN")
			created := mcpStructuredResult(t, writeMCP(subject.token, "create_odcs_contract", "visible", "", body))
			require.JSONEq(t, request(t, http.MethodGet, path, subject.token, "", http.StatusOK), created)
			updated := mcpStructuredResult(t, writeMCP(subject.token, "update_odcs_contract", "visible", identity, rename))
			require.JSONEq(t, request(t, http.MethodGet, path, subject.token, "", http.StatusOK), updated)
			payload := revision(identity, "v1")
			conflictingKeys := strings.Replace(payload, `"version":"v1"`, `"version":"ignored","version":"v1"`, 1)
			require.Contains(t, writeMCP(subject.token, "create_odcs_revision", "visible", identity, conflictingKeys), "VALIDATION_FAILED")
			created = mcpStructuredResult(t, writeMCP(subject.token, "create_odcs_revision", "visible", identity, payload))
			require.JSONEq(t, request(t, http.MethodGet, path+"/revisions/v1", subject.token, "", http.StatusOK), created)
			require.Contains(t, writeMCP(subject.token, "create_odcs_revision", "visible", identity, payload), "CONFLICT")
			mcpStructuredResult(t, writeMCP(subject.token, "update_odcs_contract", "visible", identity, archive))
			require.Contains(t, writeMCP(subject.token, "create_odcs_revision", "visible", identity, revision(identity, "v2")), "CONFLICT")
		}
		legacyCall := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		for _, fixture := range []struct {
			token, version string
			call           func(string, string, string, int) string
		}{{userToken, "large-modern", call}, {machineToken, "large-legacy", legacyCall}} {
			const documentTemplate = `{"kind":"DataContract","apiVersion":"v3.2.0","id":"orders","version":%q,"schema":[{"name":%q,"id":"order","properties":[]}]}`
			padding := odcs.MaxDocumentBytes - len(fmt.Sprintf(documentTemplate, fixture.version, ""))
			document := fmt.Sprintf(documentTemplate, fixture.version, strings.Repeat("x", padding))
			require.Len(t, document, odcs.MaxDocumentBytes)
			oversized := fmt.Sprintf(`{"slug":%q,"document":{ %s}`, fixture.version, document[1:])
			request(t, http.MethodPost, visible+"/orders/revisions", fixture.token, oversized, http.StatusBadRequest)
			oversizedArgs := `{"path":{"project_slug":"visible","contract_slug":"orders"},"body":` + oversized + `}`
			rejected := fixture.call(fixture.token, "create_odcs_revision", oversizedArgs, http.StatusOK)
			require.Contains(t, rejected, `"isError":true`)
			require.Contains(t, rejected, "VALIDATION_FAILED")
			oversizedBody := fmt.Sprintf(`{"slug":%q,%s"document":%s}`, fixture.version, strings.Repeat(" ", 4096), document)
			request(t, http.MethodPost, visible+"/orders/revisions", fixture.token, oversizedBody, http.StatusBadRequest)
			oversizedArgs = `{"path":{"project_slug":"visible","contract_slug":"orders"},"body":` + oversizedBody + `}`
			rejected = fixture.call(fixture.token, "create_odcs_revision", oversizedArgs, http.StatusOK)
			require.Contains(t, rejected, `"isError":true`)
			require.Contains(t, rejected, "VALIDATION_FAILED")
			body := fmt.Sprintf(`{"slug":%q,"document":%s}`, fixture.version, document)
			args := mcpODCSArguments(t, "visible", "orders", "", body, nil)
			created := mcpStructuredResult(t, fixture.call(fixture.token, "create_odcs_revision", args, http.StatusOK))
			args = mcpODCSArguments(t, "visible", "orders", fixture.version, "", nil)
			retrieved := mcpStructuredResult(t, fixture.call(fixture.token, "get_odcs_revision", args, http.StatusOK))
			require.Equal(t, sha256.Sum256([]byte(created)), sha256.Sum256([]byte(retrieved)))
			var revision api.ODCSRevision
			require.NoError(t, json.Unmarshal([]byte(retrieved), &revision))
			require.Len(t, revision.Document, odcs.MaxDocumentBytes)
			require.Greater(t, len(retrieved), 2*odcs.MaxDocumentBytes)
			metadataArgs := `{"path":{"project_slug":"visible","contract_slug":"orders"},"query":{"limit":1}}`
			require.Contains(t, mcpStructuredResult(t, fixture.call(fixture.token, "list_odcs_revisions", metadataArgs, http.StatusOK)), fixture.version)
			var inspection api.ODCSRevisionInspection
			inspected := mcpStructuredResult(t, fixture.call(fixture.token, "inspect_odcs_revision", args, http.StatusOK))
			require.NoError(t, json.Unmarshal([]byte(inspected), &inspection))
			require.Equal(t, sha256.Sum256(revision.Document), sha256.Sum256(inspection.Revision.Document))
		}

		_, err = db.Exec(t.Context(), `
INSERT INTO authorization_scoped_grants (slug,organization_id,member_id,role_id,scope,target_kind,target_id)
SELECT 'odcs-write-user-contract',10,19,1964,'resource','contracts',id FROM odcs_contracts
WHERE organization_id=10 AND project_id=12 AND slug='orders';`)
		require.NoError(t, err)
		request(t, http.MethodPost, hidden, userToken, create, http.StatusForbidden)
		request(t, http.MethodPost, hidden+"/orders/revisions", userToken, revision("orders", "v2"), http.StatusCreated)
		request(t, http.MethodPut, hidden+"/orders", userToken, rename, http.StatusOK)
		admission.afterWriteCheck = func(ctx context.Context) error {
			_, err := db.Exec(ctx, `DELETE FROM role_permissions rp USING permissions p
WHERE rp.role_id=1964 AND rp.permission_id=p.id AND (p.resource,p.action)=('projects','update')`)
			return err
		}
		require.Contains(t, request(t, http.MethodPut, hidden+"/orders", userToken, archive, http.StatusForbidden), "AUTHORIZATION_REVOKED")
		admission.afterWriteCheck = nil
		stored, err := contracts.GetContract(t.Context(), "first", "hidden", "orders")
		require.NoError(t, err)
		require.Equal(t, "active", stored.Status)
		_, err = db.Exec(t.Context(), `INSERT INTO role_permissions (role_id,permission_id)
SELECT 1964,id FROM permissions WHERE (resource,action)=('projects','update')`)
		require.NoError(t, err)
		mcpWriteChecks := 0
		admission.afterWriteCheck = func(ctx context.Context) error {
			mcpWriteChecks++
			_, err := db.Exec(ctx, `DELETE FROM role_permissions rp USING permissions p
WHERE rp.role_id=1964 AND rp.permission_id=p.id AND (p.resource,p.action)=('projects','update')`)
			return err
		}
		require.Contains(t, writeMCP(userToken, "update_odcs_contract", "hidden", "orders", archive), "AUTH_FORBIDDEN")
		admission.afterWriteCheck = nil
		require.Equal(t, 1, mcpWriteChecks)
		stored, err = contracts.GetContract(t.Context(), "first", "hidden", "orders")
		require.NoError(t, err)
		require.Equal(t, "active", stored.Status)
	})
	t.Run("read-only consent cannot rename before or after refresh", func(t *testing.T) {
		grant := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		rotated, err := tokens.RotateUserRefreshToken(t.Context(), grant.RefreshToken, clientID, resource)
		require.NoError(t, err)
		for _, token := range []string{grant.AccessToken, rotated.AccessToken} {
			request(t, http.MethodGet, first+projectPath, token, "", http.StatusOK)
			request(t, http.MethodPut, first+projectPath, token, `{"name":"Unapproved rename"}`, http.StatusForbidden)
		}
	})
	t.Run("existing user grants retain their scope through refresh", func(t *testing.T) {
		olderGrant := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite)
		changed, err := db.Exec(t.Context(), `UPDATE mcp_oauth_grants g SET operation_scope_keys =
ARRAY(SELECT k FROM unnest(g.operation_scope_keys) k WHERE k LIKE 'getProject:%') || ARRAY['updateProject:old-mapping']
FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, oauthflow.HashState(olderGrant.AccessToken))
		require.NoError(t, err)
		require.EqualValues(t, 1, changed.RowsAffected())
		rotated, err := tokens.RotateUserRefreshToken(t.Context(), olderGrant.RefreshToken, clientID, resource)
		require.NoError(t, err)
		for _, token := range []string{olderGrant.AccessToken, rotated.AccessToken} {
			request(t, http.MethodGet, first+projectPath, token, "", http.StatusOK)
			request(t, http.MethodGet, first, token, "", http.StatusForbidden)
			request(t, http.MethodPut, first+projectPath, token, `{"name":"Unapproved rename"}`, http.StatusForbidden)
		}
	})
	t.Run("new and refreshed machine tokens inherit the registered scope", func(t *testing.T) {
		olderRegistration, err := tokens.RegisterMachineClient(t.Context(), "first", "worker")
		require.NoError(t, err)
		changed, err := db.Exec(t.Context(), `UPDATE mcp_oauth_machine_clients SET operation_scope_keys =
ARRAY(SELECT k FROM unnest(operation_scope_keys) k WHERE k LIKE 'getProject:%') WHERE client_id=$1`, olderRegistration.ClientID)
		require.NoError(t, err)
		require.EqualValues(t, 1, changed.RowsAffected())
		firstPair, err := tokens.IssueMachineTokens(t.Context(), olderRegistration.MachineClientCredentials, resource)
		require.NoError(t, err)
		rotated, err := tokens.RotateMachineRefreshToken(t.Context(), olderRegistration.MachineClientCredentials, firstPair.RefreshToken, resource)
		require.NoError(t, err)
		newPair, err := tokens.IssueMachineTokens(t.Context(), olderRegistration.MachineClientCredentials, resource)
		require.NoError(t, err)
		for _, token := range []string{firstPair.AccessToken, rotated.AccessToken, newPair.AccessToken} {
			request(t, http.MethodGet, first+projectPath, token, "", http.StatusOK)
			request(t, http.MethodPut, first+projectPath, token, `{"name":"Unapproved rename"}`, http.StatusForbidden)
		}
	})
	_, err = db.Exec(t.Context(), `INSERT INTO role_permissions (role_id,permission_id) SELECT 13,id FROM permissions WHERE resource='projects' AND action='read'`)
	require.NoError(t, err)
	for _, token := range []string{userToken, machineToken} {
		list := request(t, http.MethodGet, first+"/projects", token, "", http.StatusOK)
		require.Contains(t, list, "Visible first")
		require.Contains(t, list, "Hidden first")
		require.NotContains(t, list, "Visible second")
	}
	_, err = db.Exec(t.Context(), `DELETE FROM role_permissions rp USING permissions p WHERE rp.role_id=13 AND rp.permission_id=p.id AND p.resource='projects' AND p.action='read'`)
	require.NoError(t, err)
	restClients := len(audit.clients)
	require.Contains(t, request(t, http.MethodPut, first+projectPath, userToken, `{"name":"Renamed by user"}`, http.StatusOK), "Renamed by user")
	require.Contains(t, request(t, http.MethodPut, first+projectPath, machineToken, `{"name":"Renamed by machine"}`, http.StatusOK), "Renamed by machine")
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors)

	_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE organization_id=10 AND api_key_id=15`)
	require.NoError(t, err)
	request(t, http.MethodGet, first+projectPath, machineToken, "", http.StatusForbidden)

	admission.afterWriteCheck = func(ctx context.Context) error {
		return tokens.RevokeUserToken(postgres.WithoutTransactionChecks(ctx), userToken, clientID, resource)
	}
	require.Contains(t, request(t, http.MethodPut, first+projectPath, userToken, `{"name":"Must remain unchanged"}`, http.StatusForbidden), "MCP_DELEGATION_CHANGED")
	request(t, http.MethodGet, first+projectPath, userToken, "", http.StatusUnauthorized)
	changedScope := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite)
	admission.afterWriteCheck = func(ctx context.Context) error {
		_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants g SET operation_scope_keys='{}'
FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, oauthflow.HashState(changedScope.AccessToken))
		return err
	}
	require.Contains(t, request(t, http.MethodPut, first+projectPath, changedScope.AccessToken, `{"name":"Must remain unchanged"}`, http.StatusForbidden), "MCP_DELEGATION_CHANGED")
	var projectName string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT name FROM projects WHERE id=11`).Scan(&projectName))
	require.Equal(t, "Renamed by machine", projectName)
	require.Equal(t, []string{"", ""}, audit.clients[restClients:])
	require.Len(t, audit.actors, 2)
	admission.afterWriteCheck = nil

	t.Run("catalog writes require change consent and organization authority", func(t *testing.T) {
		exec := func(sql string) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql)
			require.NoError(t, err)
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (57,10,'Catalog writer','catalog-writer');
INSERT INTO permissions (resource,action) VALUES ('projects','create'),('environments','create'),('organizations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 57,id FROM permissions WHERE (resource,action) IN (('projects','create'),('environments','create'),('organizations','update'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,57,'project','projects',11),(10,NULL,15,57,'project','projects',11);
`)
		t.Cleanup(func() {
			admission.afterWriteCheck = nil
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=57`)
			require.NoError(t, err)
		})
		writeUser := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		mcpCall := newMCPFixtureCall(t, server, tokens)
		const createTool, updateTool = "create_project", "update_project"
		const createArgs = `{"body":{"name":"Unapproved project"}}`
		const updateArgs = `{"path":{"project_slug":"visible"},"body":{"name":"Unapproved project"}}`
		const retentionPath = "/retention"
		const retentionPolicy = `{"query_execution_retention_days":26,"replay_checkpoint_retention_days":27,"run_history_retention_days":28,"event_log_retention_days":29}`
		for _, token := range []string{writeUser, machineToken} {
			request(t, http.MethodPut, first, token, `{"name":"Unapproved name"}`, http.StatusForbidden)
			request(t, http.MethodPost, first+"/projects", token, `{"name":"Unapproved project"}`, http.StatusForbidden)
			request(t, http.MethodPost, first+"/environments", token, `{"name":"Unapproved environment","color":"blue"}`, http.StatusForbidden)
			request(t, http.MethodPut, first+retentionPath, token, retentionPolicy, http.StatusForbidden)
			require.Contains(t, mcpCall(token, createTool, createArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, mcpCall(token, updateTool, strings.Replace(updateArgs, "visible", "hidden", 1), http.StatusOK), "AUTH_FORBIDDEN")
		}
		require.Len(t, audit.actors, 2)
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,57,'organization','organizations',10),(10,NULL,15,57,'organization','organizations',10);
`)
		request(t, http.MethodPut, first, readOnly, `{"name":"Unapproved name"}`, http.StatusForbidden)
		request(t, http.MethodPost, first+"/projects", readOnly, `{"name":"Unapproved project"}`, http.StatusForbidden)
		request(t, http.MethodPost, first+"/environments", readOnly, `{"name":"Unapproved environment","color":"blue"}`, http.StatusForbidden)
		require.Contains(t, mcpCall(readOnly, createTool, createArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, mcpCall(readOnly, updateTool, updateArgs, http.StatusOK), "AUTH_FORBIDDEN")
		for _, subject := range []struct{ token, project, environment string }{
			{writeUser, "created-by-user", "dev"}, {machineToken, "created-by-machine", "sandbox"},
		} {
			name := fmt.Sprintf(`{"name":%q}`, subject.project)
			environment := fmt.Sprintf(`{"slug":%q,"name":%q,"color":"blue"}`, subject.environment, subject.environment)
			request(t, http.MethodPut, second, subject.token, name, http.StatusUnauthorized)
			request(t, http.MethodPost, second+"/environments", subject.token, environment, http.StatusUnauthorized)
			request(t, http.MethodPost, second+"/projects", subject.token, name, http.StatusUnauthorized)
			request(t, http.MethodPut, first, subject.token, name, http.StatusNoContent)
			require.Contains(t, request(t, http.MethodGet, first, subject.token, "", http.StatusOK), subject.project)
			request(t, http.MethodPost, first+"/environments", subject.token, environment, http.StatusCreated)
			require.Contains(t, request(t, http.MethodPost, first+"/projects", subject.token, name, http.StatusCreated), subject.project)
		}
		var defaultCount int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM project_environments pe
JOIN projects p ON p.id=pe.project_id JOIN environments e ON e.id=pe.environment_id
WHERE pe.organization_id=10 AND pe.is_default AND p.slug IN ('created-by-user','created-by-machine') AND e.slug='dev'`).Scan(&defaultCount))
		require.Equal(t, 2, defaultCount)
		require.Equal(t, []model.EventActor{
			model.UserEventActor("member"), model.UserEventActor("member"), model.UserEventActor("member"),
			model.APIKeyEventActor("worker"), model.APIKeyEventActor("worker"), model.APIKeyEventActor("worker"),
		}, audit.actors[2:])
		request(t, http.MethodPut, first+retentionPath, readOnly, retentionPolicy, http.StatusForbidden)
		for _, subject := range []struct {
			token string
			actor model.EventActor
		}{
			{writeUser, model.UserEventActor("member")},
			{machineToken, model.APIKeyEventActor("worker")},
		} {
			priorAuditCount := len(audit.actors)
			request(t, http.MethodPut, second+retentionPath, subject.token, retentionPolicy, http.StatusUnauthorized)
			request(t, http.MethodPut, first+retentionPath, subject.token, strings.Replace(retentionPolicy, ":26", ":0", 1), http.StatusBadRequest)
			require.Len(t, audit.actors, priorAuditCount)
			updated := request(t, http.MethodPut, first+retentionPath, subject.token, retentionPolicy, http.StatusOK)
			require.JSONEq(t, retentionPolicy, updated)
			require.Equal(t, []model.EventActor{subject.actor}, audit.actors[priorAuditCount:])
		}
		require.Contains(t, mcpCall(readOnly, "update_organization", `{"body":{"name":"Denied MCP write"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		for _, subject := range []struct {
			token, name string
			actor       model.EventActor
		}{{writeUser, "MCP user rename", model.UserEventActor("member")}, {machineToken, "MCP machine rename", model.APIKeyEventActor("worker")}} {
			before := len(audit.actors)
			body := fmt.Sprintf(`{"body":{"name":%q}}`, subject.name)
			require.Contains(t, mcpCall(subject.token, "update_organization", body, http.StatusOK), `"structuredContent":{}`)
			require.Contains(t, mcpCall(subject.token, "get_organization", `{}`, http.StatusOK), subject.name)
			require.Equal(t, []model.EventActor{subject.actor}, audit.actors[before:])
		}
		exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 57,id FROM permissions WHERE (resource,action)=('projects','read')`)
		exec(`INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,14,'resource','projects',11)`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants
WHERE organization_id=10 AND api_key_id=15 AND role_id=14 AND target_kind='projects' AND target_id=11`)
			require.NoError(t, err)
		})
		for _, subject := range []struct {
			token, slug string
			actor       model.EventActor
		}{{writeUser, "mcp-user-project", model.UserEventActor("member")}, {machineToken, "mcp-machine-project", model.APIKeyEventActor("worker")}} {
			before := len(audit.actors)
			beforeClients := len(audit.clients)
			create := fmt.Sprintf(`{"body":{"name":%q,"slug":%q}}`, subject.slug, subject.slug)
			created := mcpStructuredResult(t, mcpCall(subject.token, createTool, create, http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, first+"/projects/"+subject.slug, subject.token, "", http.StatusOK), created)
			updated := mcpStructuredResult(t, mcpCall(subject.token, updateTool, strings.Replace(updateArgs, "Unapproved project", subject.slug+"-rename", 1), http.StatusOK))
			require.JSONEq(t, request(t, http.MethodGet, first+projectPath, subject.token, "", http.StatusOK), updated)
			require.Equal(t, []model.EventActor{subject.actor, subject.actor}, audit.actors[before:])
			id := clientID
			if subject.token == machineToken {
				id = machine.ClientID
			}
			fingerprint := oauthflow.HashState(id)[:24]
			require.Equal(t, []string{fingerprint, fingerprint}, audit.clients[beforeClients:])
		}
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM project_environments pe
JOIN projects p ON p.id=pe.project_id JOIN environments e ON e.id=pe.environment_id
WHERE pe.organization_id=10 AND pe.is_default AND p.slug IN ('mcp-user-project','mcp-machine-project') AND e.slug='dev'`).Scan(&defaultCount))
		require.Equal(t, 2, defaultCount)
		require.Contains(t, mcpCall(writeUser, createTool, `{"body":{"name":"Rejected","pipeline_backend_data_source_slug":"legacy"}}`, http.StatusOK), "VALIDATION_FAILED")
		mcpRevocation := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		admission.afterWriteCheck = func(ctx context.Context) error {
			return tokens.RevokeUserToken(postgres.WithoutTransactionChecks(ctx), mcpRevocation, clientID, resource)
		}
		require.Contains(t, mcpCall(mcpRevocation, "update_organization", `{"body":{"name":"Revoked before write"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		admission.afterWriteCheck = nil
		mcpCall(mcpRevocation, "get_organization", `{}`, http.StatusUnauthorized)
		require.Contains(t, mcpCall(machineToken, "get_organization", `{}`, http.StatusOK), "MCP machine rename")
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=57`)
		request(t, http.MethodPut, first+retentionPath, writeUser, strings.Replace(retentionPolicy, ":26", ":25", 1), http.StatusForbidden)
		require.JSONEq(t, retentionPolicy, request(t, http.MethodGet, first+retentionPath, readOnly, "", http.StatusOK))
	})

	t.Run("non-secret runtime settings preserve protected confirmations and resource identity", func(t *testing.T) {
		const (
			value        = "/environments/config-qa/runtime-variables/REGION"
			definition   = "/runtime-variable-definitions/REGION"
			change       = `{"value_type":"text","value":"scoped-value","protected_environment_confirmation":"config-qa"}`
			defaultValue = `{"value_type":"text","required":false,"default_value":"default-region","protected_environment_confirmations":["config-qa"]}`
		)
		exec := func(t *testing.T, sql string) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql)
			require.NoError(t, err)
		}
		exec(t, `
INSERT INTO environments (id,organization_id,slug,name,protected) VALUES
    (94,10,'config-qa','Config QA',true),(95,20,'config-qa','Foreign QA',true);
INSERT INTO environment_runtime_variables (id,organization_id,environment_id,key,value_type,value_text) VALUES
    (94,10,94,'REGION','text','previous'),(95,20,95,'REGION','text','foreign');
INSERT INTO roles (id,organization_id,name,slug) VALUES (94,10,'Runtime writer','runtime-writer');
INSERT INTO permissions (resource,action) VALUES ('environments','read'),('environments','update'),('environments','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 94,id FROM permissions WHERE resource='environments' AND action IN ('read','update','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,94,'resource','environment_runtime_variables',94),(10,NULL,15,94,'resource','environment_runtime_variables',94);
`)
		writeUser := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		readUser := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		if !t.Run("environment metadata changes preserve the protection setting", func(t *testing.T) {
			const catalog = "/environments/config-qa"
			const keep = `{"name":"Config QA","color":"blue","protected":true,"protected_environment_confirmation":"config-qa"}`
			const noConfirmation = `{"name":"Config QA","color":"blue","protected":true}`
			const removeProtection = `{"name":"Config QA","color":"blue","protected":false,"protected_environment_confirmation":"config-qa"}`
			for _, token := range []string{writeUser, machineToken} {
				request(t, http.MethodPut, first+catalog, token, keep, http.StatusForbidden)
				request(t, http.MethodDelete, first+catalog+"?protected_environment_confirmation=config-qa", token, "", http.StatusForbidden)
			}
			exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,94,'resource','environments',94),(10,NULL,15,94,'resource','environments',94);
`)
			request(t, http.MethodPut, first+catalog, readUser, keep, http.StatusForbidden)
			for _, token := range []string{writeUser, machineToken} {
				request(t, http.MethodPut, second+catalog, token, keep, http.StatusUnauthorized)
				request(t, http.MethodPut, first+"/environments/sandbox", token, keep, http.StatusForbidden)
				require.Contains(t, request(t, http.MethodPut, first+catalog, token, removeProtection, http.StatusForbidden), "ENVIRONMENT_PROTECTION_CHANGE_FORBIDDEN")
				require.Contains(t, request(t, http.MethodPut, first+catalog, token, noConfirmation, http.StatusBadRequest), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
			}
			updated := request(t, http.MethodPut, first+catalog, writeUser, strings.Replace(keep, "Config QA", "User configured QA", 1), http.StatusOK)
			require.Contains(t, updated, "User configured QA")
			updated = request(t, http.MethodPut, first+catalog, machineToken, keep, http.StatusOK)
			require.Contains(t, updated, `"protected":true`)
			require.Contains(t, request(t, http.MethodPut, first+catalog, nativeKey, removeProtection, http.StatusOK), `"protected":false`)
			require.Contains(t, request(t, http.MethodPut, first+catalog, nativeKey, keep, http.StatusOK), `"protected":true`)
			exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=94 AND target_kind='environments'`)
			request(t, http.MethodPut, first+catalog, machineToken, keep, http.StatusForbidden)
		}) {
			return
		}
		request(t, http.MethodPut, first+value, readUser, change, http.StatusForbidden)
		for _, token := range []string{writeUser, machineToken} {
			request(t, http.MethodPut, second+value, token, change, http.StatusUnauthorized)
			denied := request(t, http.MethodPut, first+value, token, `{"value_type":"text","value":"unconfirmed"}`, http.StatusBadRequest)
			require.Contains(t, denied, "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
			require.Contains(t, request(t, http.MethodPut, first+value, token, change, http.StatusOK), "scoped-value")
			request(t, http.MethodPut, first+definition, token, defaultValue, http.StatusForbidden)
		}
		request(t, http.MethodDelete, first+value, writeUser, "", http.StatusBadRequest)
		request(t, http.MethodDelete, first+value+"?protected_environment_confirmation=config-qa", writeUser, "", http.StatusNoContent)
		request(t, http.MethodPut, first+value, machineToken, change, http.StatusForbidden)
		exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,NULL,15,94,'environment','environments',94);
`)
		request(t, http.MethodPut, first+value, machineToken, change, http.StatusOK)
		request(t, http.MethodGet, first+value, readUser, "", http.StatusForbidden)
		request(t, http.MethodPut, first+definition, machineToken, defaultValue, http.StatusForbidden)
		exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,94,'organization','organizations',10),(10,NULL,15,94,'organization','organizations',10);
`)
		request(t, http.MethodPut, first+definition, readUser, defaultValue, http.StatusForbidden)
		request(t, http.MethodPut, first+definition, writeUser, `{"value_type":"text","required":true}`, http.StatusBadRequest)
		require.Contains(t, request(t, http.MethodPut, first+definition, machineToken, defaultValue, http.StatusOK), "default-region")
		request(t, http.MethodDelete, first+definition+"?protected_environment_confirmations=config-qa", writeUser, "", http.StatusNoContent)
		exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=94`)

		t.Run("project environment changes use the project and association separately", func(t *testing.T) {
			const catalog = projectPath + "/environments"
			const association = catalog + "/config-qa"
			const confirmation = "?protected_environment_confirmation=config-qa"
			const enable = `{"is_default":true,"protected_environment_confirmation":"config-qa"}`
			exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,94,'environment','environments',94),(10,NULL,15,94,'environment','environments',94);
`)
			for _, token := range []string{writeUser, machineToken} {
				request(t, http.MethodPut, first+association, token, enable, http.StatusForbidden)
			}
			exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,94,'project','projects',11),(10,NULL,15,94,'project','projects',11);
`)
			request(t, http.MethodPut, first+association, readUser, enable, http.StatusForbidden)
			for _, token := range []string{writeUser, machineToken} {
				request(t, http.MethodPut, second+association, token, enable, http.StatusUnauthorized)
				request(t, http.MethodPut, first+"/projects/hidden/environments/config-qa", token, enable, http.StatusForbidden)
				request(t, http.MethodPut, first+association, token, `{}`, http.StatusBadRequest)
				body := request(t, http.MethodPut, first+association, token, enable, http.StatusOK)
				require.Contains(t, body, `"is_default":true`)
				request(t, http.MethodDelete, first+association, token, "", http.StatusBadRequest)
				request(t, http.MethodDelete, first+association+confirmation, token, "", http.StatusNoContent)
				require.NotContains(t, request(t, http.MethodGet, first+catalog, readUser, "", http.StatusOK), "Config QA")
			}
			exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=94`)
		})
	})

	t.Run("legacy managed Git source authority", func(t *testing.T) {
		grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
		require.NoError(t, err)
		user := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite)
		checkLegacyManagedGitSources(t, db, sourceStack, dataSources, &nativeConnectorExecutor, request, nativeKey, user.AccessToken, grant.AccessToken)
	})
	t.Run("isolated delegated Git branch listing", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"git", "github", "gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
		require.NoError(t, err)
		checkDelegatedGitBranchListing(t, db, sourceStack, &delegatedBranchExecutor, request,
			issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken, grant.AccessToken,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("isolated GitLab file provider authority", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"github", "gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		checkDelegatedGitLabFileReads(t, db, sourceStack, providerFixtures, schemaJobs, queryService, &delegatedQueryExecutor, pipelineService, &queuedConnectorExecutor,
			&delegatedBranchExecutor, newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"),
			projectService, pipelineStore, webhookService, webhookCipher, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("queued GitHub draft proposal", func(t *testing.T) {
		lifecycle, err := pipelinesvc.NewProposalLifecycle(txm, pipelineStore, pipelineService, creations)
		require.NoError(t, err)
		checkQueuedDraftProposal(t, db, lifecycle, request, issueUserToken, machineToken, func(t *testing.T, refresh string) string {
			rotated, err := tokens.RotateUserRefreshToken(t.Context(), refresh, clientID, resource)
			require.NoError(t, err)
			return rotated.AccessToken
		}, func(t *testing.T) {
			_, err := pipelineService.PublishDraft(t.Context(), "first", "visible", "queued-proposal", "member", model.UserEventActor("member"), nil, false)
			require.NoError(t, err)
		}, server, tokens)
	})
	t.Run("queued schema refresh", func(t *testing.T) {
		grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
		require.NoError(t, err)
		checkQueuedSchemaRefresh(t, db, dataSources, request, issueUserToken, grant.AccessToken, &schemaIntrospection, server, tokens)
	})
	t.Run("isolated schema provider authority", func(t *testing.T) {
		checkDelegatedSchemaProviderCalls(t, db, sourceStack, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated saved query provider authority", func(t *testing.T) {
		checkDelegatedSavedQueryProvider(t, db, sourceStack, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated MySQL provider authority", func(t *testing.T) {
		checkDelegatedMySQLProvider(t, db, sourceStack, schemaJobs, queryService, &delegatedQueryExecutor, &queuedConnectorExecutor,
			pipelineService, webhookService, webhookCipher, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated PostgreSQL saved query authority", func(t *testing.T) {
		checkDelegatedPostgresSavedQuery(t, db, sourceStack, queryService, &delegatedQueryExecutor, &queuedConnectorExecutor,
			pipelineService, webhookService, webhookCipher, request, server, tokens, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated HubSpot provider authority", func(t *testing.T) {
		checkDelegatedHubSpotProvider(t, db, sourceStack, providerFixtures, schemaJobs, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		}, server, newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"), issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken)
	})
	t.Run("explicit Google grant refresh retains the verified owner and scopes", func(t *testing.T) {
		for _, kind := range []model.DataSourceType{model.DataSourceTypeGoogleWorkspace, model.DataSourceTypeBigQuery} {
			t.Run(kind.String(), func(t *testing.T) {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				checkDelegatedGoogleGrantRefresh(t, db, sourceStack.Credentials, providerFixtures, server, tokens,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken, grant.AccessToken, request, kind)
			})
		}
	})

	t.Run("explicit Stripe grant refresh binds the saved account and mode", func(t *testing.T) {
		for _, mode := range []string{"test", "live"} {
			t.Run(mode, func(t *testing.T) {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				checkDelegatedStripeGrantRefresh(t, db, sourceStack.Credentials, providerFixtures, server, tokens,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken, grant.AccessToken, request, mode)
			})
		}
	})

	t.Run("explicit HTTP OAuth grant refresh pins the saved app and scopes", func(t *testing.T) {
		for _, grantType := range []string{"authorization_code", "client_credentials"} {
			t.Run(grantType, func(t *testing.T) {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				checkDelegatedHTTPOAuthGrantRefresh(t, db, sourceStack.Credentials, server, tokens,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken,
					issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken, grant.AccessToken, request, grantType)
			})
		}
	})

	t.Run("Workspace file tools reuse REST authority at every provider request", func(t *testing.T) {
		checkWorkspaceDiscovery(t, db, sourceStack, providerFixtures, schemaJobs, server, tokens, resource, nativeKey, issueBrowserToken, request)
	})
	t.Run("isolated Workspace schema authority", func(t *testing.T) {
		checkDelegatedWorkspaceSchema(t, db, sourceStack, providerFixtures, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated Workspace saved query authority", func(t *testing.T) {
		checkDelegatedWorkspaceSavedQueries(t, db, sourceStack, providerFixtures, schemaJobs, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated Workspace worksheet sink authority", func(t *testing.T) {
		checkQueuedWorksheet(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated Workspace buffered Drive sink authority", func(t *testing.T) {
		checkQueuedDriveBuffered(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated Workspace streamed Drive sink authority", func(t *testing.T) {
		checkQueuedDriveStream(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated Workspace native sink authority", func(t *testing.T) {
		checkQueuedWorkspaceNative(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated BigQuery grant transition", func(t *testing.T) {
		checkBigQueryGrantTransition(t, db, sourceStack, providerFixtures, schemaJobs)
	})
	t.Run("isolated BigQuery schema authority", func(t *testing.T) {
		checkDelegatedBigQuerySchema(t, db, sourceStack, providerFixtures, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated MongoDB schema authority", func(t *testing.T) {
		checkDelegatedMongoDBSchema(t, db, sourceStack, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated Snowflake schema authority", func(t *testing.T) {
		t.Setenv("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
		checkDelegatedSnowflakeSchema(t, db, sourceStack, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated MongoDB saved query authority", func(t *testing.T) {
		checkDelegatedMongoDBSavedQueries(t, db, sourceStack, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated MongoDB mutation authority", func(t *testing.T) {
		checkQueuedMongoMutation(t, db, sourceStack, pipelineService, webhookService, webhookCipher, &queuedConnectorExecutor,
			request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated MongoDB queued read authority", func(t *testing.T) {
		checkQueuedMongoRead(t, db, sourceStack, pipelineService, webhookService, webhookCipher, &queuedConnectorExecutor,
			request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated Snowflake saved query authority", func(t *testing.T) {
		t.Setenv("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
		checkDelegatedSnowflakeSavedQueries(t, db, sourceStack, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated Snowflake queued read authority", func(t *testing.T) {
		t.Setenv("SNOWFLAKE_DISABLE_PLATFORM_DETECTION", "true")
		checkQueuedSnowflakeRead(t, db, sourceStack, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated BigQuery saved query authority", func(t *testing.T) {
		checkDelegatedBigQuerySavedQueries(t, db, sourceStack, providerFixtures, schemaJobs, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated BigQuery append authority", func(t *testing.T) {
		checkQueuedBigQueryAppend(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated BigQuery queued read authority", func(t *testing.T) {
		checkQueuedBigQueryRead(t, db, sourceStack, providerFixtures, schemaJobs, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("Stripe schema projection authority", func(t *testing.T) {
		checkDelegatedStripeSchema(t, db, sourceStack, providerFixtures, schemaJobs, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated Stripe saved query authority", func(t *testing.T) {
		checkDelegatedStripeSavedQuery(t, db, sourceStack, providerFixtures, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated S3 streamed transfer authority", func(t *testing.T) {
		checkQueuedS3Stream(t, db, sourceStack, pipelineService, webhookService, webhookCipher,
			&queuedConnectorExecutor, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated S3 provider authority", func(t *testing.T) {
		checkDelegatedS3Provider(t, db, sourceStack, schemaJobs, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	t.Run("isolated FTP provider authority", func(t *testing.T) {
		checkDelegatedFTPProvider(t, db, sourceStack, schemaJobs, queryService, &delegatedQueryExecutor, request, func(t *testing.T, machineActor bool) string {
			if machineActor {
				grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
				require.NoError(t, err)
				return grant.AccessToken
			}
			return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		})
	})
	for _, ftpMode := range []struct {
		name      string
		streaming bool
	}{{"isolated FTP sink authority", false}, {"isolated FTP stream authority", true}} {
		t.Run(ftpMode.name, func(t *testing.T) {
			checkQueuedFTPSink(t, db, sourceStack, ftpMode.streaming, pipelineService, webhookService, webhookCipher, &queuedConnectorExecutor,
				request, func(t *testing.T, machineActor bool) string {
					if machineActor {
						grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
						require.NoError(t, err)
						return grant.AccessToken
					}
					return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
				})
		})
	}
	t.Run("isolated Git HTTPS provider authority", func(t *testing.T) {
		checkDelegatedGitProvider(t, db, sourceStack, schemaJobs, queryService, &delegatedQueryExecutor, &queuedConnectorExecutor,
			pipelineService, webhookService, webhookCipher, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated Git SSH provider authority", func(t *testing.T) {
		checkDelegatedGitSSHProvider(t, db, sourceStack, schemaJobs, queryService, &delegatedQueryExecutor, &queuedConnectorExecutor,
			pipelineService, webhookService, webhookCipher, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("isolated GitHub file provider authority", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"github", "gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(registry)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		checkDelegatedGitHubFileReads(t, db, sourceStack, githubApps, githubReadProvider, schemaJobs, queryService, &delegatedQueryExecutor, pipelineService, &queuedConnectorExecutor,
			&delegatedBranchExecutor, newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"),
			projectService, pipelineStore, webhookService, webhookCipher, request, func(t *testing.T, machineActor bool) string {
				if machineActor {
					grant, err := tokens.IssueMachineTokens(t.Context(), machine.MachineClientCredentials, resource)
					require.NoError(t, err)
					return grant.AccessToken
				}
				return issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			})
	})
	t.Run("reviews and deploys a compiled S3 scope", func(t *testing.T) {
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkReviewedResourceScope(t, db, &beforeResolve, policy, pipelineService, writer, machineToken, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("reviews and deploys a qualified FTP artifact", func(t *testing.T) {
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkReviewedArtifactDeployment(t, db, writer, machineToken, nativeKey, request,
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"))
	})
	t.Run("checkpoint bootstrap checks production source resolution", func(t *testing.T) {
		// Use principals that cannot inherit organization-wide reads from earlier fixtures.
		_, err := db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (8204,10,'Checkpoint fixture role','checkpoint-fixture-role');
INSERT INTO users (id,slug,email,role,verified_at) VALUES (8204,'checkpoint-member','checkpoint-member@example.test','user',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (8204,10,8204,8204);
INSERT INTO api_keys (id,organization_id,slug,name,token_hash,token_prefix,role_id)
VALUES (8204,10,'checkpoint-worker','Checkpoint worker','synthetic-checkpoint-worker','synthetic',8204);
`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE member_id=8204 OR api_key_id=8204;
DELETE FROM api_keys WHERE id=8204;
DELETE FROM users WHERE id=8204;
DELETE FROM roles WHERE id BETWEEN 8201 AND 8204;
`)
			require.NoError(t, err)
		})
		readOnly := issueBrowserToken(t, "checkpoint-member", "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueBrowserToken(t, "checkpoint-member", "first", mcpauthsvc.ConsentReadWrite).AccessToken
		registration, err := tokens.RegisterMachineClient(t.Context(), "first", "checkpoint-worker")
		require.NoError(t, err)
		machine, err := tokens.IssueMachineTokens(t.Context(), registration.MachineClientCredentials, resource)
		require.NoError(t, err)
		checkCheckpointBootstrap(t, db, dataSources, server, tokens, writer, machine.AccessToken, readOnly, request, &afterResolve)
	})
	t.Run("Proof disablement requires source and organization pipeline updates", func(t *testing.T) {
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		writer := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		checkProofDisablement(t, db, server, tokens, audit, writer, machineToken, readOnly, request)
	})
	t.Run("queued manual pipeline run", func(t *testing.T) {
		checkQueuedManualRun(t, db, pipelineService, dataSources, request, issueUserToken, &executePipelineQuery, server, tokens, machineToken)
	})
	t.Run("isolated manual connector provider calls", func(t *testing.T) {
		checkIsolatedManualConnectorCalls(t, db, pipelineService, bindingService, sourceStack, request, issueUserToken, machineToken, &queuedConnectorExecutor)
	})
	t.Run("queued webhook replay", func(t *testing.T) {
		scheduler := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineService, scheduleJobs, nil)
		checkQueuedWebhookReplay(t, db, webhookService, webhookExecutor, webhookCipher, scheduler, dataSources, sourceStack, request, issueUserToken, machineToken, &executePipelineQuery, &queuedConnectorExecutor, server, tokens, admission)
	})
	t.Run("isolated pipeline sinks", func(t *testing.T) {
		checkIsolatedPipelineSinks(t, db, pipelineService, sourceStack, dataSources, providerFixtures, request, issueUserToken, &queuedConnectorExecutor, &executePipelineQuery)
	})
	t.Run("queued alert destination tests", func(t *testing.T) {
		checkQueuedAlertTests(t, db, notificationService, slackTest, request, issueUserToken, machineToken, server, tokens)
	})
	t.Run("invitations require native authority and remote cleanup requires project deletion authority", func(t *testing.T) {
		token := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		for _, path := range []string{
			"/member-invitations",
			"/member-invitations/fixture/resend",
		} {
			request(t, http.MethodPost, first+path, token, "{}", http.StatusForbidden)
		}
		request(t, http.MethodDelete, first+"/projects/visible?cleanup_remote=true", token, "", http.StatusForbidden)
		request(t, http.MethodDelete, first+"/projects/visible?cleanup_remote=true", machineToken, "", http.StatusForbidden)
	})
	t.Run("organization administration reads require current membership and grants", func(t *testing.T) {
		const (
			rolePath       = "/roles/editor"
			archived       = "/roles?include_deleted=true"
			roleArgs       = `{"path":{"role_slug":"editor"}}`
			updatePolicy   = "update_organization_retention_policy"
			retentionValue = `{"query_execution_retention_days":14,"replay_checkpoint_retention_days":15,"run_history_retention_days":16,"event_log_retention_days":17}`
			retentionArgs  = `{"body":` + retentionValue + `}`
		)
		calls := []func(string, string, string, int) string{
			newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28"),
			newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"),
		}
		parity := func(token, name, args, rest string) {
			t.Helper()
			if token != nativeKey {
				for _, call := range calls {
					require.JSONEq(t, rest, mcpStructuredResult(t, call(token, name, args, http.StatusOK)))
				}
			}
		}
		denied := func(token, name, args string) {
			t.Helper()
			if token != nativeKey {
				for _, call := range calls {
					require.Contains(t, call(token, name, args, http.StatusOK), "AUTH_FORBIDDEN")
				}
			}
		}
		exec := func(sql string) {
			t.Helper()
			_, err := db.Exec(t.Context(), sql)
			require.NoError(t, err)
		}
		readOnly := issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			request(t, http.MethodGet, first+"/members", token, "", http.StatusForbidden)
			request(t, http.MethodGet, first+rolePath, token, "", http.StatusForbidden)
			denied(token, "get_role", roleArgs)
			denied(token, "list_role_permission_catalog", "{}")
			policy := request(t, http.MethodGet, first+"/retention", token, "", http.StatusOK)
			require.Contains(t, policy, "query_execution_retention_days")
			parity(token, "get_organization_retention_policy", "{}", policy)
			denied(token, updatePolicy, retentionArgs)
		}
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (58,10,'Archived fixture','archived-fixture'),(59,10,'Administration reader','administration-reader');
UPDATE roles SET deleted_at=now() WHERE id=58;
INSERT INTO permissions (resource,action) VALUES ('roles','read'),('roles','restore'),('members','read'),('organizations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 59,id FROM permissions WHERE (resource,action) IN (('roles','read'),('members','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,59,'resource','roles',14),(10,NULL,15,59,'resource','roles',14);
INSERT INTO organization_retention_runs (organization_id,slug,source_job_id,attempt,status,failure_code,started_at,completed_at) VALUES
    (10,'first-run',78501,1,'failed','maintenance_failed',now(),now()),
    (20,'foreign-run',78502,1,'failed','maintenance_failed',now(),now());
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			role := request(t, http.MethodGet, first+rolePath, token, "", http.StatusOK)
			require.Contains(t, role, "Project editor")
			parity(token, "get_role", roleArgs, role)
			denied(token, "get_role", `{"path":{"role_slug":"visitor"}}`)
			denied(token, "list_role_permission_catalog", "{}")
			for _, path := range []string{"/roles/visitor", "/roles", "/authorization/permission-catalog", "/authorization/grants", "/members"} {
				request(t, http.MethodGet, first+path, token, "", http.StatusForbidden)
			}
		}
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,59,'organization','organizations',10),(10,NULL,15,59,'organization','organizations',10);
`)
		for _, token := range []string{readOnly.AccessToken, machineToken, nativeKey} {
			require.Contains(t, request(t, http.MethodGet, first+"/members", token, "", http.StatusOK), "member@example.test")
			permissions := request(t, http.MethodGet, first+"/authorization/permission-catalog", token, "", http.StatusOK)
			require.Contains(t, permissions, `"permissions"`)
			parity(token, "list_role_permission_catalog", "{}", permissions)
			require.Contains(t, request(t, http.MethodGet, first+"/authorization/grants", token, "", http.StatusOK), `"role_slug":"administration-reader"`)
			require.NotContains(t, request(t, http.MethodGet, first+"/roles", token, "", http.StatusOK), "Archived fixture")
			request(t, http.MethodGet, first+archived, token, "", http.StatusForbidden)
			runs := request(t, http.MethodGet, first+"/retention/runs", token, "", http.StatusOK)
			require.Contains(t, runs, "first-run")
			require.NotContains(t, runs, "foreign-run")
			require.NotContains(t, runs, "78501")
			parity(token, "list_organization_retention_runs", "{}", runs)
		}
		exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 59,id FROM permissions WHERE (resource,action)=('roles','restore')`)
		for _, token := range []string{readOnly.AccessToken, machineToken} {
			require.Contains(t, request(t, http.MethodGet, first+archived, token, "", http.StatusOK), "Archived fixture")
			request(t, http.MethodGet, second+rolePath, token, "", http.StatusUnauthorized)
			request(t, http.MethodGet, second+"/retention/runs", token, "", http.StatusUnauthorized)
			request(t, http.MethodPost, first+"/authorization/grants", token, `{}`, http.StatusForbidden)
			require.Contains(t, request(t, http.MethodGet, first+"/member-invitations", token, "", http.StatusOK), `"invitations":[]`)
		}
		exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 59,id FROM permissions WHERE (resource,action)=('organizations','update')`)
		denied(readOnly.AccessToken, updatePolicy, retentionArgs)
		auditStart := len(audit.actors)
		writeUser := issueUserToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		for index, token := range []string{writeUser, machineToken} {
			value := strings.Replace(retentionValue, ":14,", fmt.Sprintf(":%d,", 14+index), 1)
			wire := strings.Replace(value, ":15,", ":15e0,", 1)
			retention := mcpStructuredResult(t, calls[index](token, updatePolicy, `{"body":`+wire+`}`, http.StatusOK))
			require.JSONEq(t, value, retention)
			require.JSONEq(t, retention, request(t, http.MethodGet, first+"/retention", token, "", http.StatusOK))
		}
		require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors[auditStart:])
		// Earlier connector scenarios can leave personal grants on this membership.
		require.NoError(t, members.NewRepository().DisconnectMemberGrants(t.Context(), db, "first", "member"))
		exec(`
DELETE FROM organization_members WHERE id=19;
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (197,10,18,59);
`)
		request(t, http.MethodGet, first+"/members", readOnly.AccessToken, "", http.StatusUnauthorized)
		for _, call := range calls {
			call(readOnly.AccessToken, "get_role", roleArgs, http.StatusUnauthorized)
		}
		request(t, http.MethodGet, first+"/members", issueUserToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken, "", http.StatusOK)
		request(t, http.MethodGet, first+"/members", machineToken, "", http.StatusOK)
	})
}
