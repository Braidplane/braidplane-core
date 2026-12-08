package queriessvc_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestQueuedFTPArtifactResolutionRequiresMatchingAuthority(t *testing.T) {
	t.Parallel()
	config := json.RawMessage(`{"host":"ftp.example.test","port":21,"base_path":"/"}`)
	revision := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, config)
	require.NoError(t, err)
	credentials := newFakeCredentialService()
	credentials.defaultRuntime.Version = credentialssvc.RuntimeCredentialVersion("fixture-ftp", revision)
	sources := &fakes.DataSourceService{
		FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
			return &datasourcessvc.DataSource{
				Slug: "artifact-ftp", Type: model.DataSourceTypeFTP, Config: config, IsActive: true,
				Credential: &credentialssvc.CredentialMetadata{
					Slug: "fixture-ftp", Kind: credentialssvc.CredentialKindStaticSecret, Status: credentialssvc.CredentialStatusActive,
					UpdatedAt: revision,
				},
			}, nil
		},
	}
	service, err := queriessvc.NewWithExecutionLimits(&testutil.FakeTransactionManager{}, &testutil.FakeQueryRepository{},
		sources, &snapshotCaptureExecutor{}, credentials, &testutil.FakeClock{}, testExecutionLimits(), eventtest.NewProducer(&fakeQueryEventRecorder{}))
	require.NoError(t, err)
	resolver := service.(interface {
		ResolveFTPArtifactWrite(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error)
		ResolveFTPArtifactRead(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error)
	})
	write := contractplan.OperationContent{Data: json.RawMessage(`{"statement":"{\"operation\":\"write\",\"format\":\"csv\",\"path\":\"orders.csv\"}"}`)}
	read := contractplan.OperationContent{Data: json.RawMessage(`{"statement":"{\"operation\":\"read\",\"format\":\"csv\",\"path\":\"orders.csv\"}"}`)}
	step := deploymentplan.WithStep(deploymentplan.WithDispatch(t.Context(), "acme", []deploymentplan.Target{
		{Step: "artifact", DataSource: "artifact-ftp", ConfigDigest: digest},
	}), "artifact")

	job := authorization.QueuedPublication{JobID: 10, Input: authorization.Input{Operation: "executePipeline"}}
	_, err = resolver.ResolveFTPArtifactWrite(authorization.WithQueuedPublication(step, job), "acme", "artifact-ftp", write)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	standing := authorization.WithStandingCompletionPublication(step, 20, func(context.Context, postgres.DBTX) error { return nil })
	_, err = resolver.ResolveFTPArtifactRead(standing, "acme", "artifact-ftp", read)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Empty(t, credentials.requestedOwners)

	job.FTPArtifactProducer = true
	produced, err := resolver.ResolveFTPArtifactWrite(authorization.WithQueuedPublication(step, job), "acme", "artifact-ftp", write)
	require.NoError(t, err)
	require.NotNil(t, produced.QueuedSource)
	require.EqualValues(t, 10, produced.QueuedSource.JobID)
	claim := authorization.StandingCompletionClaim{Attempt: 1, AttemptedAt: revision}
	consumed, err := resolver.ResolveFTPArtifactRead(authorization.WithStandingCompletionClaim(standing, claim), "acme", "artifact-ftp", read)
	require.NoError(t, err)
	require.NotNil(t, consumed.QueuedSource)
	require.Equal(t, &claim, consumed.QueuedSource.CompletionClaim)
}
