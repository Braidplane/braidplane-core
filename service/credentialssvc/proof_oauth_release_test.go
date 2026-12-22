package credentialssvc

import (
	"context"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/stretchr/testify/require"
)

func TestProofOAuthVersionCheckDoesNotAuthorizeCredentialRelease(t *testing.T) {
	for _, scenario := range []string{"corrupt token set", "audit unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			repo := newCredentialRepo()
			repo.grant = activeRepoGrant(t, time.Now().Add(time.Hour))
			repo.grant.Provider = "bigquery"
			repo.grant.OwnerKind = repocredentials.OwnerKindDataSource
			svc := newTestService(t, repo, nil).(*service)
			request := testutil.ProofEvidenceRequest()
			request.CredentialVersion = RuntimeCredentialVersion(repo.grant.Slug, repo.grant.UpdatedAt)
			grant := testutil.AdmitProofEvidence(t, request)
			attemptedRelease := false
			if scenario == "corrupt token set" {
				repo.grant.EncryptedTokenSet = []byte("{")
			} else {
				svc.audit = credentialAuditStub(func(context.Context, slug.Slug, model.EventActor, eventrecorder.Event) (*model.Event, error) {
					attemptedRelease = true
					return nil, ErrProviderUnavailable
				})
			}
			require.NoError(t, svc.CheckProofCredential(t.Context(), grant))
			got, err := svc.ResolveProofCredential(t.Context(), grant)
			require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
			require.Zero(t, got)
			require.Equal(t, scenario == "audit unavailable", attemptedRelease)
		})
	}
}
