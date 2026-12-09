package datasourcessvc

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	repowif "github.com/Braidplane/braidplane-core/postgres/snowflakewif"
)

// SnowflakeActivationReviewDigest pins the saved connection and its workload identity issuer.
func (ds *DataSource) SnowflakeActivationReviewDigest(org slug.Slug, issuer string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("snowflake-activation:"+ds.WriteModeReviewDigest(org)+":"+issuer)))
}

func checkSnowflakeActivationReview(org slug.Slug, stored *repods.DataSource, digest, issuer string) error {
	if stored.Type != model.DataSourceTypeSnowflake {
		return ErrDataSourceNotFound
	}
	ds, err := toDataSourceFromRepo(stored)
	if err != nil {
		return err
	}
	if ds.IsActive || ds.SnowflakeActivationReviewDigest(org, issuer) != digest {
		return ErrConnectionTestConflict.WithPublicDetail("The saved connection changed. Request a new Snowflake activation review.")
	}
	return nil
}

func (s *service) checkSnowflakeActivationState(ctx context.Context, tx postgres.DBTX, org slug.Slug, ds *repods.DataSource, credentials []byte) error {
	account, enabled, err := s.snowflakeWIFSettings(ds, credentials)
	if err != nil {
		return err
	}
	if !enabled {
		return ErrDataSourceNotFound
	}
	state, err := (repowif.Repository{}).OnboardingState(ctx, tx, org, ds.Slug, s.snowflakeWIFIssuer, account)
	if err != nil {
		return err
	}
	if !(SnowflakeOnboarding{IdentityState: state}).ActivationRequired() {
		return ErrConnectionTestConflict.WithPublicDetail("Provisioning has already been requested. Check the connection's onboarding state.")
	}
	return nil
}

// ActivationRequired reports whether the saved identity needs a provisioning request.
func (onboarding SnowflakeOnboarding) ActivationRequired() bool {
	return onboarding.IdentityState == "disabled" || onboarding.IdentityState == "revoking"
}
