package connector

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var errCaptureFactory = xerror.ExecutionUnavailable().Detail("PostgreSQL capture requires a dedicated authorized runtime")

type (
	captureFactoryKey struct{}
	captureCall       func(context.Context, postgres.Config) (postgres.CaptureResult, error)
	captureRuntime    interface {
		capturePostgres(context.Context, captureCall) (postgres.CaptureResult, error)
	}
)

// A capture lease carries the factory's prepared settings for one call.
// It never opens a SQL pool or accepts a statement.
type captureLease struct {
	cfg       postgres.Config
	plaintext bool
}

func (c *captureLease) Execute(context.Context, json.RawMessage, map[string]types.TypedParam, ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	return nil, errCaptureFactory
}

func (c *captureLease) TestConnection(context.Context) error { return errCaptureFactory }

func (c *captureLease) Close() error {
	*c = captureLease{}
	return nil
}

func (c *captureLease) capturePostgres(ctx context.Context, call captureCall) (postgres.CaptureResult, error) {
	if c.plaintext {
		ctx = transportsecurity.WithPlaintext(ctx)
	}
	return call(ctx, c.cfg)
}

func (c tracingConnector) capturePostgres(ctx context.Context, call captureCall) (postgres.CaptureResult, error) {
	base, ok := c.base.(captureRuntime)
	if !ok || c.dsType != model.DataSourceTypePostgres {
		return postgres.CaptureResult{}, errCaptureFactory
	}
	return traceConnectorOperation(ctx, c, "capture", func(ctx context.Context) (postgres.CaptureResult, error) {
		return base.capturePostgres(ctx, call)
	}, nil)
}

// PreviewPostgresCapture inspects one proposed source without copying rows
// or creating a persistent slot.
func (m *Manager) PreviewPostgresCapture(ctx context.Context, id RuntimeIdentity, config, credentials []byte, setup postgres.CaptureSetup, limits types.ExecutionLimits) (postgres.CaptureSource, error) {
	var source postgres.CaptureSource
	_, err := m.postgresCapture(ctx, id, config, credentials, func(ctx context.Context, cfg postgres.Config) (postgres.CaptureResult, error) {
		observed, err := postgres.PreviewCapture(ctx, cfg, setup, limits)
		source = observed
		return postgres.CaptureResult{}, err
	})
	if err != nil {
		return postgres.CaptureSource{}, err
	}
	return source, nil
}

// StartPostgresCapture requires explicit setup. The owner reservation must
// succeed before the adapter creates the slot.
func (m *Manager) StartPostgresCapture(ctx context.Context, id RuntimeIdentity, config, credentials []byte, setup postgres.CaptureSetup, limits types.ExecutionLimits, reserve func(context.Context, postgres.CaptureSource) error) (postgres.CaptureResult, error) {
	return m.postgresCapture(ctx, id, config, credentials, func(ctx context.Context, cfg postgres.Config) (postgres.CaptureResult, error) {
		return postgres.StartCapture(ctx, cfg, setup, limits, reserve)
	})
}

// ReadPostgresCapture opens fresh replication sessions. The worker supplies
// progress from the enrolled source under the adapter's reader lock.
func (m *Manager) ReadPostgresCapture(ctx context.Context, id RuntimeIdentity, config, credentials []byte, source postgres.CaptureSource, limits types.ExecutionLimits, progress func(context.Context) (uint64, error)) (postgres.CaptureResult, error) {
	return m.postgresCapture(ctx, id, config, credentials, func(ctx context.Context, cfg postgres.Config) (postgres.CaptureResult, error) {
		return postgres.ReadCapture(ctx, cfg, source, limits, progress)
	})
}

func (m *Manager) postgresCapture(ctx context.Context, id RuntimeIdentity, config, credentials []byte, call captureCall) (postgres.CaptureResult, error) {
	if m == nil || id.DataSourceType != model.DataSourceTypePostgres || id.OrganizationSlug == "" || id.DataSourceSlug == "" || id.ConfigVersion == "" || id.CredentialVersion == "" || !providercall.HasCheck(ctx) {
		return postgres.CaptureResult{}, errCaptureFactory
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return postgres.CaptureResult{}, err
	}
	ctx = WithDataSourceIdentity(ctx, id.OrganizationSlug, id.DataSourceSlug)
	factoryCtx := context.WithValue(ctx, captureFactoryKey{}, true)
	conn, release, err := m.acquireDirect(factoryCtx, id.DataSourceType, config, credentials)
	if err != nil {
		return postgres.CaptureResult{}, err
	}
	defer func() { _ = release() }()
	runtime, ok := conn.(captureRuntime)
	if !ok {
		return postgres.CaptureResult{}, errCaptureFactory
	}
	return runtime.capturePostgres(ctx, call)
}
