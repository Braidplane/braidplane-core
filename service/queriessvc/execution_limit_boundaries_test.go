package queriessvc_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestExecutionLimitConfigurationBoundaries(t *testing.T) {
	t.Parallel()
	type limits = queriessvc.ExecutionLimits
	for _, tc := range []struct {
		setting string
		change  func(*limits)
	}{
		{"execution_limits.stream_max_rows", func(l *limits) { l.StreamMaxRows = -1 }},
		{"query timeout", func(l *limits) { l.QueryTimeout = 0 }},
		{"connector timeout", func(l *limits) { l.ConnectorTimeout = 0 }},
		{"max result rows", func(l *limits) { l.MaxResultRows = 0 }},
		{"max response bytes", func(l *limits) { l.MaxResponseBytes = 0 }},
		{"execution_limits.max_file_bytes", func(l *limits) { l.MaxFileBytes = filestream.MaxRetainedBytes + 1 }},
		{"connector concurrency per data source", func(l *limits) { l.ConnectorConcurrencyPerDataSource = 0 }},
		{"connector concurrency queue timeout", func(l *limits) { l.ConnectorConcurrencyQueueTimeout = -1 }},
		{"connector concurrency max queued per data source", func(l *limits) { l.ConnectorConcurrencyMaxQueued = -1 }},
		{"http timeout", func(l *limits) { l.HTTPTimeout = 0 }},
		{"http max redirects", func(l *limits) { l.HTTPMaxRedirects = 0 }},
		{"http max request bytes", func(l *limits) { l.HTTPMaxRequestBytes = 0 }},
		{"http max response bytes", func(l *limits) { l.HTTPMaxResponseBytes = 0 }},
		{"http retry attempts", func(l *limits) { l.HTTPRetryAttempts = 0 }},
		{"http retry backoff", func(l *limits) { l.HTTPRetryBackoff = -1 }},
	} {
		t.Run(tc.setting, func(t *testing.T) {
			l := testExecutionLimits()
			tc.change(&l)
			svc, err := queriessvc.NewWithExecutionLimits(nil, nil, nil, testConnectorExecutor{}, newFakeCredentialService(), nil, l, nil)
			require.Nil(t, svc)
			require.ErrorIs(t, err, queriessvc.ErrInvalidInput)
			require.ErrorContains(t, err, tc.setting+" must")
		})
	}
	l := testExecutionLimits()
	l.MaxFileBytes = filestream.MaxRetainedBytes
	l.HTTPRetryBackoff = 0
	svc, err := queriessvc.NewWithExecutionLimits(nil, nil, nil, testConnectorExecutor{}, newFakeCredentialService(), nil, l, nil)
	require.NoError(t, err)
	require.NotNil(t, svc)
	svc, err = queriessvc.NewWithExecutionLimits(nil, nil, nil, testConnectorExecutor{}, nil, nil, l, nil)
	require.Nil(t, svc)
	require.ErrorContains(t, err, "credential service is required")
}
