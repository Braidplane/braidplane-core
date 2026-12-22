package metrics

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestRiverObservationRegistrationKeepsFirstProvider(t *testing.T) {
	t.Parallel()
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	empty := RiverQueueHealthConfig{AllowedQueues: []string{" ", "bad/name"}, Provider: func(context.Context) RiverQueueHealthSnapshot {
		return RiverQueueHealthSnapshot{}
	}}
	meter.RegisterRiverQueueHealth(empty)
	require.NotContains(t, scrapeMetrics(t, meter), "braidplane_river_")
	cfg := RiverQueueHealthConfig{AllowedQueues: []string{" JOBS ", "jobs", "idle", "bad/name"}, Provider: func(context.Context) RiverQueueHealthSnapshot {
		return RiverQueueHealthSnapshot{
			RetryTotal:     []RiverQueueCountMetric{{Queue: "jobs", Count: 4}, {Queue: "idle", Count: -1}},
			DiscardedTotal: []RiverQueueCountMetric{{Queue: "other", Count: 3}, {Queue: "jobs", Count: -1}},
			Workers:        []RiverWorkerMetric{{Queue: "Jobs", ActiveWorkers: 2, MaxWorkers: 0, LastHeartbeatAge: -time.Second}, {Queue: "other", ActiveWorkers: 1, MaxWorkers: 1}},
			PeriodicJobLag: []RiverPeriodicJobLagMetric{{Queue: "other", Lag: time.Minute}},
		}
	}}
	meter.RegisterRiverQueueHealth(cfg)
	cfg.Provider = empty.Provider
	meter.RegisterRiverQueueHealth(cfg)
	body := scrapeMetrics(t, meter)
	const jobs = `{deployment_environment="local",queue_name="jobs",service_name="braidplane"}`
	require.Contains(t, body, "braidplane_river_job_retry_total"+jobs+" 4\n")
	require.Contains(t, body, "braidplane_river_worker_liveness"+jobs+" 0\n")
	require.Contains(t, body, "braidplane_river_worker_last_heartbeat_age_seconds"+jobs+" 0\n")
	require.Contains(t, body, `braidplane_river_worker_liveness{deployment_environment="local",queue_name="idle",service_name="braidplane"} 0`+"\n")
	require.Equal(t, 1, strings.Count(body, "braidplane_river_job_retry_total{"))
	require.Equal(t, 1, strings.Count(body, "braidplane_river_worker_last_heartbeat_age_seconds{"))
	require.NotContains(t, body, `queue_name="other"`)
	require.NotContains(t, body, "braidplane_river_job_discarded_total")
	require.NotContains(t, body, "braidplane_river_periodic_job_lag_seconds")
}

func TestRiverObservationSnapshotIsolatesRowFailures(t *testing.T) { // Isolates the pgx environment.
	require.Empty(t, (riverPostgresHealthProvider{}).snapshot(t.Context()))
	pool := riverObservationPool(t)
	cfg := RiverQueueHealthPostgresConfig{
		AllowedQueues:    []string{" JOBS ", "bad/name"},
		PeriodicJobKinds: []string{" Tick ", "bad/kind"},
		Now:              func() time.Time { return time.Unix(1700000000, 0).UTC() },
	}
	read := func(queue string) RiverQueueHealthSnapshot {
		config := cfg
		config.AllowedQueues = []string{queue}
		return NewRiverQueueHealthPostgresProvider(pool, config)(t.Context())
	}
	want := RiverQueueHealthSnapshot{
		QueueDepth:     []RiverQueueDepthMetric{{Queue: "jobs", State: "running", Depth: 7}},
		OldestJobAge:   []RiverJobAgeMetric{{Queue: "jobs", State: "scheduled", Age: 0}},
		RetryTotal:     []RiverQueueCountMetric{{Queue: "jobs", Count: 5}},
		DiscardedTotal: []RiverQueueCountMetric{{Queue: "jobs", Count: 2}},
		FinalizedTotal: []RiverJobFinalizedMetric{{Queue: "jobs", State: "completed", Count: 11}},
		Workers:        []RiverWorkerMetric{{Queue: "jobs", ActiveWorkers: 1, MaxWorkers: 1, LastHeartbeatAge: 1500 * time.Millisecond}},
		PeriodicJobLag: []RiverPeriodicJobLagMetric{{Queue: "jobs", Lag: 2250 * time.Millisecond}},
	}
	require.Equal(t, want, NewRiverQueueHealthPostgresProvider(pool, cfg)(t.Context()))
	partial := cfg
	partial.AllowedQueues = []string{"jobs", "partial"}
	withoutRetries := want
	withoutRetries.RetryTotal = nil
	require.Equal(t, withoutRetries, NewRiverQueueHealthPostgresProvider(pool, partial)(t.Context()))

	require.Empty(t, read("invalid/name"))
	require.Empty(t, read("malformed"))
	require.Empty(t, read("interrupted"))
	require.Equal(t, want, read("jobs"))
	pool.Close()
	require.Empty(t, read("jobs"))
}

// Exercise pgx row decoding over an in-memory connection. The fixture supplies
// aggregate rows, leaving SQL execution to the PostgreSQL integration suite.
func riverObservationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	// pgx resolves service files and session options before calling DialFunc.
	for _, key := range []string{
		"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGPASSFILE",
		"PGAPPNAME", "PGCONNECT_TIMEOUT", "PGSSLMODE", "PGSSLKEY", "PGSSLCERT",
		"PGSSLSNI", "PGSSLROOTCERT", "PGSSLPASSWORD", "PGSSLNEGOTIATION",
		"PGTARGETSESSIONATTRS", "PGSERVICE", "PGSERVICEFILE", "PGTZ", "PGOPTIONS",
		"PGMINPROTOCOLVERSION", "PGMAXPROTOCOLVERSION", "PGCHANNELBINDING", "PGREQUIREAUTH",
	} {
		t.Setenv(key, "")
	}
	cfg, err := pgxpool.ParseConfig("host=127.0.0.1 user=fixture password=fixture dbname=fixture sslmode=disable")
	require.NoError(t, err)
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go serveRiverObservations(server)
		return client, nil
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func serveRiverObservations(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	for {
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if backend.Flush() != nil {
			return
		}
		msg, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := msg.(*pgproto3.Query)
		if !ok {
			return
		}
		sql := query.String
		var fields []string
		switch {
		case strings.Contains(sql, "FROM river_queue"):
			fields = []string{"jobs", "1", "1", "1.5"}
		case strings.Contains(sql, "kind = ANY") && strings.Contains(sql, "{tick}"):
			fields = []string{"jobs", "2.25"}
		case strings.Contains(sql, "MIN(scheduled_at)"):
			fields = []string{"jobs", "scheduled", "-3.0"}
		case strings.Contains(sql, "cardinality"):
			fields = []string{"jobs", "5"}
		case strings.Contains(sql, "state = 'discarded'"):
			fields = []string{"jobs", "2"}
		case strings.Contains(sql, "completed"):
			fields = []string{"jobs", "completed", "11"}
		case strings.Contains(sql, "running"):
			fields = []string{"jobs", "running", "7"}
		default:
			return
		}
		desc := &pgproto3.RowDescription{}
		row := &pgproto3.DataRow{}
		for _, field := range fields {
			oid := uint32(pgtype.TextOID)
			if _, err := strconv.ParseInt(field, 10, 64); err == nil {
				oid = pgtype.Int8OID
			} else if _, err := strconv.ParseFloat(field, 64); err == nil {
				oid = pgtype.Float8OID
			}
			desc.Fields = append(desc.Fields, pgproto3.FieldDescription{DataTypeOID: oid})
			row.Values = append(row.Values, []byte(field))
		}
		backend.Send(desc)
		backend.Send(row)
		switch {
		case strings.Contains(sql, "{malformed}"):
			backend.Send(&pgproto3.DataRow{Values: make([][]byte, len(fields))})
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 2")})
		case strings.Contains(sql, "{interrupted}"), strings.Contains(sql, "{jobs,partial}") && strings.Contains(sql, "cardinality"):
			backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "57014", Message: "fixture interrupted"})
		default:
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		}
	}
}
