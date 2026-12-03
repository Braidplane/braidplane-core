package producer

import (
	"context"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// DataSourceSchemaImportProducer enqueues data-source schema import work.
type DataSourceSchemaImportProducer interface {
	EnqueueDataSourceSchemaImport(
		ctx context.Context,
		tx postgres.DBTX,
		args jobs.DataSourceSchemaImportArgs,
	) (queue.QueuedJob, error)
}

type dataSourceSchemaImportProducer struct {
	enqueuer queue.Enqueuer
	queue    string
}

// NewDataSourceSchemaImportProducer creates a producer for the default schema import queue.
func NewDataSourceSchemaImportProducer(enqueuer queue.Enqueuer) (DataSourceSchemaImportProducer, error) {
	return NewDataSourceSchemaImportProducerForQueue(enqueuer, jobs.DataSourceSchemaImportQueue)
}

// NewDataSourceSchemaImportProducerForQueue creates a producer for tests and custom queues.
func NewDataSourceSchemaImportProducerForQueue(
	enqueuer queue.Enqueuer,
	queueName string,
) (DataSourceSchemaImportProducer, error) {
	if enqueuer == nil {
		return nil, xerror.Unexpected().Detail("queue enqueuer is required")
	}
	queueName = strings.TrimSpace(queueName)
	if queueName == "" {
		return nil, xerror.Unexpected().Detail("data source schema import queue is required")
	}

	return &dataSourceSchemaImportProducer{enqueuer: enqueuer, queue: queueName}, nil
}

// EnqueueDataSourceSchemaImport inserts one schema import job in tx.
func (p *dataSourceSchemaImportProducer) EnqueueDataSourceSchemaImport(
	ctx context.Context,
	tx postgres.DBTX,
	args jobs.DataSourceSchemaImportArgs,
) (queue.QueuedJob, error) {
	queueName := p.queue
	if args.Delegated {
		queueName = jobs.DelegatedDataSourceSchemaImportQueue
	}
	if args.IsDelegatedMySQL() {
		queueName = jobs.DelegatedMySQLSchemaImportQueue
	}
	if args.IsDelegatedHubSpot() {
		queueName = jobs.DelegatedHubSpotSchemaImportQueue
	}
	if args.IsDelegatedStripe() {
		queueName = jobs.DelegatedStripeSchemaImportQueue
	}
	if args.IsDelegatedS3() {
		queueName = jobs.DelegatedS3SchemaImportQueue
	}
	if args.IsDelegatedFTP() {
		queueName = jobs.DelegatedFTPSchemaImportQueue
	}
	if args.IsDelegatedGit() {
		queueName = jobs.DelegatedGitSchemaImportQueue
	}
	if args.IsDelegatedGitSSH() {
		queueName = jobs.DelegatedGitSSHSchemaImportQueue
	}
	if args.IsDelegatedGitHub() {
		queueName = jobs.DelegatedGitHubSchemaImportQueue
	}
	if args.IsDelegatedGitLab() {
		queueName = jobs.DelegatedGitLabSchemaImportQueue
	}
	if args.IsDelegatedWorkspace() {
		queueName = jobs.DelegatedWorkspaceSchemaImportQueue
	}
	if args.IsDelegatedBigQuery() {
		queueName = jobs.DelegatedBigQuerySchemaImportQueue
	}
	if args.IsDelegatedMongoDB() {
		queueName = jobs.DelegatedMongoDBSchemaImportQueue
	}
	if args.IsDelegatedSnowflake() {
		queueName = jobs.DelegatedSnowflakeSchemaImportQueue
	}
	return p.enqueuer.EnqueueTx(ctx, tx, queue.EnqueueRequest{
		Args:  args,
		Queue: queueName,
	})
}
