package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Braidplane/braidplane-core/config"
	"github.com/Braidplane/braidplane-core/pkg/dbpool"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc/connector"
)

type artifactHandoffCommand struct {
	Status  struct{}                     `cmd:"" help:"Show whether artifact handoff is enabled."`
	Enable  struct{}                     `cmd:"" help:"Enable artifact handoff after verifying the deployment prerequisites."`
	Disable struct{}                     `cmd:"" help:"Close artifact handoff before draining workers."`
	Qualify artifactQualificationCommand `cmd:"" help:"Record an operator-approved FTP directory for a pipeline binding."`
}

type artifactQualificationCommand struct {
	Organization string `required:"" help:"Organization slug."`
	Project      string `required:"" help:"Project slug."`
	Environment  string `required:"" help:"Unprotected environment slug."`
	Pipeline     string `required:"" help:"Pipeline slug."`
	Binding      string `required:"" help:"Data source reference slug in the pipeline."`
	Directory    string `required:"" help:"Qualified directory relative to the FTP base path."`
}

func runArtifactHandoffCLI(configArgs []string, command string, qualification artifactQualificationCommand, stdout io.Writer) error {
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "config.toml"
	}
	cfg := struct {
		Database   config.DatabaseConfig   `toml:"database"`
		Deployment config.DeploymentConfig `toml:"deployment"`
	}{Database: config.DefaultDatabaseConfig(), Deployment: config.DeploymentConfig{Profile: config.DeploymentProfileLocal}}
	if err := config.LoadIntoWithArgs(configPath, &cfg, configArgs); err != nil {
		return xerror.ValidationFailed().Detail("invalid artifact handoff administrator configuration")
	}
	if err := config.ValidateDeploymentProfile(&cfg.Deployment.Profile); err != nil {
		return err
	}
	if config.IsNonLocalDeploymentProfile(cfg.Deployment.Profile) {
		if err := config.ValidateDeploymentPostgres(cfg.Deployment.Profile, cfg.Database.Host, cfg.Database.User, cfg.Database.Password, cfg.Database.SSLMode); err != nil {
			return err
		}
	}
	ctx := context.Background()
	pool, err := dbpool.New(ctx, cfg.Database.ConnectionString())
	if err != nil {
		return xerror.Unexpected().Detail("connect artifact handoff administrator database")
	}
	defer pool.Close()

	if command == "artifact-handoff qualify" {
		if err := qualifyFTPArtifactBinding(ctx, postgres.NewTransactionManager(pool), qualification); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(stdout, "FTP artifact binding qualified"); err != nil {
			return xerror.Wrapf("write FTP artifact qualification result: %w", err)
		}
		return nil
	}
	queries := dbgen.New(pool)
	var enabled bool
	if command == "artifact-handoff status" {
		enabled, err = queries.GetArtifactHandoffActivation(ctx)
	} else {
		enabled, err = queries.SetArtifactHandoffActivation(ctx, command == "artifact-handoff enable")
	}
	if xerror.Is(err, pgx.ErrNoRows) {
		return xerror.ValidationFailed().Detail("artifact handoff activation record is missing")
	}
	if err != nil {
		return xerror.Unexpected().With(err).Detail("access artifact handoff activation")
	}
	state := "disabled"
	if enabled {
		state = "enabled"
	}
	if _, err := fmt.Fprintln(stdout, "artifact handoff "+state); err != nil {
		return xerror.Wrapf("write artifact activation result: %w", err)
	}
	return nil
}

func qualifyFTPArtifactBinding(ctx context.Context, txm postgres.TransactionManager, input artifactQualificationCommand) error {
	for _, value := range []string{input.Organization, input.Project, input.Environment, input.Pipeline, input.Binding} {
		if _, err := slug.New(value); err != nil {
			return xerror.ValidationFailed().Detail("organization, project, environment, pipeline, and binding must be valid slugs")
		}
	}
	return txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		queries := dbgen.New(tx)
		binding, err := queries.LockFTPArtifactQualificationBinding(ctx, dbgen.LockFTPArtifactQualificationBindingParams{
			OrgSlug: slug.Slug(input.Organization), ProjectSlug: slug.Slug(input.Project), EnvironmentSlug: slug.Slug(input.Environment),
			PipelineSlug: slug.Slug(input.Pipeline), DataSourceRefSlug: slug.Slug(input.Binding),
		})
		if xerror.Is(err, pgx.ErrNoRows) {
			return xerror.ValidationFailed().Detail("binding must use an active writable FTP source with a static credential in an unprotected environment")
		}
		if err != nil {
			return xerror.Unexpected().With(err).Detail("load FTP artifact binding")
		}
		digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, binding.Config)
		if err != nil {
			return err
		}
		err = queries.SetFTPArtifactQualification(ctx, dbgen.SetFTPArtifactQualificationParams{
			EnvironmentID: int64(binding.EnvironmentID), SourceID: int64(binding.SourceID), Directory: input.Directory,
			BindingRevision: binding.BindingUpdatedAt.Time.UTC().Format(time.RFC3339Nano), ConfigDigest: digest,
			CredentialReference: binding.CredentialSlug.String() + "/" + binding.CredentialUpdatedAt.Time.UTC().Format(time.RFC3339Nano),
		})
		var constraint *pgconn.PgError
		if xerror.As(err, &constraint) && constraint.Code == "23514" {
			return xerror.ValidationFailed().Detail("invalid FTP artifact qualification directory or binding")
		}
		if err != nil {
			return xerror.Unexpected().With(err).Detail("write FTP artifact qualification")
		}
		return nil
	})
}
