package model

import "github.com/Braidplane/braidplane-core/pkg/slug"

// ProjectGitCleanupArgs retains an owned file inventory after its project is deleted.
type ProjectGitCleanupArgs struct {
	OrganizationSlug   slug.Slug               `json:"organization_slug"`
	ProjectSlug        slug.Slug               `json:"project_slug"`
	DataSourceSlug     slug.Slug               `json:"data_source_slug"`
	SourceID           int                     `json:"source_id"`
	CredentialID       int                     `json:"credential_id"`
	ConnectionRevision int64                   `json:"connection_revision"`
	Provider           GitProviderBinding      `json:"provider"`
	Repository         string                  `json:"repository"`
	Branch             string                  `json:"branch"`
	PipelineDir        string                  `json:"pipeline_dir"`
	Files              []ProjectGitCleanupFile `json:"files"`
	Actor              EventActor              `json:"actor"`
	Delegated          bool                    `json:"delegated"`
}

type ProjectGitCleanupFile struct {
	PipelineSlug slug.Slug `json:"pipeline_slug"`
	Path         string    `json:"path"`
	Commit       string    `json:"commit"`
}
