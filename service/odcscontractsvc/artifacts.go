package odcscontractsvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

var (
	ErrArtifact        = xerror.New(xerror.KindInvalidInput, "ODCS_ARTIFACT_INVALID", "invalid ODCS artifact import")
	ErrImportConflict  = xerror.New(xerror.KindAlreadyExists, "ODCS_IMPORT_CONFLICT", "ODCS import conflicts with catalog or repository state")
	fullCommit         = regexp.MustCompile(`^[0-9a-f]{40}$`)
	previewFingerprint = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	artifactRepoID     = regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`)
)

// ArtifactImporter reads only the configured project Git backend; callers enforce project permissions.
type ArtifactImporter struct {
	txm      postgres.TransactionManager
	repo     odcscontracts.Repository
	projects projects.Repository
	source   pipelinegit.SourceResolver
}

func NewArtifactImporter(txm postgres.TransactionManager, repo odcscontracts.Repository, projects projects.Repository, source pipelinegit.SourceResolver) *ArtifactImporter {
	if txm == nil || repo == nil || projects == nil || source == nil {
		panic("ODCS artifact importer requires all dependencies")
	}
	return &ArtifactImporter{txm: txm, repo: repo, projects: projects, source: source}
}

type admittedArtifact struct {
	artifact model.ODCSArtifact
	id       string
	name     string
	revision *model.ODCSRevision
}

func digestBytes(raw []byte) string { sum := sha256.Sum256(raw); return hex.EncodeToString(sum[:]) }

const (
	// Bound the indexed text values below PostgreSQL's B-tree key-size limit.
	maxArtifactLocationBytes  = 1024
	artifactRepoLocatorPrefix = "odcs-artifact:"
)

func validateArtifactKey(repo, commit, filePath string) error {
	if len(repo) == 0 || len(repo) > maxArtifactLocationBytes || !utf8.ValidString(repo) || strings.ContainsRune(repo, 0) {
		return ErrArtifact.WithPublicDetail("source repository must be valid UTF-8 text of 1 to 1024 bytes without NUL")
	}
	if !fullCommit.MatchString(commit) {
		return ErrArtifact.WithPublicDetail("artifact commit must be a full lowercase SHA-1 hash")
	}
	if len(filePath) > maxArtifactLocationBytes || !utf8.ValidString(filePath) || strings.ContainsRune(filePath, 0) || path.Clean(filePath) != filePath || !strings.HasPrefix(filePath, "contracts/") || strings.Contains(filePath, "\\") {
		return ErrArtifact.WithPublicDetail("artifact path must be valid repository-relative text inside contracts/, at most 1024 bytes, without NUL or backslashes")
	}
	return nil
}

func (s *ArtifactImporter) SupportsDelegatedProjectSource() bool {
	if s == nil {
		return false
	}
	source, ok := s.source.(interface{ SupportsDelegatedProjectSource() bool })
	return ok && source.SupportsDelegatedProjectSource()
}

func (s *ArtifactImporter) Import(ctx context.Context, org, project slug.Slug, apply bool, expectedCommit string) (*model.ODCSArtifactImport, error) {
	return s.importArtifacts(ctx, org, project, apply, expectedCommit, "")
}

func (s *ArtifactImporter) PreviewAtSource(ctx context.Context, org, project slug.Slug, expectedCommit, expectedSourceFingerprint string) (*model.ODCSArtifactImport, error) {
	if !fullCommit.MatchString(expectedCommit) || !previewFingerprint.MatchString(expectedSourceFingerprint) {
		return nil, ErrArtifact.WithPublicDetail("artifact preview requires the commit and source fingerprint from the initial preview")
	}
	return s.importArtifacts(ctx, org, project, false, expectedCommit, expectedSourceFingerprint)
}

func (s *ArtifactImporter) importArtifacts(ctx context.Context, org, project slug.Slug, apply bool, expectedCommit, expectedSourceFingerprint string) (*model.ODCSArtifactImport, error) {
	if (apply || expectedCommit != "") && !fullCommit.MatchString(expectedCommit) {
		return nil, ErrArtifact.WithPublicDetail("provide the exact full commit from preview")
	}
	source, err := s.source.Resolve(ctx, org, pipelinegit.SourceRequest{ProjectSlug: project, Operation: datasourcessvc.ImportODCSArtifactsOperation})
	if err != nil {
		return nil, err
	}
	if source.Cleanup != nil {
		defer source.Cleanup()
	}
	if source.SourceRepo == nil || source.LastAppliedCommit == nil || !fullCommit.MatchString(*source.LastAppliedCommit) {
		return nil, ErrArtifact.WithPublicDetail("configured Git source must supply immutable commit provenance")
	}
	if repo := *source.SourceRepo; repo == "" || gitconnector.PublicRepoIdentity(repo) != repo {
		return nil, ErrArtifact.WithPublicDetail("configured Git source must supply a public repository identity")
	}
	commit := *source.LastAppliedCommit
	if expectedCommit != "" && expectedCommit != commit {
		return nil, ErrImportConflict.WithPublicDetail("Git commit changed; preview the current commit before applying")
	}
	var sourceFingerprint string
	if !apply && source.SourceRef != nil {
		fields := []string{org.String(), project.String(), source.DataSourceSlug.String(), *source.SourceRepo, *source.SourceRef}
		sourceFingerprint = "sha256:" + digestBytes([]byte(strings.Join(fields, "\x00")))
	}
	if expectedSourceFingerprint != "" && expectedSourceFingerprint != sourceFingerprint {
		return nil, ErrImportConflict.WithPublicDetail("project Git source changed; request a fresh preview")
	}
	entries, err := source.RepoStore.ListFiles(ctx, "contracts")
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	admitted := make([]admittedArtifact, 0)
	ids := map[string]bool{}
	total := 0
	for _, entry := range entries {
		ext := strings.ToLower(path.Ext(entry.Path))
		if ext != ".json" && ext != ".yaml" && ext != ".yml" {
			continue
		}
		if err := validateArtifactKey(*source.SourceRepo, commit, entry.Path); err != nil {
			return nil, err
		}
		if len(admitted) >= 128 {
			return nil, ErrArtifact.WithPublicDetail("import exceeds 128 artifacts")
		}
		raw, err := source.RepoStore.ReadFile(ctx, entry.Path, odcs.MaxDocumentBytes)
		if err != nil {
			return nil, err
		}
		total += len(raw)
		if total > 8<<20 {
			return nil, ErrArtifact.WithPublicDetail("import exceeds 8 MiB")
		}
		format := "yaml"
		if ext == ".json" {
			format = "json"
		}
		document, err := odcs.ParseArtifact(raw, format)
		if err != nil {
			return nil, err
		}
		var identity struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal(document, &identity); err != nil {
			return nil, ErrArtifact.WithPublicDetail("artifact must be an ODCS object with a string id")
		}
		if strings.TrimSpace(identity.ID) == "" || len(identity.ID) > 255 {
			return nil, ErrArtifact.WithPublicDetail("artifact id must contain 1 to 255 bytes")
		}
		revision, err := odcs.Record(document, identity.ID)
		if err != nil {
			return nil, err
		}
		if ids[identity.ID] {
			return nil, ErrImportConflict.WithPublicDetail("multiple artifacts declare the same ODCS id; retain one file per identity")
		}
		ids[identity.ID] = true
		name := identity.Name
		if name == "" {
			name = identity.ID
		}
		if len(name) > 255 {
			return nil, ErrArtifact.WithPublicDetail("contract name exceeds 255 bytes")
		}
		artifact := model.ODCSArtifact{ContractSlug: slug.Slug("odcs-" + digestBytes([]byte(identity.ID))), RevisionSlug: slug.Slug("sha256-" + strings.TrimPrefix(revision.Digest, "sha256:")), Path: entry.Path, Format: format, Digest: revision.Digest, ArtifactDigest: "sha256:" + digestBytes(raw), Original: raw, SourceRepo: *source.SourceRepo, Commit: commit}
		admitted = append(admitted, admittedArtifact{artifact: artifact, id: identity.ID, name: name, revision: revision})
	}
	result := &model.ODCSArtifactImport{Commit: commit, Applied: apply, Artifacts: make([]model.ODCSArtifact, 0, len(admitted)), SourceFingerprint: sourceFingerprint}
	run := s.txm.RunRead
	if apply || source.VerifyTransaction != nil {
		run = s.txm.RunInTx
	}
	err = run(ctx, func(ctx context.Context, db postgres.DBTX) error {
		// Serialize catalog creation and verify the backend has not changed while Git was read.
		if source.VerifyTransaction != nil {
			if err := source.VerifyTransaction(ctx, db); err != nil {
				return err
			}
		}
		var p *projects.Project
		var err error
		if apply && source.VerifyTransaction == nil {
			p, err = s.projects.FindBySlugForUpdate(ctx, db, org, project)
		} else {
			p, err = s.projects.FindBySlug(ctx, db, org, project)
		}
		if err != nil {
			return err
		}
		if p.PipelineBackendTrackedBranch == nil || source.SourceRef == nil || *source.SourceRef != "refs/heads/"+*p.PipelineBackendTrackedBranch {
			return ErrImportConflict.WithPublicDetail("project Git branch changed; preview again")
		}
		if p.PipelineBackendRepo == nil || *p.PipelineBackendRepo != *source.SourceRepo || p.PipelineBackendDataSourceSlug == nil || *p.PipelineBackendDataSourceSlug != source.DataSourceSlug {
			return ErrImportConflict.WithPublicDetail("project Git backend changed; preview again")
		}
		for _, item := range admitted {
			a := item.artifact
			contract, err := s.repo.FindContractByIdentity(ctx, db, org, project, item.id)
			if xerror.Is(err, odcscontracts.ErrNotFound) {
				occupied, slotErr := s.repo.GetContract(ctx, db, org, project, a.ContractSlug)
				if slotErr != nil && !xerror.Is(slotErr, odcscontracts.ErrNotFound) {
					return slotErr
				}
				if occupied != nil {
					return ErrImportConflict.With(err).WithPublicDetail("deterministic contract slug is occupied by another identity")
				}
				if apply {
					contract, err = s.repo.CreateContract(ctx, db, org, project, model.NewODCSContract{Slug: a.ContractSlug, Name: item.name, ODCSID: item.id})
				} else {
					contract = &model.ODCSContract{Slug: a.ContractSlug, Status: "active"}
					err = nil
				}
			}
			if err != nil {
				return err
			}
			if apply {
				contract, err = s.repo.LockContract(ctx, db, org, project, contract.Slug)
				if err != nil {
					return err
				}
			}
			if contract.Status == "archived" {
				return ErrArchived.WithPublicDetail("reactivate the contract explicitly before importing")
			}
			a.ContractSlug = contract.Slug
			revision, err := s.repo.FindRevisionByDigest(ctx, db, org, project, contract.Slug, a.Digest)
			if xerror.Is(err, odcscontracts.ErrNotFound) {
				item.revision.Slug = a.RevisionSlug
				if apply {
					revision, err = s.repo.CreateRevision(ctx, db, org, project, contract.Slug, *item.revision)
				} else {
					revision = item.revision
					err = nil
				}
			}
			if err != nil {
				return err
			}
			a.RevisionSlug = revision.Slug

			previous, err := s.repo.FindArtifact(ctx, db, org, project, a)
			if err != nil && !xerror.Is(err, odcscontracts.ErrNotFound) {
				return err
			}
			if previous != nil && (previous.RevisionSlug != a.RevisionSlug || previous.ArtifactDigest != a.ArtifactDigest || !bytes.Equal(previous.Original, a.Original)) {
				return ErrImportConflict.WithPublicDetail("stored artifact disagrees with Git commit; existing provenance is immutable")
			}
			if apply && previous == nil {
				if err := s.repo.CreateArtifact(ctx, db, org, project, a); err != nil {
					return err
				}
			}
			result.Artifacts = append(result.Artifacts, a)
		}
		if source.VerifyTransaction != nil {
			return source.VerifyTransaction(ctx, db)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *ArtifactImporter) Get(ctx context.Context, org, project, contract, revisionSlug slug.Slug, repo, commit, filePath string) (*model.ODCSArtifact, error) {
	return s.get(ctx, org, project, contract, revisionSlug, repo, commit, filePath, false)
}

// GetVerified admits the persisted original against its exact contract revision.
func (s *ArtifactImporter) GetVerified(ctx context.Context, org, project, contract, revisionSlug slug.Slug, repo, commit, filePath string) (*model.ODCSArtifact, error) {
	return s.get(ctx, org, project, contract, revisionSlug, repo, commit, filePath, true)
}

func (s *ArtifactImporter) get(ctx context.Context, org, project, contract, revisionSlug slug.Slug, repo, commit, filePath string, verify bool) (*model.ODCSArtifact, error) {
	if err := validateArtifactKey(repo, commit, filePath); err != nil {
		return nil, err
	}
	key := model.ODCSArtifact{SourceRepo: repo, Commit: commit, Path: filePath}
	var result *model.ODCSArtifact
	err := s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		revision, err := s.repo.GetRevision(ctx, db, org, project, contract, revisionSlug)
		if err != nil {
			return err
		}
		result, err = s.repo.FindArtifact(ctx, db, org, project, key)
		if id, ok := strings.CutPrefix(repo, artifactRepoLocatorPrefix); xerror.Is(err, odcscontracts.ErrNotFound) && ok && artifactRepoID.MatchString(id) {
			key.SourceRepo, key.PublicID = "", id
			result, err = s.repo.FindArtifact(ctx, db, org, project, key)
		}
		if err != nil {
			return err
		}
		if result.ContractSlug != contract || result.RevisionSlug != revisionSlug {
			return odcscontracts.ErrNotFound
		}
		if verify {
			identity, err := s.repo.GetContract(ctx, db, org, project, contract)
			if err != nil {
				return err
			}
			if err := verifyArtifact(result, revision, identity.ODCSID); err != nil {
				return err
			}
		}
		result.Digest = revision.Digest
		if result.SourceRepo == "" || gitconnector.PublicRepoIdentity(result.SourceRepo) != result.SourceRepo {
			result.SourceRepo = artifactRepoLocatorPrefix + result.PublicID
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func verifyArtifact(artifact *model.ODCSArtifact, revision *model.ODCSRevision, odcsID string) error {
	if len(artifact.Original) > odcs.MaxDocumentBytes || artifact.ArtifactDigest != "sha256:"+digestBytes(artifact.Original) {
		return xerror.Unexpected().Detail("stored ODCS artifact does not match its original digest or size limit")
	}
	doc, err := odcs.ParseArtifact(artifact.Original, artifact.Format)
	if err != nil {
		return xerror.Unexpected().With(err).Detail("stored ODCS artifact could not be parsed")
	}
	admitted, err := odcs.Record(doc, odcsID)
	if err != nil {
		return xerror.Unexpected().With(err).Detail("stored ODCS artifact failed admission")
	}
	if admitted.Digest != revision.Digest || admitted.ODCSVersion != revision.ODCSVersion {
		return xerror.Unexpected().Detail("stored ODCS artifact does not match the selected revision")
	}
	return nil
}
