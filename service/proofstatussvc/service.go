package proofstatussvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofcandidates"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type GitAuthResolver interface {
	ResolveGitAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error)
	ResolveGitExecutionAuth(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error)
}

type Service interface {
	Publish(context.Context, model.ProofReceipt) error
	PublishStanding(context.Context, model.ProofReceipt, int64) error
	Refresh(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (bool, error)
	RefreshQueuedProofPublication(context.Context, int64, jobs.ProofPublicationArgs) (bool, error)
}

type ReceiptReader interface {
	Get(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*proofreceiptsvc.ReceiptDetail, error)
}

type PublicationLocker interface {
	PublicationEnabled(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (bool, error)
	LockTarget(context.Context, postgres.DBTX, string) error
}

type service struct {
	txm               postgres.TransactionManager
	locker            PublicationLocker
	sessionLocks      postgres.SessionLocker
	auth              GitAuthResolver
	baseURL           string
	receipts          ReceiptReader
	publication       proofreceiptsvc.ReceiptPublicationProducer
	enabled           bool
	standingEnabled   bool
	newPublisher      func(context.Context, repostore.Provider, string, []string) (gitprovider.ProofCheckClient, error)
	newBoundPublisher func(context.Context, gitprovider.Config, gitprovider.Credentials, gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error)
}

func New(txm postgres.TransactionManager, locker PublicationLocker, sessionLocks postgres.SessionLocker, auth GitAuthResolver, receipts ReceiptReader, publication proofreceiptsvc.ReceiptPublicationProducer, enabled, standingEnabled bool, baseURL string, newPublisher func(context.Context, repostore.Provider, string, []string) (gitprovider.ProofCheckClient, error), newBoundPublisher func(context.Context, gitprovider.Config, gitprovider.Credentials, gitprovider.RepositoryRef) (gitprovider.ProofCheckClient, error)) (Service, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(baseURL), "/"))
	if txm == nil || locker == nil || sessionLocks == nil || auth == nil || receipts == nil || publication == nil || newPublisher == nil || newBoundPublisher == nil || err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, xerror.Unexpected().Detail("Proof status dependencies are required")
	}
	return &service{txm: txm, locker: locker, sessionLocks: sessionLocks, auth: auth, receipts: receipts, publication: publication, enabled: enabled, standingEnabled: standingEnabled, baseURL: parsed.String(), newPublisher: newPublisher, newBoundPublisher: newBoundPublisher}, nil
}

// Refresh reads persisted evidence only; publication retries never compile or dispatch observations.
func (s *service) Refresh(ctx context.Context, org, project, environment, receiptID slug.Slug) (bool, error) {
	detail, err := s.receipts.Get(ctx, org, project, environment, receiptID)
	if err != nil {
		if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
			return false, nil
		}
		return true, xerror.Wrapf("read Proof receipt for publication refresh: %w", err)
	}
	if !s.enabled {
		return true, nil
	}
	return s.refresh(ctx, detail.Receipt, nil)
}

func (s *service) refresh(ctx context.Context, receipt model.ProofReceipt, queued *queuedPublication) (bool, error) {
	again, err := s.publish(ctx, receipt, queued)
	if err != nil {
		if xerror.Is(err, gitprovider.ErrChangeStale) || xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
			return false, nil
		}
		return true, err
	}
	return again, nil
}

func (s *service) Publish(ctx context.Context, receipt model.ProofReceipt) error {
	// A provider re-request can recover a receipt compiled while publishing was
	// disabled. Queue monitoring before provider I/O so permission loss cannot lose it.
	if s.enabled && (receipt.Candidate.CompilerVersion == proofreceiptsvc.LiveCompilerVersion || receipt.DeployedCompatibility != nil) {
		_, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (struct{}, error) {
			allowed, err := s.locker.PublicationEnabled(ctx, tx, receipt.Candidate.OrganizationSlug, receipt.ID)
			if err != nil || !allowed {
				return struct{}{}, err
			}
			return struct{}{}, s.publication.EnqueueProofReceipt(ctx, tx, receipt)
		})
		if err != nil {
			return xerror.Wrapf("queue Proof publication monitoring: %w", err)
		}
	}
	_, err := s.publish(ctx, receipt, nil)
	return err
}

func (s *service) publish(ctx context.Context, receipt model.ProofReceipt, queued *queuedPublication) (bool, error) {
	if !s.enabled {
		return true, nil
	}
	allowedForReceipt := func(ctx context.Context, db postgres.DBTX) (bool, error) {
		if queued != nil && queued.args.StandingMappingID > 0 {
			_, err := proofreceipts.FindStandingPublicationProvider(ctx, db, receipt.Candidate.OrganizationSlug, receipt.ID, queued.args.StandingMappingID)
			if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
				return false, nil
			}
			return err == nil, err
		}
		if queued != nil {
			return queued.repo.DelegatedPublicationEnabled(ctx, db, receipt.Candidate.OrganizationSlug, receipt.ID, queued.id)
		}
		return s.locker.PublicationEnabled(ctx, db, receipt.Candidate.OrganizationSlug, receipt.ID)
	}
	allowed, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (bool, error) {
		return allowedForReceipt(ctx, db)
	})
	if err != nil {
		return true, err
	}
	if !allowed {
		return false, nil
	}
	var standingMappingID int64
	if queued != nil {
		standingMappingID = queued.args.StandingMappingID
	}
	checkID := proofCheckID(receipt, standingMappingID)
	if queued != nil && standingMappingID == 0 {
		checkID += "-delegated"
	}
	readProposal := func(ctx context.Context, publisher gitprovider.ProofCheckClient) (*gitprovider.ProposalRef, error) {
		proposal, err := publisher.GetProposal(ctx, gitprovider.ProposalGetRequest{ProposalID: receipt.Candidate.ChangeRequestID})
		if err != nil {
			return nil, xerror.Wrapf("read Proof change before publication: %w", err)
		}
		return proposal, nil
	}
	readReceipt := func(ctx context.Context) (*proofreceiptsvc.ReceiptDetail, error) {
		c := receipt.Candidate
		detail, err := s.receipts.Get(ctx, c.OrganizationSlug, c.ProjectSlug, c.EnvironmentSlug, receipt.ID)
		if err != nil {
			return nil, xerror.Wrapf("read locked Proof receipt for publication: %w", err)
		}
		return detail, nil
	}
	publish := func(ctx context.Context, publisher gitprovider.ProofCheckClient, detail *proofreceiptsvc.ReceiptDetail, proposal *gitprovider.ProposalRef) (bool, error) {
		again := detail.Receipt.AggregateVerdict != model.ProofVerdictSuperseded && detail.Receipt.RetainUntil.After(time.Now())
		return again, s.publishLocked(ctx, publisher, detail.Receipt, checkID, proposal, queued)
	}
	lockKey := "proof-check:" + checkID
	if queued == nil {
		auth, err := s.auth.ResolveGitAuth(ctx, receipt.Candidate.OrganizationSlug, receipt.Candidate.ProviderConnectionSlug)
		if err != nil {
			return true, gitprovider.ErrChangePermissionLost.With(err)
		}
		if auth.Cleanup != nil {
			defer auth.Cleanup()
		}
		publisher, err := s.newPublisher(ctx, repostore.Provider(strings.TrimSpace(auth.Provider)), auth.RepoURL, auth.Env)
		if err != nil {
			return true, xerror.Wrapf("create Proof check publisher: %w", err)
		}
		return postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (bool, error) {
			if err := s.locker.LockTarget(ctx, tx, lockKey); err != nil {
				return true, xerror.Wrapf("lock Proof check publication: %w", err)
			}
			allowed, err := allowedForReceipt(ctx, tx)
			if err != nil || !allowed {
				return err != nil, err
			}
			detail, err := readReceipt(ctx)
			if err != nil {
				return true, err
			}
			proposal, err := readProposal(ctx, publisher)
			if err != nil {
				return true, err
			}
			return publish(ctx, publisher, detail, proposal)
		})
	}
	var again bool
	// Keep the provider observation and write under the same lock. Authorize the write in a fresh snapshot on the locked connection.
	acquired, err := s.sessionLocks.WithLock(ctx, lockKey, func(ctx context.Context) error {
		ctx, publisher, err := s.boundPublisher(ctx, queued, receipt)
		if err != nil {
			return err
		}
		proposal, err := readProposal(ctx, publisher)
		if err != nil {
			return err
		}
		detail, err := readReceipt(ctx)
		if err != nil {
			return err
		}
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		again, err = publish(ctx, publisher, detail, proposal)
		return err
	})
	return again || !acquired, err
}

func (s *service) publishLocked(ctx context.Context, publisher gitprovider.ProofCheckClient, receipt model.ProofReceipt, checkID string, proposal *gitprovider.ProposalRef, queued *queuedPublication) error {
	delegated := queued != nil
	if proposal == nil || proposal.RepositoryID != receipt.Candidate.RepositoryID || (delegated && (proposal.ID != receipt.Candidate.ChangeRequestID ||
		gitprovider.NormalizeBranchName(proposal.TargetBranch) != gitprovider.NormalizeBranchName(receipt.Candidate.TargetRef))) {
		return gitprovider.ErrChangeStale
	}
	obsolete := proposal.State != gitprovider.ProposalStateOpen || proposal.Closed || proposal.Merged || !strings.EqualFold(proposal.HeadSHA, receipt.Candidate.HeadSHA)
	if obsolete {
		receipt.AggregateVerdict = model.ProofVerdictSuperseded
	} else if receipt.AggregateVerdict == model.ProofVerdictSuperseded {
		// A newer receipt on this head owns the same check; an old job must not overwrite it.
		return nil
	}
	counts := map[model.ProofVerdict]int{}
	evidence := map[model.ProofEvidenceLevel]int{}
	for _, claim := range receipt.Claims {
		counts[claim.Verdict]++
		if claim.ActualEvidenceLevel != nil {
			evidence[*claim.ActualEvidenceLevel]++
		}
	}
	summary := fmt.Sprintf("Informational Proof: %s. Verdicts: %d passed, %d failed, %d stale, %d inconclusive, %d unverified. Evidence: %d static, %d cached observed, %d live read-only, %d bounded execution.",
		receipt.AggregateVerdict.String(), counts[model.ProofVerdictPassed], counts[model.ProofVerdictFailed], counts[model.ProofVerdictStale], counts[model.ProofVerdictInconclusive], counts[model.ProofVerdictUnverified],
		evidence[model.ProofEvidenceLevelStatic], evidence[model.ProofEvidenceLevelCachedObserved], evidence[model.ProofEvidenceLevelLiveReadOnly], evidence[model.ProofEvidenceLevelBoundedExecution])
	var expires time.Time
	for _, claim := range receipt.Claims {
		if claim.ExpiresAt != nil && (expires.IsZero() || claim.ExpiresAt.Before(expires)) {
			expires = *claim.ExpiresAt
		}
	}
	if !expires.IsZero() {
		summary += " Evidence expires no later than " + expires.UTC().Format(time.RFC3339) + "."
	}
	summary += " Snapshot only; current authorization and freshness are shown in the protected Proof view."
	if receipt.DeployedCompatibility != nil {
		summary += deployedCompatibilitySummary(receipt)
	}
	details := fmt.Sprintf("%s/orgs/%s/projects/%s/environments/%s/proof-receipts/%s", s.baseURL,
		receipt.Candidate.OrganizationSlug, receipt.Candidate.ProjectSlug, receipt.Candidate.EnvironmentSlug, receipt.ID)
	check := gitprovider.ProofCheck{
		RepositoryID: receipt.Candidate.RepositoryID, ChangeRequestID: receipt.Candidate.ChangeRequestID,
		HeadSHA: receipt.Candidate.HeadSHA, ExternalID: checkID, DetailsURL: details,
		Summary: summary, Conclusion: "neutral",
		ExistingOnly: obsolete, HideRerunAction: delegated,
	}
	var checkIdentity proofreceipts.PublicationCheckIdentity
	var creationStarted bool
	if queued != nil {
		check.TargetRef = receipt.Candidate.TargetRef
		checkIdentity = proofreceipts.PublicationCheckIdentity{
			Organization: queued.args.Organization, Provider: queued.args.Provider.Provider,
			RepositoryID: check.RepositoryID, ExternalID: checkID,
		}
		pending, err := postgres.InRead(ctx, s.txm, checkIdentity.CreationPending)
		if err != nil {
			return err
		}
		check.CreatePending = pending
		check.BeforeCreate = func(ctx context.Context) error {
			if err := providercall.Check(ctx); err != nil {
				return err
			}
			marked, err := postgres.InTx(ctx, s.txm, checkIdentity.MarkCreationPending)
			if err != nil {
				return err
			}
			if !marked {
				return gitprovider.ErrProofCreationUnconfirmed
			}
			creationStarted = true
			return nil
		}
	}
	publicationErr := publisher.PublishProofCheck(ctx, check)
	var dispatchDenied providercall.DispatchDeniedError
	if creationStarted && (xerror.Is(publicationErr, gitprovider.ErrProofCreationRefused) || xerror.As(publicationErr, &dispatchDenied)) {
		// A refused creation can release its reservation after the provider authority expires.
		cleanupCtx, cancel := context.WithTimeout(postgres.WithoutTransaction(context.WithoutCancel(ctx)), 5*time.Second)
		defer cancel()
		if err := s.txm.RunInTx(cleanupCtx, checkIdentity.ConfirmCreation); err != nil {
			return xerror.Join(publicationErr, err)
		}
	}
	if publicationErr == nil && (creationStarted || check.CreatePending) {
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		if err := s.txm.RunInTx(ctx, checkIdentity.ConfirmCreation); err != nil {
			return err
		}
	}
	if publicationErr != nil {
		return xerror.Wrapf("publish Proof check: %w", publicationErr)
	}
	if obsolete {
		return gitprovider.ErrChangeStale
	}
	return nil
}

type delegatedPublicationRepository interface {
	DelegatedPublicationEnabled(context.Context, postgres.DBTX, slug.Slug, slug.Slug, int64) (bool, error)
	FindBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*proofreceipts.Receipt, error)
}

type queuedPublication struct {
	id   int64
	args jobs.ProofPublicationArgs
	repo delegatedPublicationRepository
}

func (s *service) RefreshQueuedProofPublication(ctx context.Context, jobID int64, args jobs.ProofPublicationArgs) (bool, error) {
	if jobID <= 0 {
		return false, authorization.ErrQueuedDelegationDenied
	}
	if args.StandingMappingID != 0 {
		if !s.enabled || !s.standingEnabled {
			return false, nil
		}
		if args.StandingMappingID < 0 || !args.Delegated || args.Actor != "" || args.Candidate != "" || len(args.Observations) != 0 {
			return false, authorization.ErrQueuedDelegationDenied
		}
		ctx = proofcandidates.WithAdmittedMapping(ctx, args.Organization, args.StandingMappingID, nil)
	}
	if !args.Delegated {
		if err := authorization.RunQueuedOperation(ctx, s.txm, jobID, false, authorization.Input{}, nil, func(context.Context) error {
			return nil
		}); err != nil {
			return false, err
		}
		return s.Refresh(ctx, args.Organization, args.Project, args.Environment, args.Receipt)
	}
	repo, ok := s.locker.(delegatedPublicationRepository)
	if !ok || args.Provider == nil {
		return false, authorization.ErrQueuedDelegationDenied
	}
	queued := &queuedPublication{id: jobID, args: args, repo: repo}
	receipt, err := s.authorizedPublicationReceipt(ctx, queued, nil)
	if err != nil {
		return false, err
	}
	return s.refresh(ctx, receipt, queued)
}

func (s *service) authorizedPublicationReceipt(ctx context.Context, queued *queuedPublication, verify func(context.Context, postgres.DBTX) error) (model.ProofReceipt, error) {
	args := queued.args
	input, additional := proofreceiptsvc.ProofPublicationInputs(args)
	return postgres.InTx(postgres.WithConsistentSnapshot(ctx), s.txm, func(ctx context.Context, tx postgres.DBTX) (model.ProofReceipt, error) {
		stored, err := queued.repo.FindBySlug(ctx, tx, args.Organization, args.Project, args.Environment, args.Receipt)
		if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
			return model.ProofReceipt{}, authorization.ErrQueuedAuthorityLost
		}
		if err != nil {
			return model.ProofReceipt{}, err
		}
		if args.StandingMappingID > 0 {
			if _, err := authorization.CheckStandingProofPublication(ctx, tx, args.Organization, args.StandingMappingID); err != nil {
				return model.ProofReceipt{}, err
			}
			if verify != nil {
				if err := verify(ctx, tx); err != nil {
					return model.ProofReceipt{}, err
				}
			}
			return stored.Value, nil
		}
		request := proofreceiptsvc.ProofPublicationRequest{Args: args, Receipt: stored.Value}
		err = authorization.RunQueuedOperation(ctx, s.txm, queued.id, true, input, request, func(ctx context.Context) error {
			if verify != nil {
				return verify(ctx, tx)
			}
			return nil
		}, additional...)
		return stored.Value, err
	})
}

func proofCheckID(receipt model.ProofReceipt, standingMappingID int64) string {
	candidate := receipt.Candidate
	identity := []string{candidate.RepositoryID, candidate.ChangeRequestID, candidate.HeadSHA, candidate.PipelinePath}
	if standingMappingID > 0 || receipt.DeployedCompatibility != nil {
		identity = append(identity, candidate.OrganizationSlug.String(), candidate.ProjectSlug.String(), candidate.EnvironmentSlug.String())
	}
	if standingMappingID > 0 {
		identity = append(identity, strconv.FormatInt(standingMappingID, 10))
	}
	sum := sha256.Sum256([]byte(strings.Join(identity, "\x00")))
	checkID := "proof-check-" + hex.EncodeToString(sum[:16])
	if standingMappingID > 0 {
		checkID += "-standing"
	}
	return checkID
}

func deployedCompatibilitySummary(receipt model.ProofReceipt) string {
	candidate, comparison := receipt.Candidate, receipt.DeployedCompatibility
	verdict := receipt.DeployedCompatibilityVerdict()
	var summary strings.Builder
	fmt.Fprintf(&summary, "\n\nDeployed compatibility (static, advisory) is %s.\n\n", verdict)
	// An indented block renders paths and findings as literal text in both providers.
	fmt.Fprintf(&summary, "    Head %s\n    Path %q\n    Target %s / %s\n", candidate.HeadSHA, candidate.PipelinePath, candidate.ProjectSlug, candidate.EnvironmentSlug)
	if comparison.DeploymentRevision > 0 {
		fmt.Fprintf(&summary, "    Deployment revision %d\n    Baseline spec hash %s\n", comparison.DeploymentRevision, comparison.BaselineSpecHash)
	}
	if verdict == model.ProofVerdictStale {
		summary.WriteString("    The target deployment changed.\n")
	}
	if comparison.Impact == nil {
		summary.WriteString("    The deployed baseline was unavailable.")
		return summary.String()
	}
	fmt.Fprintf(&summary, "    Severity %s\n", comparison.Impact.Severity)
	for _, finding := range comparison.Impact.Findings {
		line := fmt.Sprintf("    [%s] %s\n", finding.Severity, finding.Message)
		if summary.Len()+len(line) > 8_000 {
			summary.WriteString("    See the Proof receipt for all redacted findings.")
			break
		}
		summary.WriteString(line)
	}
	return summary.String()
}
