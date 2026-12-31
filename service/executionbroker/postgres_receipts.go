package executionbroker

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

const (
	kindReceiptWrite   = "postgres_receipt_write_v1"
	kindReceiptVerify  = "postgres_receipt_verify_v1"
	receiptConflict    = "postgres_receipt_conflict"
	receiptUnavailable = "postgres_receipt_unavailable"
	receiptRollback    = "postgres_receipt_rollback"
)

// ReceiptClaim identifies an already committed Core claim. Neither request
// kind transports SQL, business rows, a connection string or credentials.
type ReceiptClaim struct {
	Organization     slug.Slug `json:"organization_slug"`
	Source           slug.Slug `json:"data_source_slug"`
	Step             slug.Slug
	ClaimID          uuid.UUID
	Generation       int64
	Pin              postgresreceipt.Pin
	ConcurrencyLimit int           `json:"concurrency_limit"`
	QueueCapacity    int           `json:"concurrency_queue_limit"`
	QueueTimeout     time.Duration `json:"concurrency_queue_timeout"`
}

type receiptRequest struct {
	ReceiptClaim
	Kind  string
	Nonce uuid.UUID
}

type receiptResponse struct {
	Request receiptRequest
	ReceiptOutcome
}

type ReceiptOutcome struct {
	Reused bool
	Empty  bool
}

// ReceiptTarget comes from the owner's trusted binding. Database and Relation
// are decimal PostgreSQL OIDs within its fenced history generation.
type ReceiptTarget struct {
	Destination     postgresreceipt.Destination
	Binding, Config string
	Source          slug.Slug
}

// ReceiptWrite is reconstructed from retained material only for first delivery.
type ReceiptWrite struct {
	Origin postgresreceipt.Origin
	Plan   string
	Step   spec.Step
	Input  *payload.Payload
}

// ReceiptAuthority is installed only on a trusted executor before startup.
// Check must match the complete pin, current owner, binding, credential and
// permissions, including current source writability for writes.
// Consume must recheck these and spend the single first-write
// grant atomically in the supplied short transaction. No provider I/O in either.
// Resolve methods return dedicated role credentials never available to authored SQL.
type ReceiptAuthority interface {
	Check(context.Context, postgres.DBTX, ReceiptClaim, bool) error
	Consume(context.Context, postgres.DBTX, ReceiptClaim) error
	ResolveWriter(context.Context, ReceiptClaim) (pg.Config, ReceiptTarget, ReceiptWrite, error)
	ResolveVerifier(context.Context, ReceiptClaim) (pg.Config, ReceiptTarget, error)
}

func (b *Broker) SetReceiptAuthority(a ReceiptAuthority) { b.receipts = a }

func (p receiptRequest) valid(kind, org string) bool {
	return p.Kind == kind && (kind == kindReceiptWrite || kind == kindReceiptVerify) && p.Organization.String() == org && p.Nonce != uuid.Nil && p.ReceiptClaim.valid()
}

func (p ReceiptClaim) valid() bool {
	if p.ClaimID == uuid.Nil || p.Generation <= 0 || p.ConcurrencyLimit < 1 || p.QueueCapacity < 1 || p.QueueTimeout <= 0 {
		return false
	}
	for _, name := range []slug.Slug{p.Organization, p.Source, p.Step} {
		if _, err := slug.New(name.String()); err != nil {
			return false
		}
	}
	for _, v := range []string{p.Pin.Key, p.Pin.Target, p.Pin.Digest} {
		if len(v) != 64 || strings.ToLower(v) != v {
			return false
		}
		if _, err := hex.DecodeString(v); err != nil {
			return false
		}
	}
	return true
}

func (b *Broker) VerifyPostgresReceipt(ctx context.Context, claim ReceiptClaim) error {
	_, err := b.submitReceipt(ctx, claim, kindReceiptVerify)
	return err
}

// WritePostgresReceipt distinguishes an empty no-op from an existing receipt.
func (b *Broker) WritePostgresReceipt(ctx context.Context, claim ReceiptClaim) (ReceiptOutcome, error) {
	r, err := b.submitReceipt(ctx, claim, kindReceiptWrite)
	return r.ReceiptOutcome, err
}

func (b *Broker) submitReceipt(ctx context.Context, claim ReceiptClaim, kind string) (receiptResponse, error) {
	p := receiptRequest{ReceiptClaim: claim, Kind: kind, Nonce: uuid.New()}
	if !p.valid(kind, p.Organization.String()) || postgres.HasTransaction(ctx) || authorization.HasQueuedPublication(ctx) || authorization.DelegatedSource(ctx) != "" ||
		resultcapture.From(ctx) != nil || writegate.HasGuard(ctx) || !providercall.HasCheck(ctx) || providercall.Check(ctx) != nil {
		if kind == kindReceiptVerify {
			return receiptResponse{}, postgresreceipt.ErrInvalid
		}
		return receiptResponse{}, writegate.MarkUndispatched(postgresreceipt.ErrInvalid)
	}
	r, err := b.submitAndWait(ctx, p.Organization.String(), kind, p)
	if err != nil && r.ErrorCode == "" {
		return receiptResponse{}, err
	}
	return p.reply(ctx, r, err)
}

func (p receiptRequest) reply(ctx context.Context, r encryptedResponse, err error) (receiptResponse, error) {
	if ctx.Err() != nil || r.Receipt == nil || r.Receipt.Request != p || providercall.Check(ctx) != nil ||
		err == nil && (r.Receipt.Empty && r.Receipt.Reused || p.Kind == kindReceiptVerify && !r.Receipt.Reused) {
		if p.Kind == kindReceiptWrite {
			return receiptResponse{}, writegate.ErrAcknowledgementUncertain
		}
		return receiptResponse{}, pg.ErrReceiptUnavailable
	}
	if err != nil {
		return receiptResponse{}, err
	}
	return *r.Receipt, nil
}

func (b *Broker) processReceipt(ctx context.Context, r requestrepo.Request, raw []byte) (encryptedResponse, bool) {
	var p receiptRequest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if b.receipts == nil || !json.Valid(raw) || dec.Decode(&p) != nil || !p.valid(r.Kind, r.OrganizationSlug) || r.ID == uuid.Nil || r.ClaimToken == uuid.Nil {
		return encryptedResponse{ErrorCode: errorCodeInvalidRequest}, false
	}
	if b.registry != nil && b.registry.RequireRuntime(model.DataSourceTypePostgres, nil) != nil {
		return encryptedResponse{ErrorCode: connectorUnavailableCode}, false
	}
	write := r.Kind == kindReceiptWrite
	// Recheck request ownership together with the original effect. Release
	// the Core transaction before returning to the destination connection.
	guard := func(ctx context.Context, consume bool) error {
		return b.txm.RunInTx(postgres.WithoutTransaction(ctx), func(ctx context.Context, db postgres.DBTX) error {
			cancelled, err := b.repo.Heartbeat(ctx, db, r.ID, r.ClaimToken)
			if err != nil || cancelled || b.receipts.Check(ctx, db, p.ReceiptClaim, write) != nil {
				return authorization.ErrQueuedAuthorityLost
			}
			if consume {
				if !write || b.receipts.Consume(ctx, db, p.ReceiptClaim) != nil {
					return authorization.ErrQueuedAuthorityLost
				}
			}
			return nil
		})
	}
	check := func(ctx context.Context) error { return guard(ctx, false) }
	if providercall.HasCheck(ctx) {
		ctx = providercall.WithAdditionalCheck(ctx, check)
	} else {
		ctx = providercall.WithCheck(ctx, check)
	}
	if providercall.Check(ctx) != nil {
		return p.failure(writegate.MarkUndispatched(authorization.ErrQueuedAuthorityLost))
	}
	var config pg.Config
	var target ReceiptTarget
	var w ReceiptWrite
	var err error
	if write {
		config, target, w, err = b.receipts.ResolveWriter(ctx, p.ReceiptClaim)
		if err == nil && w.Step.Slug != p.Step {
			err = postgresreceipt.ErrInvalid
		}
	} else {
		config, target, err = b.receipts.ResolveVerifier(ctx, p.ReceiptClaim)
	}
	if err != nil || target.Source != p.Source || target.Destination.Target(target.Binding, target.Config, target.Source.String()) != p.Pin.Target {
		return p.failure(writegate.MarkUndispatched(pg.ErrReceiptConflict))
	}
	if providercall.Check(ctx) != nil {
		return p.failure(writegate.MarkUndispatched(authorization.ErrQueuedAuthorityLost))
	}
	pin := pg.Receipt{Database: target.Destination.Database, Relation: target.Destination.Relation, Key: p.Pin.Key, Digest: p.Pin.Digest}
	response := &receiptResponse{Request: p}
	if write {
		actual, checkErr := postgresreceipt.Identify(w.Origin, target.Destination, w.Plan, target.Binding, target.Config, w.Step, w.Input)
		if checkErr != nil || actual != p.Pin || w.Step.Sink.DataSourceSlug != p.Source {
			return p.failure(writegate.MarkUndispatched(pg.ErrReceiptConflict))
		}
		if w.Input.RowCount == 0 {
			if w.Step.Sink.EmptyInputPolicy == "reject" {
				return p.failure(writegate.MarkUndispatched(writegate.ErrPreparationFailed))
			}
			response.Empty = true
			return encryptedResponse{Receipt: response}, true
		}
	}
	// Keep the dedicated role out of the general query pool.
	conn, err := pg.New(ctx, config)
	if err != nil {
		return p.failure(writegate.MarkUndispatched(pg.ErrReceiptUnavailable))
	}
	defer func() { _ = conn.Close() }()
	response.Reused = !write
	if write {
		ctx = writegate.WithBeforeWrite(sinkbinding.WithSinkExecution(ctx), func(ctx context.Context) error { return guard(ctx, true) })
		response.Reused, err = conn.WriteWithReceipt(ctx, pin, postgresreceipt.Template(w.Step.Sink), w.Input.Rows)
	} else {
		err = conn.VerifyReceipt(ctx, pin)
	}
	if err != nil {
		return p.failure(err)
	}
	if providercall.Check(ctx) != nil {
		if write {
			return p.failure(writegate.ErrAcknowledgementUncertain)
		}
		return p.failure(pg.ErrReceiptUnavailable)
	}
	return encryptedResponse{Receipt: response}, true
}

func (p receiptRequest) failure(err error) (encryptedResponse, bool) {
	code := receiptUnavailable
	switch {
	case xerror.Is(err, writegate.ErrPreparationFailed):
		code = errorCodeSinkPreparationFailed
	case xerror.Is(err, pg.ErrReceiptConflict):
		code = receiptConflict
	case xerror.Is(err, pg.ErrReceiptRollback):
		code = receiptRollback
	case xerror.Is(err, writegate.ErrAcknowledgementUncertain):
		code = errorCodeSinkAcknowledgementUncertain
	case xerror.Is(err, writegate.ErrOutcomeUnknown):
		code = "sink_effect_unknown"
	case xerror.Is(err, authorization.ErrQueuedAuthorityLost):
		code = delegatedProviderAuthorityLost
	}
	return encryptedResponse{Receipt: &receiptResponse{Request: p}, ErrorCode: code, UndispatchedWrite: p.Kind == kindReceiptWrite && writegate.IsUndispatched(err)}, false
}
