package capture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

const (
	transferDomain = "postgres-capture/transfer/v2\x00"
	maxHeader      = 8192
)

// A single JSON line followed by the original batch avoids base64-encoding
// the checkpoint a second time. Encrypt both together, apart from run data.
type transferHeader struct {
	Assignment    Assignment
	Key           postgrescapture.ClaimKey
	Rows          [32]byte
	Previous, End uint64
}

// Apply the same SQL projection limits on both sides of the handoff.
// The private checkpoint has a separate budget.
func (p Assignment) rowDigest(rows result.SQLResult) ([32]byte, error) {
	if rows.RowCount != len(rows.Rows) || rows.LastInsertID != nil || rows.File != nil || rows.Reference != nil {
		return [32]byte{}, errCapture
	}
	if rows.RowCount > 10_000 || p.Limits.MaxResultRows > 0 && rows.RowCount > p.Limits.MaxResultRows {
		return [32]byte{}, xerror.ExecutionRowLimitExceeded()
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return [32]byte{}, errCapture
	}
	if len(data) > 8<<20 || p.Limits.MaxResponseBytes > 0 && int64(len(data)) > p.Limits.MaxResponseBytes {
		return [32]byte{}, xerror.ExecutionResponseSizeExceeded()
	}
	return sha256.Sum256(data), nil
}

// Seal binds a disconnected worker's pending delivery to its SQL projection.
// Send the ciphertext only in the private broker response. After publishing,
// the worker must leave the claim for the receiver or explicit recovery.
func (d Delivery) Seal(ctx context.Context, p Assignment, rows result.SQLResult) ([]byte, error) {
	owner, run := p.Owner, p.Run
	r := d.Reader
	if r.store == nil || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) || d.RunSlug != run.Slug || d.Step != run.Step || (!r.initial && rows.RowCount == 0) || !fitsCheckpoint(r.key, r.end, d.Batch) {
		return nil, errCapture
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	digest, err := p.rowDigest(rows)
	if err != nil {
		return nil, err
	}
	if err = r.store.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if _, err := p.checkSource(ctx, db, r.initial); err != nil {
			return err
		}
		return postgrescapture.VerifyScope(ctx, db, owner, r.key, run)
	}); err != nil {
		return nil, err
	}
	header, err := json.Marshal(transferHeader{Assignment: p, Key: r.key, Rows: digest, Previous: r.end, End: d.Batch.End})
	if err != nil || len(header) > maxHeader {
		return nil, errCapture
	}
	plain := make([]byte, 0, len(transferDomain)+len(header)+1+len(d.Batch.Data))
	plain = append(plain, transferDomain...)
	plain = append(plain, header...)
	plain = append(plain, '\n')
	plain = append(plain, d.Batch.Data...)
	defer clear(plain)
	sealed, err := r.store.cipher.Encrypt(plain)
	if err != nil {
		return nil, errCapture
	}
	if err = providercall.Check(ctx); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return sealed, nil
}

// Accept rotates the claim once, before the runner can send rows to a sink.
// Only explicit setup expects a zero generation. Repeated responses and a
// worker that has already surrendered its claim cannot create a delivery.
func (s *Store) Accept(ctx context.Context, p Assignment, expected [16]byte, rows result.SQLResult, sealed []byte) (*Delivery, error) {
	owner, run := p.Owner, p.Run
	if s == nil || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) || len(sealed) == 0 || len(sealed) > (16<<20)+maxHeader+len(transferDomain)+1 {
		return nil, errCapture
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	plain, err := s.cipher.Decrypt(sealed)
	if err != nil {
		return nil, errCapture
	}
	defer clear(plain)
	body, ok := bytes.CutPrefix(plain, []byte(transferDomain))
	if !ok {
		return nil, errCapture
	}
	header, data, ok := bytes.Cut(body, []byte{'\n'})
	var h transferHeader
	if !ok || len(header) > maxHeader || json.Unmarshal(header, &h) != nil || h.Assignment != p {
		return nil, errCapture
	}
	initial := expected == [16]byte{}
	batch := Batch{End: h.End, Data: data}
	if initial != (h.Previous == 0) || !initial && (expected != h.Key.Generation || rows.RowCount == 0) || !fitsCheckpoint(h.Key, h.Previous, batch) {
		return nil, errCapture
	}
	digest, err := p.rowDigest(rows)
	if err != nil {
		return nil, err
	}
	if h.Rows != digest {
		return nil, errCapture
	}
	key, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (postgrescapture.ClaimKey, error) {
		key, err := postgrescapture.TransferClaim(ctx, db, owner, h.Key)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		if err = postgrescapture.VerifyScope(ctx, db, owner, key, run); err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		if _, err := p.checkSource(ctx, db, initial); err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		saved, err := postgrescapture.Read(ctx, db, key)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		if saved.End != h.Previous {
			return postgrescapture.ClaimKey{}, errCapture
		}
		if !initial {
			prior, err := s.open(key, saved)
			if err != nil {
				return postgrescapture.ClaimKey{}, err
			}
			clear(prior.Data)
		}
		return key, nil
	})
	if err != nil {
		return nil, err
	}
	reader := Reader{store: s, key: key, end: h.Previous, initial: initial}
	if err = providercall.Check(ctx); err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, xerror.Join(err, reader.Discard(ctx))
	}
	batch.Data = bytes.Clone(data)
	return &Delivery{Reader: reader, Batch: batch, RunSlug: run.Slug, Step: run.Step}, nil
}
