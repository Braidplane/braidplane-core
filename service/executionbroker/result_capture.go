package executionbroker

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

// Move the statement out of the ordinary request so an older executor cannot
// silently dispatch the write without a transaction receipt.
func packResultWrite(r *queriessvc.ConnectorExecutionRequest, w *resultcapture.Write) error {
	if r.ResultWrite != nil || len(r.ResultStatement) != 0 {
		return resultcapture.ErrInvalid
	}
	if w == nil {
		return nil
	}
	if !validResultWrite(r, w) || len(r.StatementJSON) == 0 || w.Check == nil {
		return resultcapture.ErrInvalid
	}
	r.ResultWrite = w
	r.ResultStatement, r.StatementJSON = r.StatementJSON, nil
	return nil
}

func validResultWrite(r *queriessvc.ConnectorExecutionRequest, w *resultcapture.Write) bool {
	return r.SinkExecution && r.DataSourceType == model.DataSourceTypePostgres && !r.Limits.ReadOnly && r.DelegatedQuery == nil && r.DataSourceSlug.String() == w.Source && w.Source != "" && w.Digest != "" && w.Key != "" && w.Step != "" && w.Count > 0 && w.Count <= 500 && len(w.Payload) > 0 && len(w.Payload) <= 512*1024
}

func (b *Broker) unpackResultWrite(ctx context.Context, r *queriessvc.ConnectorExecutionRequest) (context.Context, error) {
	w := r.ResultWrite
	if w == nil || !validResultWrite(r, w) || len(r.ResultStatement) == 0 || string(r.StatementJSON) != "null" && len(r.StatementJSON) != 0 {
		return ctx, resultcapture.ErrInvalid
	}
	r.StatementJSON = r.ResultStatement
	key := dbgen.LockPipelineResultParams{Org: r.OrganizationSlug.String(), Project: w.Project, Environment: w.Environment, Pipeline: w.Pipeline, Attempt: w.Attempt}
	// A queued request can outlive its attempt. Recheck staging with the
	// destination lock held and leave queued provider authorization in place.
	w.Check = func(ctx context.Context) error {
		return b.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			row, err := dbgen.New(tx).LockPipelineResult(ctx, key)
			var entries map[string]struct{ Receipt, Payload, State string }
			if err != nil || json.Unmarshal(row.Manifest, &entries) != nil {
				return resultcapture.ErrInvalid
			}
			e := entries[w.Step]
			if e.State != "staged" || e.Receipt != w.Digest || e.Payload != resultcapture.Digest(json.RawMessage(w.Payload)) {
				return resultcapture.ErrInvalid
			}
			return nil
		})
	}
	return resultcapture.WithWrite(ctx, w), nil
}

func confirmResultWrite(w *resultcapture.Write, response encryptedResponse) error {
	if w == nil {
		return nil
	}
	if w.Digest == "" || response.ResultReceipt != w.Digest {
		return writegate.ErrAcknowledgementUncertain
	}
	w.Confirmed = true
	w.Reused = response.ResultReused
	return nil
}
