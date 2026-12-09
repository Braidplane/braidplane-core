package client

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type insertAttemptKey struct{}

type insertAttempt struct {
	guarded     bool
	mayHaveSent atomic.Bool
	status      int
}

func (a *insertAttempt) failure(err error) error {
	var denied providercall.DispatchDeniedError
	if !a.mayHaveSent.Load() || xerror.As(err, &denied) {
		return err
	}
	switch a.status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests:
		return err
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		if !a.guarded && xerror.Is(err, xerror.InvalidInput(xerror.Query)) {
			return err
		}
	}
	return writegate.ErrAcknowledgementUncertain.WithPublicDetail("BigQuery did not confirm the append. Compare the destination with the input before retrying.")
}

func checkInsertAcknowledgement(body []byte, rows int) error {
	var response struct {
		Kind      string          `json:"kind"`
		RowErrors json.RawMessage `json:"insertErrors"`
	}
	if err := json.Unmarshal(body, &response); err != nil || response.Kind != "bigquery#tableDataInsertAllResponse" {
		return writegate.ErrAcknowledgementUncertain
	}
	if len(response.RowErrors) == 0 {
		return nil
	}
	var rowErrors []struct {
		Index  *int `json:"index"`
		Errors []struct {
			Reason string `json:"reason"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(response.RowErrors, &rowErrors); err != nil || rowErrors == nil {
		return writegate.ErrAcknowledgementUncertain
	}
	if len(rowErrors) == 0 {
		return nil
	}
	if len(rowErrors) != rows {
		return writegate.ErrAcknowledgementUncertain
	}
	rejected := make(map[int]struct{}, len(rowErrors))
	for _, row := range rowErrors {
		if row.Index == nil || *row.Index < 0 || *row.Index >= rows || len(row.Errors) == 0 {
			return writegate.ErrAcknowledgementUncertain
		}
		for _, failure := range row.Errors {
			if strings.TrimSpace(failure.Reason) == "" {
				return writegate.ErrAcknowledgementUncertain
			}
		}
		rejected[*row.Index] = struct{}{}
	}
	if len(rejected) != rows {
		return writegate.ErrAcknowledgementUncertain
	}
	return xerror.InvalidInput(xerror.Query).Detail("BigQuery insert rows failed")
}
