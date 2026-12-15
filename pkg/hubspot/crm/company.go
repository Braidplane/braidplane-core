package crm

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// The default contact-to-company link is distinct from the primary link (1).
const contactToCompany = 279

type associationReceipt struct {
	Status    string            `json:"status"`
	Errors    []json.RawMessage `json:"errors"`
	NumErrors int               `json:"numErrors"`
	Results   []struct {
		From struct {
			ID string `json:"id"`
		} `json:"from"`
		To struct {
			ID string `json:"id"`
		} `json:"to"`
		Spec struct {
			Category string `json:"associationCategory"`
			TypeID   int    `json:"associationTypeId"`
		} `json:"associationSpec"`
	} `json:"results"`
}

// ValidRecordID accepts only canonical positive decimal HubSpot record IDs.
func ValidRecordID(id string) bool {
	n, err := strconv.ParseInt(id, 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == id
}

// AssociateContactCompany requests one default association, never a primary label.
func (c *Client) AssociateContactCompany(ctx context.Context, contactID, companyID string, maxBytes int64) error {
	if !ValidRecordID(contactID) || !ValidRecordID(companyID) {
		return xerror.InvalidInput(xerror.Query).Detail("HubSpot requires a contact ID and a company ID")
	}
	path := "/crm/objects/" + supportedAPIVersion + "/contacts/" + contactID + "/associations/default/companies/" + companyID
	var receipt associationReceipt
	if err := c.companyWrite(ctx, http.MethodPut, path, http.StatusOK, &receipt, maxBytes); err != nil {
		return err
	}
	if receipt.Status != "COMPLETE" || receipt.NumErrors != 0 || len(receipt.Errors) != 0 || len(receipt.Results) != 1 {
		return uncertainCompanyWrite()
	}
	link := receipt.Results[0]
	if link.From.ID != contactID || link.To.ID != companyID || link.Spec.Category != "HUBSPOT_DEFINED" || link.Spec.TypeID != contactToCompany {
		return uncertainCompanyWrite()
	}
	return nil
}

// ArchiveCompany requires explicit confirmation. A missing record cannot prove a prior archive.
func (c *Client) ArchiveCompany(ctx context.Context, companyID string, maxBytes int64) error {
	if !ValidRecordID(companyID) {
		return xerror.InvalidInput(xerror.Query).Detail("HubSpot requires a company ID")
	}
	path := "/crm/objects/" + supportedAPIVersion + "/companies/" + companyID
	return c.companyWrite(ctx, http.MethodDelete, path, http.StatusNoContent, nil, maxBytes)
}

func (c *Client) companyWrite(ctx context.Context, method, path string, want int, target any, maxBytes int64) error {
	req, err := c.newRequest(ctx, method, path, nil)
	if err != nil {
		return err
	}
	status, _, err := c.doJSONStatus(req, target, effectiveMaxResponseBytes(maxBytes))
	var denied providercall.DispatchDeniedError
	if xerror.As(err, &denied) {
		return denied
	}
	// Never expose provider response text or the request URL containing record IDs.
	switch status {
	case http.StatusUnauthorized:
		return xerror.InvalidCredentials()
	case http.StatusForbidden:
		return xerror.Forbidden(xerror.DataSource).Detail("HubSpot denied the company write")
	}
	if err != nil || status != want {
		return uncertainCompanyWrite()
	}
	return nil
}

func uncertainCompanyWrite() error {
	return xerror.Unavailable(xerror.DataSource).Detail("Check the company in HubSpot before repeating the write.").With(writegate.ErrAcknowledgementUncertain)
}
