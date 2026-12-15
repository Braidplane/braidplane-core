package hubspot

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type companyWriter interface {
	AssociateContactCompany(context.Context, string, string, int64) error
	ArchiveCompany(context.Context, string, int64) error
}

func (c *Connector) executeCompanyAction(ctx context.Context, start time.Time, raw, rowsBinding json.RawMessage, op string, params map[string]any, readOnly bool, limit int64) *result.ExecutionResult {
	fail := func(err error) *result.ExecutionResult { return hubSpotFailureResult(start, "companies", op, nil, err) }
	if readOnly {
		return fail(xerror.DataSourceReadOnly())
	}
	var stmt map[string]any
	if !sinkbinding.IsSinkExecution(ctx) || params[sinkbinding.InternalIdempotencyClass] != "unsafe" || json.Unmarshal(raw, &stmt) != nil || sinkbinding.CompanyAction(stmt) != op {
		return fail(xerror.InvalidInput(xerror.Query).Detail("HubSpot company actions require an explicit unsafe pipeline sink with rows bound to {{input}}"))
	}
	if !c.hasObjectScope(requiredWriteScope("companies")) {
		return fail(xerror.Forbidden(xerror.DataSource).Detail("HubSpot requires crm.objects.companies.write"))
	}
	if op == sinkbinding.AssociateContactCompany && !c.hasObjectScope(requiredWriteScope("contacts")) {
		return fail(xerror.Forbidden(xerror.DataSource).Detail("HubSpot requires crm.objects.contacts.write"))
	}
	rows, err := resolveUpsertRows(rowsBinding, params)
	if err != nil || len(rows) != 1 {
		return fail(xerror.InvalidInput(xerror.Query).Detail("Supply exactly one row for a HubSpot company action"))
	}
	company, _ := rows[0]["company_id"].(string)
	contact, _ := rows[0]["contact_id"].(string)
	if !crm.ValidRecordID(company) || (op == sinkbinding.ArchiveCompany && len(rows[0]) != 1) || (op == sinkbinding.AssociateContactCompany && (len(rows[0]) != 2 || !crm.ValidRecordID(contact))) {
		return fail(xerror.InvalidInput(xerror.Query).Detail("Supply only company_id for archive or company_id and contact_id for association as positive decimal strings"))
	}
	writer, ok := c.client.(companyWriter)
	if !ok {
		return fail(xerror.Unavailable(xerror.DataSource))
	}
	if err = writegate.BeforeWrite(ctx); err != nil {
		return fail(err)
	}
	if op == sinkbinding.ArchiveCompany {
		err = writer.ArchiveCompany(ctx, company, limit)
	} else {
		err = writer.AssociateContactCompany(ctx, contact, company, limit)
	}
	if err != nil {
		return fail(err)
	}
	return result.NewObjectRowsResult("hubspot", &result.ObjectRowsResult{ObjectType: "companies", Operation: op, RowCount: 1, ColumnNames: []string{"operation"}, Rows: []map[string]any{{"operation": op}}}, time.Since(start).Milliseconds(), nil)
}
