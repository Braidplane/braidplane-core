package queriessvc

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// ApplicationQueryDigest binds both the saved SQL and its typed parameters.
func ApplicationQueryDigest(data json.RawMessage, params []*QueryParameter) string {
	encoded, err := json.Marshal(struct {
		Data       json.RawMessage
		Parameters []*QueryParameter
	}{data, params})
	if err != nil {
		return ""
	}
	return jsonPayloadVersion(encoded)
}

// ApplicationRead is assembled from a trusted publication or validated preview.
// Current must revalidate the session, feature gate, revision, projection,
// disclosure consent and reporting role approval against the original request.
type ApplicationRead struct {
	Access                    authorization.ApplicationAccess
	Select                    pg.ReportingSelect
	ConfigDigest, QueryDigest string
	Current                   func(context.Context) error
}

// IsApplicationRead identifies a server-issued, in-process request. The
// private marker cannot be supplied by a serialized connector payload.
func (r ConnectorExecutionRequest) IsApplicationRead() bool { return r.applicationRead }

// ReadApplication returns only the approved columns. Remote workers cannot
// carry the in-process authority guard, so this path requires local admission.
func ReadApplication(ctx context.Context, queries Service, policy authorization.Service, plan ApplicationRead, values map[string]any) ([]map[string]any, error) {
	if logged, ok := queries.(ServiceWithLogging); ok {
		queries = logged._base
	}
	s, ok := queries.(*service)
	if !ok || s == nil {
		return nil, authorization.ErrApplicationUnavailable
	}
	if _, local := s.connectorExecutor.(localConnectorExecutor); !local {
		broker, ok := s.connectorExecutor.(interface{ SupportsApplicationReads() bool })
		if !ok || !broker.SupportsApplicationReads() {
			return nil, authorization.ErrApplicationUnavailable
		}
	}
	return s.readApplication(ctx, s.connectorExecutor, policy, plan, values)
}

func (s *service) readApplication(ctx context.Context, executor ConnectorExecutor, policy authorization.Service, plan ApplicationRead, values map[string]any) ([]map[string]any, error) {
	denied := authorization.ErrApplicationUnavailable
	a := plan.Access
	if plan.QueryDigest == "" || len(a.Live) != 1 || len(a.Attempts) != 0 || plan.Current == nil || sinkbinding.IsSinkExecution(ctx) || postgres.HasTransaction(ctx) {
		return nil, denied
	}
	switch a.Operation {
	case "readApplicationSummary", "readApplicationDetail", "exportApplication", "previewApplication", "previewApplicationDetail":
	default:
		return nil, denied
	}
	ctx, cancel := context.WithTimeout(ctx, min(10*time.Second, s.limits.QueryTimeout, s.limits.ConnectorTimeout))
	defer cancel()
	org, source, query := a.Organization, a.Live[0].Source.Target.Slug, a.Live[0].Query.Target.Slug
	var current *preparedExecution
	var credentialPin string
	check := func(child context.Context) error {
		if child.Err() != nil || a.CheckCurrent(child, s.txm, policy) != nil || plan.Current(child) != nil {
			return denied
		}
		prepared, err := s.prepareSavedQueryExecution(child, org, source, query)
		if err != nil || !plan.Select.Matches(prepared.statementJSON) || ApplicationQueryDigest(prepared.applicationData, prepared.queryParams) != plan.QueryDigest {
			return denied
		}
		ds, err := s.datasourcesSvc.FindBySlug(child, org, source)
		if err != nil || ds == nil || !ds.IsActive || !ds.ReadOnly || ds.Type != model.DataSourceTypePostgres || jsonPayloadVersion(ds.Config) != plan.ConfigDigest {
			return denied
		}
		if credentialPin != "" {
			resolved, err := s.resolveCredential(child, org, source, credentialPin)
			clear(resolved.PlaintextJSON)
			if err != nil || resolved.Version != credentialPin {
				return denied
			}
		}
		if current == nil {
			current = prepared
		}
		return nil
	}
	if check(ctx) != nil || s.connectorRegistry.Require(model.DataSourceTypePostgres, connector.StoredMethod(model.DataSourceTypePostgres, "")) != nil {
		return nil, denied
	}
	params, ok := applicationParams(current.queryParams, plan.Select.Filters, values)
	if !ok {
		return nil, denied
	}
	ds, err := s.datasourcesSvc.FindBySlug(ctx, org, source)
	if err != nil || ds == nil || ds.Type != model.DataSourceTypePostgres || !ds.ReadOnly || !ds.IsActive || jsonPayloadVersion(ds.Config) != plan.ConfigDigest {
		return nil, denied
	}
	config, credentials, version, credentialVersion, reference, err := s.resolveExecutionPayload(ctx, org, source, ds, "")
	if err != nil {
		return nil, denied
	}
	defer clear(credentials)
	credentialPin = reference
	var login pg.Credentials
	if json.Unmarshal(credentials, &login) != nil || login.Username != plan.Select.Role || login.Password == "" || version != plan.ConfigDigest ||
		deploymentplan.PinSource(ctx, source, version, reference) != nil || deploymentplan.Admit(ctx, source, reference) != nil {
		return nil, denied
	}
	timeout, _ := s.effectiveTimeout(current)
	ctx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	limits := s.effectiveConnectorLimits(current)
	limits.ReadOnly = true
	limits.MaxFileBytes = 0
	limits.MaxResultRows = min(1000, limits.MaxResultRows)
	limits.MaxResponseBytes = min(1<<20, limits.MaxResponseBytes)
	limits.ConnectorTimeout = min(10*time.Second, limits.ConnectorTimeout)
	ctx = pg.WithReportingSelect(ctx, plan.Select)
	if providercall.HasCheck(ctx) {
		ctx = providercall.WithAdditionalCheck(ctx, check)
	} else {
		ctx = providercall.WithCheck(ctx, check)
	}
	if providercall.Check(ctx) != nil {
		return nil, denied
	}
	result, err := executor.ExecuteConnector(ctx, ConnectorExecutionRequest{
		applicationRead: true, OrganizationSlug: org, DataSourceSlug: source, DataSourceType: ds.Type,
		ConfigJSON: config, CredentialsJSON: credentials, ConfigVersion: version, CredentialVersion: credentialVersion, CredentialReference: reference,
		StatementJSON: current.statementJSON, Parameters: params, Limits: limits,
		ConcurrencyLimit: s.limits.ConnectorConcurrencyPerDataSource, ConcurrencyQueueLimit: s.limits.ConnectorConcurrencyMaxQueued,
		ConcurrencyQueueTimeout: s.limits.ConnectorConcurrencyQueueTimeout,
	})
	if err != nil || result == nil || result.Error() != nil || s.enforceResultLimits(result, limits) != nil {
		return nil, denied
	}
	sql, ok := result.SQL()
	if !ok || sql == nil || !slices.Equal(sql.ColumnNames, plan.Select.Columns) || len(sql.Rows) != sql.RowCount || len(sql.Rows) > limits.MaxResultRows {
		return nil, denied
	}
	for _, row := range sql.Rows {
		if len(row) != len(plan.Select.Columns) {
			return nil, denied
		}
		for _, col := range plan.Select.Columns {
			if _, exists := row[col]; !exists {
				return nil, denied
			}
		}
	}
	data, err := json.Marshal(sql.Rows)
	if err != nil || int64(len(data)) > limits.MaxResponseBytes || providercall.Check(ctx) != nil || ctx.Err() != nil {
		return nil, denied
	}
	return sql.Rows, nil
}

func applicationParams(declared []*QueryParameter, filters []string, values map[string]any) (map[string]types.TypedParam, bool) {
	if len(declared) != len(filters) || len(filters) != len(values) {
		return nil, false
	}
	params := make(map[string]types.TypedParam, len(filters))
	for _, param := range declared {
		if param == nil || !slices.Contains(filters, param.Name) {
			return nil, false
		}
		value := values[param.Name]
		switch param.DataType {
		case ParameterDataTypeText:
			if v, ok := value.(string); !ok || len(v) > 4000 {
				return nil, false
			}
		case ParameterDataTypeInteger:
			if _, ok := value.(int64); !ok {
				return nil, false
			}
		case ParameterDataTypeBoolean:
			if _, ok := value.(bool); !ok {
				return nil, false
			}
		case ParameterDataTypeDate:
			v, ok := value.(string)
			if _, err := time.Parse(time.DateOnly, v); !ok || err != nil {
				return nil, false
			}
		default:
			return nil, false
		}
		params[param.Name] = types.TypedParam{DataType: param.DataType.String(), Value: value}
	}
	return params, len(params) == len(filters)
}
