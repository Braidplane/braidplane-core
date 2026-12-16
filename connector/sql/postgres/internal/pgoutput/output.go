package pgoutput

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// SnapshotResult and ChangeResult project already validated batches into the
// same SQL input relation. Position and ordinal are decimal text so a JSON
// round trip cannot round them. Neither field grants checkpoint authority.
func (r Relation) SnapshotResult(ctx context.Context, point uint64, rows [][][]byte, limits types.ExecutionLimits) (result.SQLResult, error) {
	if point == 0 || rows == nil {
		return result.SQLResult{}, errSnapshot
	}
	out, err := r.newOutput(ctx, len(rows), limits)
	if err != nil {
		return result.SQLResult{}, err
	}
	for i, raw := range rows {
		if len(raw) != r.Layout.Columns {
			return result.SQLResult{}, errTuple
		}
		image := make([]*string, len(raw))
		for j, b := range raw {
			if b != nil {
				v := string(b)
				image[j] = &v
			}
		}
		if err := out.add(ctx, "snapshot", point, i, Change{After: image}); err != nil {
			return result.SQLResult{}, err
		}
	}
	return out.finish(ctx)
}

func (r Relation) ChangeResult(ctx context.Context, commits []Commit, limits types.ExecutionLimits) (result.SQLResult, error) {
	count := 0
	var last uint64
	for _, tx := range commits {
		if tx.End <= last || len(tx.Changes) == 0 || len(tx.Changes) > maxRows-count {
			return result.SQLResult{}, ErrWindow
		}
		last = tx.End
		count += len(tx.Changes)
	}
	out, err := r.newOutput(ctx, count, limits)
	if err != nil {
		return result.SQLResult{}, err
	}
	for _, tx := range commits {
		for i, c := range tx.Changes {
			op := "update"
			if c.Before == nil {
				op = "insert"
			} else if c.After == nil {
				op = "delete"
			}
			if err := out.add(ctx, op, tx.End, i, c); err != nil {
				return result.SQLResult{}, err
			}
		}
	}
	return out.finish(ctx)
}

type output struct {
	table  Relation
	data   result.SQLResult
	budget *result.ResponseBudget
}

func (r Relation) newOutput(ctx context.Context, count int, limits types.ExecutionLimits) (*output, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(r.columnNames) != r.Layout.Columns || r.Layout.Columns < 1 || len(r.Layout.Key) == 0 {
		return nil, errRelation
	}
	if count > maxRows || limits.MaxResultRows > 0 && count > limits.MaxResultRows {
		return nil, xerror.ExecutionRowLimitExceeded()
	}
	size := limits.MaxResponseBytes
	if size <= 0 || size > maxBytes {
		size = maxBytes
	}
	out := &output{table: r, budget: result.NewResponseBudget(size), data: result.SQLResult{
		ColumnNames: []string{"operation", "end_lsn", "ordinal", "row_key", "before_row", "after_row"},
		RowCount:    count, Rows: make([]map[string]any, 0, count),
	}}
	// Charge the empty array and all metadata once, then each row and comma.
	if err := out.budget.ChargeJSON(out.data); err != nil {
		return nil, err
	}
	return out, nil
}

func (o *output) add(ctx context.Context, op string, end uint64, ordinal int, c Change) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	layout := o.table.Layout
	if c.Before == nil && c.After == nil || c.Before != nil && len(c.Before) != layout.Columns || c.After != nil && len(c.After) != layout.Columns {
		return errTuple
	}
	if err := layout.checkKey(c); err != nil {
		return err
	}
	row := map[string]any{"operation": op, "end_lsn": strconv.FormatUint(end, 10), "ordinal": strconv.Itoa(ordinal), "before_row": nil, "after_row": nil}
	key := make(map[string]*string, len(layout.Key))
	image := c.After
	if image == nil {
		image = c.Before
	}
	for _, k := range layout.Key {
		key[o.table.columnNames[k]] = image[k]
	}
	data, err := json.Marshal(key)
	if err != nil {
		return errTuple.With(err)
	}
	row["row_key"] = string(data)
	for name, values := range map[string][]*string{"before_row": c.Before, "after_row": c.After} {
		if values == nil {
			continue
		}
		fields := make(map[string]*string, len(values))
		for i, value := range values {
			if value != nil && (!utf8.ValidString(*value) || strings.ContainsRune(*value, 0)) {
				return errTuple
			}
			fields[o.table.columnNames[i]] = value
		}
		data, err := json.Marshal(fields)
		if err != nil {
			return errTuple.With(err)
		}
		row[name] = string(data)
	}
	if len(o.data.Rows) > 0 {
		if err := o.budget.Charge(1); err != nil {
			return err
		}
	}
	if err := o.budget.ChargeJSON(row); err != nil {
		return err
	}
	o.data.Rows = append(o.data.Rows, row)
	return nil
}

func (o *output) finish(ctx context.Context) (result.SQLResult, error) {
	if err := ctx.Err(); err != nil {
		return result.SQLResult{}, err
	}
	return o.data, nil
}
