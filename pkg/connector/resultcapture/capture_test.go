package resultcapture

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProjection(t *testing.T) {
	o := Output{Key: "id", Table: "totals", Grain: "batch", Columns: []Column{{Name: "id", Type: "text", Unit: "batch"}, {Name: "net", Type: "bigint", Unit: "cents"}}}
	p := Policy{Set: "report", Days: 7, MaxBytes: 512 * 1024, MaxRows: 500, Outputs: map[string]Output{"write": o}}
	require.NoError(t, p.Validate())
	a, b := map[string]any{"id": "a", "net": 1}, map[string]any{"id": "b", "net": int64(2)}
	first, err := o.Canonical([]map[string]any{a, b})
	require.NoError(t, err)
	reversed, err := o.Canonical([]map[string]any{b, a})
	require.NoError(t, err)
	require.Equal(t, first, reversed)
	for _, rows := range [][]map[string]any{nil, {a, a}, {{"id": nil, "net": 1}}, {{"id": "a", "net": 1.1}}, {{"id": "a", "net": 1, "extra": false}}, {{"id": "b"}}} {
		_, err = o.Canonical(rows)
		require.Error(t, err)
	}
	p.Days = MaxDays + 1
	require.Error(t, p.Validate())
	p.Days = 45
	p.MaxRows = 501
	require.Error(t, p.Validate())
	p.MaxRows = 1
	o.Columns[0].Nullable = true
	require.Error(t, p.Validate())
}
