package bigquery

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSupportsDelegatedAppend(t *testing.T) {
	const saved = `{"project_id":"saved-project","default_dataset":"analytics"}`
	const appendRows = `{"operation":"insert_rows","table":"orders"}`
	for _, tc := range []struct {
		name, config, statement string
		allowed                 bool
	}{
		{"saved default dataset", saved, appendRows, true},
		{"dataset from saved operation", saved, `{"operation":"insert_rows","dataset":"staging","table":"orders"}`, true},
		{"custom endpoint", `{"project_id":"saved-project","default_dataset":"analytics","base_url":"https://elsewhere.example.test"}`, appendRows, false},
		{"foreign destination", saved, `{"operation":"insert_rows","table":"other-project.analytics.orders"}`, false},
		{"escaped destination", saved, `{"operation":"insert_rows","table":"%2Forders"}`, false},
		{"missing dataset", `{"project_id":"saved-project"}`, appendRows, false},
		{"SQL job", saved, `{"operation":"query","sql":"DELETE FROM other.analytics.orders WHERE true"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.allowed, SupportsDelegatedAppend([]byte(tc.config), []byte(tc.statement)))
		})
	}
}
