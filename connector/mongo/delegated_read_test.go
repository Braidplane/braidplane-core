package mongo

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDelegatedSavedReadCollection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, raw string
		allowed   bool
	}{
		{name: "find", raw: `{"type":"mongodb","operation":"find","collection":"orders.quarter1","filter":{"price":{"$gte":"{{minimum}}"},"paid":true},"projection":{"price":1},"sort":{"price":-1},"limit":3}`, allowed: true},
		{name: "count", raw: `{"type":"mongodb","operation":"count_documents","collection":"orders.quarter1","filter":{"paid":{"$in":[true,null]}}}`, allowed: true},
		{name: "single collection aggregation", raw: `{"type":"mongodb","operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$match":{"price":{"$gte":"{{minimum}}"}}},{"$unwind":"$items"},{"$group":{"_id":"$items.sku","total":{"$sum":"$items.price"}}},{"$project":{"total":1}},{"$sort":{"total":-1}},{"$skip":0},{"$limit":3},{"$count":"total"}]}`, allowed: true},
		{name: "dynamic collection", raw: `{"operation":"find","collection":"{{name}}"}`},
		{name: "internal collection", raw: `{"operation":"find","collection":"system.users"}`},
		{name: "unrecognized switch", raw: `{"operation":"find","collection":"orders.quarter1","allowPartialResults":true}`},
		{name: "expression", raw: `{"operation":"find","collection":"orders.quarter1","filter":{"$expr":{"$eq":["$price",7]}}}`},
		{name: "object substituted into filter", raw: `{"operation":"find","collection":"orders.quarter1","filter":{"price":{"$gte":{"$regex":".*"}}}}`},
		{name: "regex", raw: `{"operation":"find","collection":"orders.quarter1","filter":{"price":{"$regex":".*"}}}`},
		{name: "projection expression", raw: `{"operation":"find","collection":"orders.quarter1","projection":{"price":"$private"}}`},
		{name: "unordered multi field sort", raw: `{"operation":"find","collection":"orders.quarter1","sort":{"price":1,"id":1}}`},
		{name: "ordered sort requires ordinary query", raw: `{"operation":"find","collection":"orders.quarter1","sort_fields":[{"field":"price","direction":1},{"field":"_id","direction":1}]}`},
		{name: "aggregate output", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$out":"another"}]}`},
		{name: "aggregate union", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$unionWith":"another"}]}`},
		{name: "aggregate envelope filter", raw: `{"operation":"aggregate","collection":"orders.quarter1","filter":{"sku":"A"},"pipeline":[{"$limit":3}]}`},
		{name: "aggregate group function", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$group":{"_id":null,"total":{"$sum":{"$function":{"body":"return 1"}}}}}]}`},
		{name: "aggregate group reference parameter", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$group":{"_id":"{{field}}","total":{"$sum":1}}}]}`},
		{name: "aggregate system variable", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$group":{"_id":"$$ROOT"}}]}`},
		{name: "aggregate negative limit", raw: `{"operation":"aggregate","collection":"orders.quarter1","pipeline":[{"$limit":-1}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collection, ok := DelegatedSavedReadCollection([]byte(tc.raw))
			require.Equal(t, tc.allowed, ok)
			if tc.allowed {
				require.Equal(t, "orders.quarter1", collection)
			} else {
				require.Empty(t, collection)
			}
		})
	}
}
