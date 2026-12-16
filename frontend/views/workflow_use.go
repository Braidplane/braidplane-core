package views

import (
	"encoding/json"
	"fmt"
	"strings"
)

func workflowValue(field string, value any) string {
	if outputs, ok := value.([]any); ok {
		items := make([]string, 0, len(outputs))
		for _, output := range outputs {
			items = append(items, fmt.Sprint(output))
		}
		return strings.Join(items, ", ")
	}
	text := fmt.Sprint(value)
	const prefix = "On demand and enabled schedules "
	if field != "schedule" || !strings.HasPrefix(text, prefix) {
		return text
	}
	var schedules []struct{ Trigger, Cron, Timezone string }
	if json.Unmarshal([]byte(strings.TrimPrefix(text, prefix)), &schedules) != nil {
		return text
	}
	lines := []string{"On demand"}
	for _, schedule := range schedules {
		lines = append(lines, fmt.Sprintf("%s · %s (%s)", schedule.Trigger, schedule.Cron, schedule.Timezone))
	}
	return strings.Join(lines, "\n")
}
