package sinkbinding

const (
	AssociateContactCompany = "associate_contact_company"
	ArchiveCompany          = "archive_company"
)

// CompanyAction recognizes only literal inline actions bound to the entire sink input.
func CompanyAction(statement map[string]any) string {
	if len(statement) != 4 || statement["type"] != "hubspot" || statement["object_type"] != "companies" || statement["rows"] != "{{input}}" {
		return ""
	}
	op, _ := statement["operation"].(string)
	switch op {
	case AssociateContactCompany, ArchiveCompany:
		return op
	default:
		return ""
	}
}
