package model

import (
	"regexp"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// DataSourceType carries both bundled and distribution-registered connector IDs.
type DataSourceType string

const (
	DataSourceTypeUnknown         DataSourceType = ""
	DataSourceTypePostgres        DataSourceType = "postgres"
	DataSourceTypeMySQL           DataSourceType = "mysql"
	DataSourceTypeBigQuery        DataSourceType = "bigquery"
	DataSourceTypeHTTP            DataSourceType = "http"
	DataSourceTypeMongoDB         DataSourceType = "mongodb"
	DataSourceTypeHubSpot         DataSourceType = "hubspot"
	DataSourceTypeFTP             DataSourceType = "ftp"
	DataSourceTypeGit             DataSourceType = "git"
	DataSourceTypeGithub          DataSourceType = "github"
	DataSourceTypeGitlab          DataSourceType = "gitlab"
	DataSourceTypeS3              DataSourceType = "s3"
	DataSourceTypeSnowflake       DataSourceType = "snowflake"
	DataSourceTypeGoogleWorkspace DataSourceType = "google_workspace"
	DataSourceTypeStripe          DataSourceType = "stripe"
)

const unknownDataSourceTypeLabel = "unknown_type_should_not_be_used"

var bundledDataSourceTypes = []DataSourceType{
	DataSourceTypeUnknown, DataSourceTypePostgres, DataSourceTypeMySQL, DataSourceTypeBigQuery,
	DataSourceTypeHTTP, DataSourceTypeMongoDB, DataSourceTypeHubSpot, DataSourceTypeFTP,
	DataSourceTypeGit, DataSourceTypeGithub, DataSourceTypeGitlab, DataSourceTypeS3,
	DataSourceTypeSnowflake, DataSourceTypeGoogleWorkspace, DataSourceTypeStripe,
}

var customDataSourceTypePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*/[a-z][a-z0-9]*(-[a-z0-9]+)*$`)

// IsCustom reports whether the ID has the form required for a distribution
// registration. A syntactically valid ID can still be unavailable.
func (t DataSourceType) IsCustom() bool {
	return len(t) <= 96 && customDataSourceTypePattern.MatchString(string(t))
}

func (t DataSourceType) String() string {
	if t == DataSourceTypeUnknown {
		return unknownDataSourceTypeLabel
	}
	return string(t)
}

func DataSourceTypeString(s string) (DataSourceType, error) {
	bundled := DataSourceType(strings.ToLower(s))
	if bundled == unknownDataSourceTypeLabel {
		return DataSourceTypeUnknown, nil
	}
	if bundled != DataSourceTypeUnknown && bundled.IsADataSourceType() {
		return bundled, nil
	}
	if custom := DataSourceType(s); custom.IsCustom() {
		return custom, nil
	}
	return DataSourceTypeUnknown, xerror.Wrapf("%q does not belong to DataSourceType values", s)
}

// DataSourceTypeValues lists the bundled IDs and the legacy unknown value.
func DataSourceTypeValues() []DataSourceType { return slices.Clone(bundledDataSourceTypes) }

func DataSourceTypeStrings() []string {
	names := make([]string, len(bundledDataSourceTypes))
	for i, t := range bundledDataSourceTypes {
		names[i] = t.String()
	}
	return names
}

// IsADataSourceType retains the bundled membership check for callers that
// require reviewed capabilities rather than only a valid identifier.
func (t DataSourceType) IsADataSourceType() bool { return slices.Contains(bundledDataSourceTypes, t) }

func (t DataSourceType) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

func (t *DataSourceType) UnmarshalText(text []byte) error {
	var err error
	*t, err = DataSourceTypeString(string(text))
	return err
}
