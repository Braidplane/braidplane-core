package model

// GitHubFileReadBinding pins the App installation allowed to read the saved repository.
type GitHubFileReadBinding struct {
	InstallationID int64 `json:"installation_id"`
	AccountID      int64 `json:"account_id"`
}
