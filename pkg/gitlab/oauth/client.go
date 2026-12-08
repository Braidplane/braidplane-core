// Package oauth implements GitLab's provider-owned OAuth2 protocol boundary.
package oauth

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/idna"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const defaultBaseURL = "https://gitlab.com"

const maxProjectPages = 10

var (
	ErrInvalidGrant                  = xerror.New(xerror.KindInvalidInput, "GITLAB_INVALID_GRANT", "GitLab OAuth invalid grant")
	ErrDestinationChanged            = xerror.New(xerror.KindUnauthorized, "GITLAB_OAUTH_DESTINATION_CHANGED", "GitLab OAuth destination changed")
	ErrRefreshVerificationIncomplete = xerror.New(xerror.KindUnauthorized, "GITLAB_REFRESH_VERIFICATION_INCOMPLETE", "GitLab grant verification did not complete")
	ErrAccountChanged                = xerror.New(xerror.KindUnauthorized, "GITLAB_OAUTH_ACCOUNT_CHANGED", "GitLab OAuth account changed")
)

type (
	expectedBaseURLKey        struct{}
	expectedAccountIDKey      struct{}
	expectedRefreshAccountKey struct{}
	verifiedRefreshKey        struct{}
)

// WithExpectedBaseURL binds renewal and repository lookups to the saved GitLab instance.
func WithExpectedBaseURL(ctx context.Context, baseURL string) context.Context {
	if previous, bound := ctx.Value(expectedBaseURLKey{}).(string); bound && previous != baseURL {
		baseURL = ""
	}
	return context.WithValue(ctx, expectedBaseURLKey{}, baseURL)
}

// WithExpectedAccountID checks the token's account before reading repositories.
func WithExpectedAccountID(ctx context.Context, account string) context.Context {
	return context.WithValue(ctx, expectedAccountIDKey{}, account)
}

// WithExpectedRefreshAccount requires account verification before a refreshed token can be returned.
func WithExpectedRefreshAccount(ctx context.Context, account string) context.Context {
	return context.WithValue(ctx, expectedRefreshAccountKey{}, account)
}

// WithVerifiedRefresh requires an explicit renewal to quarantine an unreadable accepted response.
func WithVerifiedRefresh(ctx context.Context) context.Context {
	return context.WithValue(ctx, verifiedRefreshKey{}, true)
}

// RequiresVerifiedRefresh reports whether a caller requested strict renewal verification.
func RequiresVerifiedRefresh(ctx context.Context) bool {
	required, _ := ctx.Value(verifiedRefreshKey{}).(bool)
	return required
}

// CheckRefreshAccount rejects a refreshed token whose account could not be verified against its binding.
func CheckRefreshAccount(ctx context.Context, account string) error {
	if expected, bound := ctx.Value(expectedRefreshAccountKey{}).(string); bound && (account == "" || expected != account) {
		return ErrAccountChanged
	}
	return nil
}

type Config struct {
	AllowPlaintext bool
	ClientID       string
	ClientSecret   string
	RedirectURI    string
	BaseURL        string
}

type TokenSet struct {
	BaseURL      string
	AccessToken  string
	RefreshToken string
	ExpiresAt    time.Time
	Scopes       []string
	AccountID    string
	AccountName  string
	AccountEmail string
}

// Project is safe GitLab project identity plus the provider-owned native Git endpoint.
type Project struct {
	ID            int64  `json:"id"`
	Name          string `json:"name"`
	PathWithNS    string `json:"path_with_namespace"`
	WebURL        string `json:"web_url"`
	HTTPURLToRepo string `json:"http_url_to_repo"`
	DefaultBranch string `json:"default_branch"`
}

type accountResponse struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
	Name     string `json:"name"`
	Email    string `json:"email"`
}

type Client struct {
	clientID     string
	clientSecret string
	redirectURI  string
	baseURL      string
	client       *http.Client
}

func New(config Config) (*Client, error) {
	clientID := strings.TrimSpace(config.ClientID)
	clientSecret := strings.TrimSpace(config.ClientSecret)
	redirectURI := strings.TrimSpace(config.RedirectURI)
	if clientID == "" || clientSecret == "" || redirectURI == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("GitLab OAuth client ID, client secret, and redirect URI are required")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(config.BaseURL), "/")
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("GitLab OAuth base URL must be an absolute HTTP URL")
	}
	if err := transportsecurity.ValidateURL(parsed, config.AllowPlaintext); err != nil {
		return nil, err
	}

	return &Client{clientID: clientID, clientSecret: clientSecret, redirectURI: redirectURI, baseURL: baseURL, client: &http.Client{
		Timeout: 10 * time.Second,
		Transport: providercall.HTTPTransport{
			Base: transportsecurity.HTTPTransport(nil, config.AllowPlaintext), MaxResponseBytes: 1 << 20,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (c *Client) AuthorizationURL(state string, scopes []string) (string, error) {
	u, err := url.Parse(c.baseURL + "/oauth/authorize")
	if err != nil {
		return "", xerror.Unexpected().With(err)
	}
	query := u.Query()
	query.Set("client_id", c.clientID)
	query.Set("redirect_uri", c.redirectURI)
	query.Set("response_type", "code")
	query.Set("state", state)
	query.Set("scope", strings.Join(scopes, " "))
	u.RawQuery = query.Encode()
	return u.String(), nil
}

func (c *Client) ExchangeCode(ctx context.Context, code string) (TokenSet, error) {
	return c.exchange(ctx, url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {c.redirectURI}}, true)
}

func (c *Client) Refresh(ctx context.Context, refreshToken string) (TokenSet, error) {
	_, verifyAccount := ctx.Value(expectedRefreshAccountKey{}).(string)
	token, err := c.exchange(ctx, url.Values{"grant_type": {"refresh_token"}, "refresh_token": {refreshToken}}, !providercall.HasCheck(ctx) || verifyAccount)
	if err != nil {
		return TokenSet{}, err
	}
	if err := CheckRefreshAccount(ctx, token.AccountID); err != nil {
		return TokenSet{}, ErrRefreshVerificationIncomplete.With(err)
	}
	return token, nil
}

func (c *Client) Revoke(ctx context.Context, accessToken string) error {
	if strings.TrimSpace(accessToken) == "" {
		return nil
	}
	resp, err := c.postForm(ctx, "/oauth/revoke", url.Values{"token": {accessToken}})
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= http.StatusBadRequest {
		return providerError(resp.StatusCode, resp.Body)
	}
	return nil
}

// ListProjects returns a bounded list of projects visible to the authenticated grant.
func (c *Client) ListProjects(ctx context.Context, accessToken string) ([]Project, error) {
	if err := c.checkExpectedAccount(ctx, accessToken); err != nil {
		return nil, err
	}
	projects := make([]Project, 0)
	var rejectedProjects bool
	for page := 1; page <= maxProjectPages; page++ {
		path := "/api/v4/projects?membership=true&order_by=path&sort=asc&simple=true&per_page=100&page=" + strconv.Itoa(page)
		resp, err := c.get(ctx, path, accessToken)
		if err != nil {
			return nil, err
		}
		var pageProjects []Project
		decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 2*1024*1024)).Decode(&pageProjects)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return nil, xerror.Unavailable(xerror.DataSource).With(decodeErr)
		}
		for _, project := range pageProjects {
			if c.validRepositoryOrigin(project.WebURL) && c.validRepositoryOrigin(project.HTTPURLToRepo) {
				projects = append(projects, project)
			} else {
				rejectedProjects = true
			}
		}
		if resp.Header.Get("X-Next-Page") == "" {
			if len(projects) == 0 && rejectedProjects {
				return nil, xerror.Unavailable(xerror.DataSource).WithPublicDetail("GitLab returned repository URLs outside the configured instance origin.")
			}
			return projects, nil
		}
	}
	return nil, xerror.Unavailable(xerror.DataSource).Detail("GitLab project list exceeded its page limit")
}

// GetProject resolves one stable GitLab project ID through the authenticated grant.
func (c *Client) GetProject(ctx context.Context, accessToken, projectID string) (Project, error) {
	var project Project
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return project, xerror.InvalidInput(xerror.DataSource).Detail("GitLab project ID is required")
	}
	if err := c.checkExpectedAccount(ctx, accessToken); err != nil {
		return project, err
	}
	resp, err := c.get(ctx, "/api/v4/projects/"+url.PathEscape(projectID), accessToken)
	if err != nil {
		return project, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256*1024)).Decode(&project); err != nil {
		return project, xerror.Unavailable(xerror.DataSource).With(err)
	}
	if !c.validRepositoryOrigin(project.WebURL) || !c.validRepositoryOrigin(project.HTTPURLToRepo) {
		return Project{}, xerror.Unavailable(xerror.DataSource).Detail("GitLab returned a repository URL outside its configured origin")
	}
	return project, nil
}

func (c *Client) checkExpectedAccount(ctx context.Context, accessToken string) error {
	expected, bound := ctx.Value(expectedAccountIDKey{}).(string)
	if !bound {
		return nil
	}
	if !providercall.HasCheck(ctx) || expected == "" {
		return ErrAccountChanged
	}
	account, err := c.account(ctx, accessToken)
	if err != nil {
		return err
	}
	if account.ID <= 0 || strconv.FormatInt(account.ID, 10) != expected {
		return ErrAccountChanged
	}
	return nil
}

func (c *Client) validRepositoryOrigin(raw string) bool {
	target, err := url.Parse(raw)
	if err != nil || target.Hostname() == "" || target.User != nil || strings.Contains(raw, "\\") {
		return false
	}
	base, err := url.Parse(c.baseURL)
	if err != nil || target.Scheme != base.Scheme {
		return false
	}
	host := webHost(target.Hostname())
	port := webPort(target)
	return host != "" && host == webHost(base.Hostname()) && port != 0 && port == webPort(base)
}

func webHost(host string) string {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.String()
	}
	host, err := idna.Lookup.ToASCII(host)
	if err != nil {
		return ""
	}
	return strings.ToLower(host)
}

func webPort(target *url.URL) uint16 {
	if raw := target.Port(); raw != "" {
		port, err := strconv.ParseUint(raw, 10, 16)
		if err != nil {
			return 0
		}
		return uint16(port)
	}
	if target.Scheme == "https" {
		return 443
	}
	return 80
}

func (c *Client) exchange(ctx context.Context, form url.Values, lookupAccount bool) (TokenSet, error) {
	refresh := form.Get("grant_type") == "refresh_token"
	verifiedRefresh := refresh && (providercall.HasCheck(ctx) || RequiresVerifiedRefresh(ctx))
	resp, err := c.postForm(ctx, "/oauth/token", form)
	if err != nil {
		var incomplete providercall.SuccessfulResponseBodyError
		if verifiedRefresh && xerror.As(err, &incomplete) {
			return TokenSet{}, ErrRefreshVerificationIncomplete.With(err)
		}
		return TokenSet{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= http.StatusBadRequest {
		return TokenSet{}, providerError(resp.StatusCode, resp.Body)
	}
	if verifiedRefresh && (resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices) {
		return TokenSet{}, xerror.Unavailable(xerror.DataSource).Detail("GitLab OAuth provider returned an unexpected response status")
	}
	if providercall.HasCheck(ctx) && resp.StatusCode >= http.StatusMultipleChoices {
		return TokenSet{}, providerError(resp.StatusCode, resp.Body)
	}
	responseError := xerror.Unavailable(xerror.DataSource)
	if verifiedRefresh {
		responseError = ErrRefreshVerificationIncomplete
	}
	var token struct {
		AccessToken  string          `json:"access_token"`
		RefreshToken string          `json:"refresh_token"`
		ExpiresIn    int64           `json:"expires_in"`
		Scope        json.RawMessage `json:"scope"`
	}
	const tokenResponseLimit = 64 * 1024
	body, err := io.ReadAll(io.LimitReader(resp.Body, tokenResponseLimit+1))
	if err != nil {
		return TokenSet{}, responseError.With(err)
	}
	if len(body) > tokenResponseLimit {
		return TokenSet{}, responseError.Detail("GitLab OAuth response exceeded the byte limit")
	}
	if err := json.Unmarshal(body, &token); err != nil {
		return TokenSet{}, responseError.With(err)
	}
	if strings.TrimSpace(token.AccessToken) == "" {
		return TokenSet{}, responseError.Detail("GitLab OAuth response did not include an access token")
	}
	expiresAt := time.Time{}
	if token.ExpiresIn > 0 {
		expiresAt = time.Now().UTC().Add(time.Duration(token.ExpiresIn) * time.Second)
	}
	result := TokenSet{BaseURL: c.baseURL, AccessToken: token.AccessToken, RefreshToken: token.RefreshToken, ExpiresAt: expiresAt}
	if token.Scope != nil {
		var scope string
		if err := json.Unmarshal(token.Scope, &scope); err != nil {
			return TokenSet{}, responseError.With(err)
		}
		result.Scopes = append([]string{}, strings.Fields(scope)...)
	}
	if lookupAccount {
		account, err := c.account(ctx, token.AccessToken)
		if err != nil {
			if refresh {
				return TokenSet{}, ErrRefreshVerificationIncomplete.With(err)
			}
			return TokenSet{}, err
		}
		result.AccountID, result.AccountName, result.AccountEmail = strconv.FormatInt(account.ID, 10), account.Name, account.Email
	}
	return result, nil
}

func (c *Client) postForm(ctx context.Context, path string, form url.Values) (*http.Response, error) {
	if expected, bound := ctx.Value(expectedBaseURLKey{}).(string); bound && expected != c.baseURL {
		return nil, ErrDestinationChanged
	}
	form.Set("client_id", c.clientID)
	form.Set("client_secret", c.clientSecret)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.client.Do(req)
	if err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return nil, denied
		}
		return nil, xerror.Unavailable(xerror.DataSource).With(err)
	}
	return resp, nil
}

func (c *Client) get(ctx context.Context, path, accessToken string) (*http.Response, error) {
	if expected, bound := ctx.Value(expectedBaseURLKey{}).(string); bound && expected != c.baseURL {
		return nil, ErrDestinationChanged
	}
	if strings.TrimSpace(accessToken) == "" {
		return nil, ErrInvalidGrant
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	resp, err := c.client.Do(req)
	if err != nil {
		var denied providercall.DispatchDeniedError
		if xerror.As(err, &denied) {
			return nil, denied
		}
		return nil, xerror.Unavailable(xerror.DataSource).With(err)
	}
	if resp.StatusCode < http.StatusMultipleChoices || (!providercall.HasCheck(ctx) && resp.StatusCode < http.StatusBadRequest) {
		return resp, nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, ErrInvalidGrant
	}
	return nil, providerError(resp.StatusCode, resp.Body)
}

func (c *Client) account(ctx context.Context, accessToken string) (accountResponse, error) {
	var account accountResponse
	resp, err := c.get(ctx, "/api/v4/user", accessToken)
	if err != nil {
		return account, err
	}
	defer func() { _ = resp.Body.Close() }()
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&account); err != nil {
		return account, xerror.Unavailable(xerror.DataSource).With(err)
	}
	return account, nil
}

func providerError(status int, body io.Reader) error {
	var response struct {
		Error string `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(body, 64*1024)).Decode(&response)
	if response.Error == "invalid_grant" {
		return ErrInvalidGrant
	}
	switch status {
	case http.StatusBadRequest:
		return xerror.InvalidInput(xerror.DataSource).Detail("GitLab OAuth provider rejected request")
	case http.StatusUnauthorized:
		return xerror.InvalidCredentials().Detail("GitLab OAuth provider rejected credentials")
	case http.StatusForbidden:
		return xerror.Forbidden(xerror.DataSource).Detail("GitLab OAuth provider forbids request")
	default:
		return xerror.Unavailable(xerror.DataSource).Detail("GitLab OAuth provider request failed")
	}
}
