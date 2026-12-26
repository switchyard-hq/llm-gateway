// Package teammanager is llm-gateway's client of team-manager's internal
// API (resources/contracts/http/team-manager-internal.v1.yaml): it loads
// the key snapshot, every active key with its team, for the access
// snapshot the gateway authenticates callers against.
package teammanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/access"
	"github.com/switchyard-hq/llm-gateway/internal/domain/tenancy"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// keySnapshotPath is the key-snapshot endpoint, under the base URL.
const keySnapshotPath = "/internal/v1/key-snapshot"

// ErrUnexpectedStatus means team-manager answered with a status other than 200.
var ErrUnexpectedStatus = errors.New("unexpected status from team-manager")

var _ access.Loader = (*Client)(nil)

// ClientOptions configure a Client.
type ClientOptions struct {
	BaseURL      string          // e.g. http://team-manager:8080
	ServiceToken platform.Secret // the token the services share
	Timeout      time.Duration   // per call; zero means no limit beyond the context
	// HTTPClient sends the calls; nil uses a client with Timeout.
	HTTPClient *http.Client
}

// Client calls team-manager's internal API. It is safe for concurrent use.
type Client struct {
	baseURL string
	token   platform.Secret
	http    *http.Client
}

// NewClient returns a client for options.
func NewClient(options ClientOptions) *Client {
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: options.Timeout}
	}
	return &Client{baseURL: options.BaseURL, token: options.ServiceToken, http: httpClient}
}

// keySnapshot is the 200 answer, as the contract has it.
type keySnapshot struct {
	Credentials []credential `json:"credentials"`
}

type credential struct {
	KeyID     string     `json:"key_id"`
	KeyHash   string     `json:"key_hash"`
	ExpiresAt *time.Time `json:"expires_at"`
	Team      struct {
		ID             string `json:"id"`
		Slug           string `json:"slug"`
		RateLimitRPS   int    `json:"rate_limit_rps"`
		RateLimitBurst int    `json:"rate_limit_burst"`
		BudgetMicros   int64  `json:"budget_micros"`
	} `json:"team"`
}

// Credentials loads every active key with its team.
func (c *Client) Credentials(ctx context.Context) ([]access.Credential, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+keySnapshotPath, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("key snapshot request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token.Reveal())
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("load key snapshot: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("load key snapshot: %w %d", ErrUnexpectedStatus, response.StatusCode)
	}
	var snapshot keySnapshot
	if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
		return nil, fmt.Errorf("decode key snapshot: %w", err)
	}
	credentials := make([]access.Credential, 0, len(snapshot.Credentials))
	for _, item := range snapshot.Credentials {
		credentials = append(credentials, access.Credential{
			KeyID: item.KeyID, KeyHash: item.KeyHash, ExpiresAt: item.ExpiresAt,
			Team: access.Team{
				ID: item.Team.ID, Slug: item.Team.Slug, BudgetMicros: item.Team.BudgetMicros,
				Limits: tenancy.Limits{RPS: item.Team.RateLimitRPS, Burst: item.Team.RateLimitBurst},
			},
		})
	}
	return credentials, nil
}
