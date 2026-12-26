// Package usageledger is llm-gateway's client of usage-ledger's internal
// API (resources/contracts/http/usage-ledger-internal.v1.yaml): it reads
// what a team spent in a month, to seed the team's budget counter.
package usageledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
	"github.com/switchyard-hq/llm-gateway/internal/domain/budget"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// monthFormat is the month query parameter's layout (YYYY-MM).
const monthFormat = "2006-01"

// ErrUnexpectedStatus means usage-ledger answered with a status other than 200.
var ErrUnexpectedStatus = errors.New("unexpected status from usage-ledger")

var _ spending.SpendSource = (*Client)(nil)

// ClientOptions configure a Client.
type ClientOptions struct {
	BaseURL      string          // e.g. http://usage-ledger:8080
	ServiceToken platform.Secret // the token the services share
	Timeout      time.Duration   // per call; zero means no limit beyond the context
	// HTTPClient sends the calls; nil uses a client with Timeout.
	HTTPClient *http.Client
}

// Client calls usage-ledger's internal API. It is safe for concurrent use.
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

// monthSpend is the 200 answer, as the contract has it.
type monthSpend struct {
	SpentMicros int64 `json:"spent_micros"`
}

// MonthToDate returns what teamID spent in month's calendar month (UTC).
func (c *Client) MonthToDate(ctx context.Context, teamID string, month time.Time) (budget.Micros, error) {
	endpoint := c.baseURL + "/internal/v1/teams/" + url.PathEscape(teamID) + "/month-spend?month=" +
		month.UTC().Format(monthFormat)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("month spend request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token.Reveal())
	request.Header.Set("Accept", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return 0, fmt.Errorf("load month spend: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("load month spend: %w %d", ErrUnexpectedStatus, response.StatusCode)
	}
	var spent monthSpend
	if err := json.NewDecoder(response.Body).Decode(&spent); err != nil {
		return 0, fmt.Errorf("decode month spend: %w", err)
	}
	return budget.Micros(spent.SpentMicros), nil
}
