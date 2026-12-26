package usageledger_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/budget"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/usageledger"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// serviceToken is a made-up service token.
const serviceToken = "client-test-service-token-0123456789ab"

// contractExample is the 200 example of usage-ledger-internal.v1.yaml.
const contractExample = `{
  "team_id": "0194a0b2-5b0d-7c2e-8f3a-0b1c2d3e4f5a", "month": "2026-12", "spent_micros": 1250000
}`

// serve answers every call with status and body, recording the request.
func serve(t *testing.T, status int, body string) (*usageledger.Client, *http.Request) {
	t.Helper()
	seen := &http.Request{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*seen = *r.Clone(r.Context())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return usageledger.NewClient(usageledger.ClientOptions{
		BaseURL: server.URL, ServiceToken: platform.Secret(serviceToken), Timeout: time.Second,
	}), seen
}

// december is a moment in December 2026, UTC, read in a zone ahead of UTC
// (where it is already January).
//
//nolint:gochecknoglobals // a fixed moment, only read
var december = time.Date(2027, 1, 1, 3, 0, 0, 0, time.FixedZone("UTC+5", 5*3600))

func TestClient_DecodesTheContractExample(t *testing.T) {
	t.Parallel()
	client, seen := serve(t, http.StatusOK, contractExample)
	spent, err := client.MonthToDate(t.Context(), "0194a0b2-5b0d-7c2e-8f3a-0b1c2d3e4f5a", december)
	require.NoError(t, err)
	assert.Equal(t, budget.Micros(1_250_000), spent)
	assert.Equal(t, "/internal/v1/teams/0194a0b2-5b0d-7c2e-8f3a-0b1c2d3e4f5a/month-spend", seen.URL.Path)
	assert.Equal(t, "2026-12", seen.URL.Query().Get("month"), "the month is the UTC one")
	assert.Equal(t, "Bearer "+serviceToken, seen.Header.Get("Authorization"))
}

func TestClient_ErrorsNameTheStatusButNotTheToken(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		client, _ := serve(t, status, `{"error":{"code":"x"}}`)
		_, err := client.MonthToDate(t.Context(), "team-1", december)
		require.ErrorIs(t, err, usageledger.ErrUnexpectedStatus)
		assert.Contains(t, err.Error(), strconv.Itoa(status))
		assert.NotContains(t, err.Error(), serviceToken)
	}
}

func TestClient_MalformedJSONIsAnError(t *testing.T) {
	t.Parallel()
	client, _ := serve(t, http.StatusOK, `{"spent_micros": `)
	_, err := client.MonthToDate(t.Context(), "team-1", december)
	require.ErrorContains(t, err, "decode month spend")
}

func TestClient_RespectsTheTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	client := usageledger.NewClient(usageledger.ClientOptions{
		BaseURL: server.URL, ServiceToken: platform.Secret(serviceToken), Timeout: 50 * time.Millisecond,
	})
	start := time.Now()
	_, err := client.MonthToDate(t.Context(), "team-1", december)
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.NotContains(t, err.Error(), serviceToken)
}

func TestClient_UnreachableServerIsAnError(t *testing.T) {
	t.Parallel()
	client := usageledger.NewClient(usageledger.ClientOptions{BaseURL: "http://127.0.0.1:1", Timeout: time.Second})
	_, err := client.MonthToDate(t.Context(), "team-1", december)
	require.ErrorContains(t, err, "load month spend")
}
