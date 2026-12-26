package teammanager_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/app/access"
	"github.com/switchyard-hq/llm-gateway/internal/domain/tenancy"
	"github.com/switchyard-hq/llm-gateway/internal/integrations/teammanager"
	"github.com/switchyard-hq/llm-gateway/internal/platform"
)

// serviceToken is a made-up service token.
const serviceToken = "client-test-service-token-0123456789ab"

// contractExample is the 200 example of team-manager-internal.v1.yaml,
// with a second, expiring key.
const contractExample = `{
  "generated_at": "2026-12-23T10:00:00Z",
  "credentials": [
    {"key_id": "0194a0b2-6c1e-7d3f-9a4b-1c2d3e4f5a6b",
     "key_hash": "00000000000000000000000000000000000000000000000000000000000000aa",
     "expires_at": null,
     "team": {"id": "0194a0b2-5b0d-7c2e-8f3a-0b1c2d3e4f5a", "slug": "search",
              "rate_limit_rps": 10, "rate_limit_burst": 20, "budget_micros": 50000000}},
    {"key_id": "k2", "key_hash": "bb", "expires_at": "2027-01-01T00:00:00Z",
     "team": {"id": "t2", "slug": "ops", "rate_limit_rps": 1, "rate_limit_burst": 1, "budget_micros": 0}}
  ]
}`

// serve answers every call with status and body, recording the request.
func serve(t *testing.T, status int, body string) (*teammanager.Client, *http.Request) {
	t.Helper()
	seen := &http.Request{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*seen = *r.Clone(r.Context())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return teammanager.NewClient(teammanager.ClientOptions{
		BaseURL: server.URL, ServiceToken: platform.Secret(serviceToken), Timeout: time.Second,
	}), seen
}

func TestClient_DecodesTheContractExample(t *testing.T) {
	t.Parallel()
	client, seen := serve(t, http.StatusOK, contractExample)
	credentials, err := client.Credentials(t.Context())
	require.NoError(t, err)

	expires := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, []access.Credential{
		{
			KeyID:   "0194a0b2-6c1e-7d3f-9a4b-1c2d3e4f5a6b",
			KeyHash: "00000000000000000000000000000000000000000000000000000000000000aa",
			Team: access.Team{
				ID: "0194a0b2-5b0d-7c2e-8f3a-0b1c2d3e4f5a", Slug: "search", BudgetMicros: 50_000_000,
				Limits: tenancy.Limits{RPS: 10, Burst: 20},
			},
		},
		{
			KeyID: "k2", KeyHash: "bb", ExpiresAt: &expires,
			Team: access.Team{ID: "t2", Slug: "ops", Limits: tenancy.Limits{RPS: 1, Burst: 1}},
		},
	}, credentials)
	assert.Equal(t, "/internal/v1/key-snapshot", seen.URL.Path)
	assert.Equal(t, "Bearer "+serviceToken, seen.Header.Get("Authorization"))
}

func TestClient_ErrorsNameTheStatusButNotTheToken(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusUnauthorized, http.StatusInternalServerError} {
		client, _ := serve(t, status, `{"error":{"code":"x"}}`)
		_, err := client.Credentials(t.Context())
		require.ErrorIs(t, err, teammanager.ErrUnexpectedStatus)
		assert.Contains(t, err.Error(), strconv.Itoa(status))
		assert.NotContains(t, err.Error(), serviceToken)
	}
}

func TestClient_MalformedJSONIsAnError(t *testing.T) {
	t.Parallel()
	client, _ := serve(t, http.StatusOK, `{"credentials": [`)
	_, err := client.Credentials(t.Context())
	require.ErrorContains(t, err, "decode key snapshot")
}

func TestClient_RespectsTheTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	client := teammanager.NewClient(teammanager.ClientOptions{
		BaseURL: server.URL, ServiceToken: platform.Secret(serviceToken), Timeout: 50 * time.Millisecond,
	})
	start := time.Now()
	_, err := client.Credentials(t.Context())
	require.Error(t, err)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.NotContains(t, err.Error(), serviceToken)
}

func TestClient_UnreachableServerIsAnError(t *testing.T) {
	t.Parallel()
	client := teammanager.NewClient(teammanager.ClientOptions{BaseURL: "http://127.0.0.1:1", Timeout: time.Second})
	_, err := client.Credentials(t.Context())
	require.ErrorContains(t, err, "load key snapshot")
}
