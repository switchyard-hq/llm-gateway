//go:build e2e

package main_test

// Access by team key end to end: the gateway serves only the active keys
// in team-manager's key snapshot, reloads it on team-manager's tenancy
// events, and keeps serving from its last snapshot while team-manager is
// down.

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	main "github.com/switchyard-hq/llm-gateway/cmd/llm-gateway"
)

// outageWatch is how long a scenario watches an instance while a service it calls
// is down: several key reloads (keys_poll_interval is 1s in the test profile).
const outageWatch = 3 * time.Second

// TestE2E_GatewayAcceptsOnlyActiveKeys: a key team-manager issues opens the
// gateway to its team, and is refused soon after it is revoked (the gateway
// learns of both from the tenancy events on Kafka).
func TestE2E_GatewayAcceptsOnlyActiveKeys(t *testing.T) {
	t.Parallel()
	issued, err := teamManager.issue("e2e-gateway-callers", teamLimits{rps: 10, burst: 20}, nil)
	require.NoError(t, err)
	gateway := func() int {
		return doAs(t, issued.plaintext, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code
	}
	assert.Eventually(t, func() bool { return gateway() == http.StatusOK }, time.Second, tick, "the new key works")
	assert.Equal(t, http.StatusUnauthorized, do(t, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code,
		"no key, no answer")
	assert.Equal(t, http.StatusUnauthorized,
		doAs(t, "sk-sy-not-a-key", http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code,
		"an unknown key, no answer")

	require.NoError(t, teamManager.revoke(issued.keyID))
	assert.Eventually(t, func() bool { return gateway() == http.StatusUnauthorized }, time.Second, tick,
		"the revoked key is refused")
}

// TestScenario_S4_KeyRevokedAcrossReplicas: a key revoked in team-manager
// stops working on every replica within about a second, not only on one.
func TestScenario_S4_KeyRevokedAcrossReplicas(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	other := startService(t, port, instanceConfig(t, instance{port: port, llmURL: startMock(t)}), testEnv, io.Discard)
	issued, err := teamManager.issue("e2e-two-replicas", teamLimits{rps: 100, burst: 100}, nil)
	require.NoError(t, err)
	gateway := func(baseURL string) int {
		return doAs(t, issued.plaintext, http.MethodPost, baseURL+"/v1/chat/completions", chatRequest).code
	}
	for _, replica := range []string{serviceURL, other} {
		require.Eventually(t, func() bool { return gateway(replica) == http.StatusOK }, waitFor, tick,
			"the key works on %s", replica)
	}

	revokedAt := time.Now()
	require.NoError(t, teamManager.revoke(issued.keyID))
	for _, replica := range []string{serviceURL, other} {
		assert.Eventually(t, func() bool { return gateway(replica) == http.StatusUnauthorized }, 2*time.Second, tick,
			"%s refuses the revoked key", replica)
	}
	t.Logf("revoked on both replicas within %s", time.Since(revokedAt).Round(time.Millisecond))
}

// TestScenario_ExpiredKeyRejected: a key issued with an expiry works until
// then and is refused after, with nothing changed in team-manager.
func TestScenario_ExpiredKeyRejected(t *testing.T) {
	t.Parallel()
	expires := time.Now().Add(3 * time.Second).UTC()
	issued, err := teamManager.issue("e2e-short-lived", teamLimits{rps: 100, burst: 100}, &expires)
	require.NoError(t, err)
	gateway := func() int {
		return doAs(t, issued.plaintext, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest).code
	}

	require.Eventually(t, func() bool { return gateway() == http.StatusOK }, waitFor, tick, "it works before it expires")
	require.Eventually(t, func() bool { return gateway() == http.StatusUnauthorized }, 6*time.Second, 100*time.Millisecond,
		"it is refused once expired")
	assert.False(t, time.Now().Before(expires), "refused only after the expiry")
}

// TestTeamKeys_GatewayBecomesReadyWhenTeamManagerComesUp (RF1): an
// instance started while team-manager is down is alive but not ready, and
// answers callers 503 with Retry-After rather than refusing their keys;
// once team-manager comes up, the instance loads its keys and serves.
func TestTeamKeys_GatewayBecomesReadyWhenTeamManagerComesUp(t *testing.T) {
	t.Parallel()
	managerPort, port := freePort(t), freePort(t)
	args := []string{"-config", instanceConfig(t, instance{
		port: port, llmURL: startMock(t), teamManagerURL: "http://127.0.0.1:" + managerPort,
	})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- main.Run(ctx, io.Discard, args, testEnv) }()
	baseURL := "http://127.0.0.1:" + port
	require.Eventually(t, func() bool { return statusOf(baseURL+"/health") == http.StatusOK }, startupWait, tick,
		"alive without team-manager")

	assert.Equal(t, http.StatusServiceUnavailable, statusOf(baseURL+"/ready"), "not ready without keys")
	early := chat(t, baseURL, chatRequest)
	assert.Equal(t, http.StatusServiceUnavailable, early.code, early.body)
	assert.Equal(t, "1", early.header.Get("Retry-After"))

	manager, err := startFakeTeamManager("127.0.0.1:"+managerPort, kafkaBroker)
	require.NoError(t, err)
	t.Cleanup(manager.close)
	issued, err := manager.issue("e2e-late-manager", teamLimits{rps: 100, burst: 100}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return statusOf(baseURL+"/ready") == http.StatusOK }, waitFor, tick,
		"ready once team-manager answers")
	served := doAs(t, issued.plaintext, http.MethodPost, baseURL+"/v1/chat/completions", chatRequest)
	assert.Equal(t, http.StatusOK, served.code, served.body)

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("Run did not stop after cancel")
	}
}

// TestTeamKeys_LastSnapshotServesWhileTeamManagerIsDown (RF2): when
// team-manager goes down, the instance stays ready and keeps serving the
// keys of its last snapshot through several failed reloads.
func TestTeamKeys_LastSnapshotServesWhileTeamManagerIsDown(t *testing.T) {
	t.Parallel()
	manager, err := startFakeTeamManager("127.0.0.1:0", kafkaBroker)
	require.NoError(t, err)
	issued, err := manager.issue("e2e-manager-outage", teamLimits{rps: 100, burst: 100}, nil)
	require.NoError(t, err)
	port := freePort(t)
	baseURL := startService(t, port, instanceConfig(t, instance{
		port: port, llmURL: startMock(t), teamManagerURL: manager.URL(),
	}), testEnv, io.Discard)
	waitForKey(t, baseURL, issued.plaintext)

	manager.close()
	assert.Never(t, func() bool {
		return statusOf(baseURL+"/ready") != http.StatusOK ||
			doAs(t, issued.plaintext, http.MethodPost, baseURL+"/v1/chat/completions", chatRequest).code != http.StatusOK
	}, outageWatch, 100*time.Millisecond, "ready and serving from the last snapshot")
}

// TestTeamKeys_AWrongServiceTokenLoadsNoKeys: team-manager refuses an
// instance holding the wrong service token, so it never becomes ready and
// serves no one.
func TestTeamKeys_AWrongServiceTokenLoadsNoKeys(t *testing.T) {
	t.Parallel()
	port := freePort(t)
	wrongToken := func(name string) string {
		if name == "SWITCHYARD_SERVICE_TOKEN" {
			return "not-the-service-token-0123456789abcdef"
		}
		return testEnv(name)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	args := []string{"-config", instanceConfig(t, instance{port: port, llmURL: startMock(t)})}
	go func() { done <- main.Run(ctx, io.Discard, args, wrongToken) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	baseURL := "http://127.0.0.1:" + port
	require.Eventually(t, func() bool { return statusOf(baseURL+"/health") == http.StatusOK }, startupWait, tick)

	assert.Never(t, func() bool { return statusOf(baseURL+"/ready") == http.StatusOK }, outageWatch, 100*time.Millisecond,
		"never ready")
	assert.Equal(t, http.StatusServiceUnavailable, chat(t, baseURL, chatRequest).code)
}
