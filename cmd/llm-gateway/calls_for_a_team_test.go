//go:build e2e

package main_test

// Calls for a team end to end: another Switchyard service, such as an agent
// run that outlives the team's request, calls the gateway with the service
// token and the ID of the team's key. The call counts as the key's own.

import (
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func internalChatURL(keyID string) string {
	return serviceURL + "/internal/v1/keys/" + keyID + "/chat/completions"
}

// TestE2E_AServiceCallsForATeam: the call is answered, charged to the team
// and recorded under the key, as if the team had made it; once the key is
// revoked, no more are.
func TestE2E_AServiceCallsForATeam(t *testing.T) {
	t.Parallel()
	issued, err := teamManager.issue("e2e-agent-owners", teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000}, nil)
	require.NoError(t, err)
	waitForKey(t, serviceURL, issued.plaintext)

	answer := doAs(t, testServiceToken, http.MethodPost, internalChatURL(issued.keyID), chatRequest)
	require.Equal(t, http.StatusOK, answer.code, answer.body)
	requestID := answer.header.Get("X-Request-ID")
	event := usageEvents(t, requestID)[requestID]
	assert.Equal(t, issued.teamID, event["team_id"])
	assert.Equal(t, issued.keyID, event["key_id"])
	assert.Equal(t, costOf(t, answer), monthSpend(t, issued.teamID), "charged to the team")

	require.NoError(t, teamManager.revoke(issued.keyID))
	var refused reply
	assert.Eventually(t, func() bool {
		refused = doAs(t, testServiceToken, http.MethodPost, internalChatURL(issued.keyID), chatRequest)
		return refused.code == http.StatusForbidden
	}, waitFor, tick, "a revoked key stops the work done for it")
	assert.Contains(t, refused.body, "key_not_active")
}

// TestE2E_CallsForATeamKeepItsLimits: working through a service gives a
// team no more than it has itself.
func TestE2E_CallsForATeamKeepItsLimits(t *testing.T) {
	t.Parallel()
	slow, err := teamManager.issue("e2e-slow-agents", teamLimits{rps: 1, burst: 1}, nil)
	require.NoError(t, err)
	poor, err := teamManager.issue("e2e-poor-agents", teamLimits{rps: 100, burst: 100, budgetMicros: 1}, nil)
	require.NoError(t, err)
	refusedWith := func(keyID, code string) func() bool {
		return func() bool {
			answer := doAs(t, testServiceToken, http.MethodPost, internalChatURL(keyID), chatRequest)
			return strings.Contains(answer.body, code)
		}
	}
	assert.Eventually(t, refusedWith(slow.keyID, "rate_limit_exceeded"), waitFor, tick, "held to its rate")
	assert.Eventually(t, refusedWith(poor.keyID, "budget_exceeded"), waitFor, tick, "held to its budget")
}

// TestE2E_OnlyServicesCallForATeam: a team's own key, or none, does not
// open the internal API, and the service token does not open the public one.
func TestE2E_OnlyServicesCallForATeam(t *testing.T) {
	t.Parallel()
	issued, err := teamManager.issue("e2e-curious", teamLimits{rps: 100, burst: 100}, nil)
	require.NoError(t, err)
	waitForKey(t, serviceURL, issued.plaintext)

	for name, token := range map[string]string{"its own key": issued.plaintext, "no token": ""} {
		refused := doAs(t, token, http.MethodPost, internalChatURL(issued.keyID), chatRequest)
		assert.Equal(t, http.StatusUnauthorized, refused.code, name)
		assert.Contains(t, refused.body, "invalid_service_token", name)
	}
	public := doAs(t, testServiceToken, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	assert.Equal(t, http.StatusUnauthorized, public.code)
	unknown := doAs(t, testServiceToken, http.MethodPost, internalChatURL(uuid.NewString()), chatRequest)
	assert.Equal(t, http.StatusForbidden, unknown.code)
}
