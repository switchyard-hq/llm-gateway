//go:build e2e

package main_test

// Budgets end to end: each call charged to its team's month in Valkey,
// refused once the budget is spent, a lost counter reseeded from
// usage-ledger, and degraded mode while Valkey or usage-ledger is down.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/switchyard-hq/llm-gateway/internal/infra/valkey/valkeytest"
)

// duplicateWait is how long usageEventCounts keeps reading once it has
// seen every wanted event, to catch a second copy of one.
const duplicateWait = time.Second

// readUsageEvents reads the usage topic from its start until it has an
// event for each request ID in want (and duplicateWait more), and returns
// every copy of them, by request ID.
func readUsageEvents(t *testing.T, want ...string) map[string][]map[string]any {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(kafkaBroker), kgo.ConsumeTopics(usageTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	wanted := map[string]bool{}
	for _, id := range want {
		wanted[id] = true
	}
	events := map[string][]map[string]any{}
	read := func(fetches kgo.Fetches) {
		fetches.EachRecord(func(record *kgo.Record) {
			id := requestIDOf(record)
			if !wanted[id] {
				return
			}
			var payload map[string]any
			require.NoError(t, json.Unmarshal(record.Value, &payload))
			assert.Equal(t, payload["team_id"], string(record.Key), "keyed by team")
			events[id] = append(events[id], payload)
		})
	}
	for len(events) < len(want) {
		fetches := consumer.PollFetches(ctx)
		require.NoError(t, ctx.Err(), "events seen so far: %v", events)
		read(fetches)
	}
	more, stop := context.WithTimeout(ctx, duplicateWait)
	defer stop()
	for more.Err() == nil {
		read(consumer.PollFetches(more))
	}
	return events
}

// requestIDOf is the request_id header of a usage record; a record may
// also carry trace context (traceparent) when its instance traces.
func requestIDOf(record *kgo.Record) string {
	for _, header := range record.Headers {
		if header.Key == "request_id" {
			return string(header.Value)
		}
	}
	return ""
}

// usageEvents is the one usage event of each request ID in want.
func usageEvents(t *testing.T, want ...string) map[string]map[string]any {
	t.Helper()
	events := map[string]map[string]any{}
	for id, copies := range readUsageEvents(t, want...) {
		require.Len(t, copies, 1, "one usage event per call")
		events[id] = copies[0]
	}
	return events
}

// usageEventCounts is how many usage events each request ID in want has.
func usageEventCounts(t *testing.T, want ...string) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for id, copies := range readUsageEvents(t, want...) {
		counts[id] = len(copies)
	}
	return counts
}

// costOf is what the call that got answer cost, from its usage event.
func costOf(t *testing.T, answer reply) int64 {
	t.Helper()
	id := answer.header.Get("X-Request-ID")
	return int64(usageEvents(t, id)[id]["cost_micros"].(float64))
}

// openValkey connects to the shared Valkey, to read and change counters.
func openValkey(t *testing.T) *redis.Client {
	t.Helper()
	store := redis.NewClient(&redis.Options{Addr: valkeyAddr, Username: valkeytest.User, Password: testValkeyPassword})
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// spendCounter is the Valkey key of a team's spend this month.
func spendCounter(teamID string) string {
	return "spend:{" + teamID + "}:" + time.Now().UTC().Format(monthLayout)
}

// monthSpend reads a team's spend counter for this month from Valkey.
func monthSpend(t *testing.T, teamID string) int64 {
	t.Helper()
	value, err := openValkey(t).Get(t.Context(), spendCounter(teamID)).Result()
	require.NoError(t, err)
	spent, err := strconv.ParseInt(value, 10, 64)
	require.NoError(t, err)
	return spent
}

// TestE2E_ACallIsChargedToItsTeamAndRecorded: a team with budget gets its
// answer, whole or streamed; each call's real cost lands in the team's
// month in Valkey, and a usage event per call on Kafka carries the same
// cost, the request ID and who called.
func TestE2E_ACallIsChargedToItsTeamAndRecorded(t *testing.T) {
	t.Parallel()
	teamID, key := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})

	whole := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	require.Equal(t, http.StatusOK, whole.code, whole.body)
	streamed := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", streamRequest)
	require.Equal(t, http.StatusOK, streamed.code, streamed.body)
	wholeID, streamedID := whole.header.Get("X-Request-ID"), streamed.header.Get("X-Request-ID")

	events := usageEvents(t, wholeID, streamedID)
	var charged float64
	for id, wantStreamed := range map[string]bool{wholeID: false, streamedID: true} {
		event := events[id]
		assert.Equal(t, teamID, event["team_id"])
		assert.NotEmpty(t, event["key_id"])
		assert.NotEmpty(t, event["event_id"], "each event has its own ID")
		assert.Equal(t, "gemini-primary", event["provider"])
		assert.InDelta(t, 200, event["status"], 0)
		assert.Equal(t, wantStreamed, event["streamed"])
		assert.Equal(t, false, event["usage_estimated"])
		assert.Positive(t, event["prompt_tokens"])
		assert.Positive(t, event["cost_micros"])
		charged += event["cost_micros"].(float64)
	}
	// A stream settles just after its last chunk: wait for both charges.
	require.Eventually(t, func() bool { return float64(monthSpend(t, teamID)) == charged }, waitFor, tick,
		"the counter holds the real costs, not the reservations")
}

// TestE2E_ATeamOverItsBudgetIsRefused: a call that could cost more than the
// team has left is refused before any provider is called, with 429
// budget_exceeded, and nothing is charged.
func TestE2E_ATeamOverItsBudgetIsRefused(t *testing.T) {
	t.Parallel()
	// The chain's most expensive answer is 2048 tokens at $2 per million:
	// about 4,100 micro-dollars, more than this team's budget.
	teamID, key := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1000})

	refused := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	assert.Equal(t, http.StatusTooManyRequests, refused.code, refused.body)
	assert.Contains(t, refused.body, `"code":"budget_exceeded"`)
	assert.Zero(t, monthSpend(t, teamID))

	// A smaller max_tokens fits: 100 tokens at $2 per million is 200 micros.
	small := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions",
		`{"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`)
	assert.Equal(t, http.StatusOK, small.code, small.body)
}

// TestE2E_TheBudgetCheckUsesTheNamedChain: a call is held against the budget
// at the prices of the chain its model names, so a team that can afford the
// default chain is still refused a costlier one.
func TestE2E_TheBudgetCheckUsesTheNamedChain(t *testing.T) {
	t.Parallel()
	// 2048 output tokens cost about 4,100 micros on the default chain and
	// 41,000 on smart.
	_, key := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 10_000})

	refused := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions",
		`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`)
	assert.Equal(t, http.StatusTooManyRequests, refused.code, refused.body)
	assert.Contains(t, refused.body, `"code":"budget_exceeded"`)

	affordable := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	assert.Equal(t, http.StatusOK, affordable.code, affordable.body)
}

// TestE2E_AMonthStartsFromWhatUsageLedgerRecorded: a team's first call of
// the month, on a counter Valkey does not have (new, expired, or lost with
// Valkey's data), seeds it from usage-ledger's month-to-date spend, so
// earlier spend still counts against the budget.
func TestE2E_AMonthStartsFromWhatUsageLedgerRecorded(t *testing.T) {
	t.Parallel()
	const recorded = 5000
	teamID, key := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})
	usageLedger.setMonthSpend(teamID, recorded)

	first := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	require.Equal(t, http.StatusOK, first.code, first.body)
	firstCost := costOf(t, first)
	assert.Equal(t, recorded+firstCost, monthSpend(t, teamID), "seeded from usage-ledger, then charged")

	// The counter is lost; usage-ledger has since recorded the first call.
	require.NoError(t, openValkey(t).Del(t.Context(), spendCounter(teamID)).Err())
	usageLedger.setMonthSpend(teamID, recorded+firstCost)
	second := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", chatRequest)
	require.Equal(t, http.StatusOK, second.code, second.body)
	assert.Equal(t, recorded+firstCost+costOf(t, second), monthSpend(t, teamID), "reseeded, then charged")
}

// TestE2E_CallsMadeWithoutABudgetStillCount: a team whose budget is removed
// for a while is not limited, but what it spends meanwhile, whole or
// streamed, still lands in its month, so a budget set again later in the
// month starts from everything the team spent.
func TestE2E_CallsMadeWithoutABudgetStillCount(t *testing.T) {
	t.Parallel()
	// Enough for a 100-token answer (about 200 micros), not for the chain's
	// 2048 (about 4,100).
	const budget = 1000
	teamID, key := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: budget})
	call := func(body string) reply {
		return doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", body)
	}
	limited := call(`{"max_tokens":100,"messages":[{"role":"user","content":"hi"}]}`)
	require.Equal(t, http.StatusOK, limited.code, limited.body)
	require.Equal(t, http.StatusTooManyRequests, call(chatRequest).code, "the budget is enforced")

	require.NoError(t, teamManager.setBudget(teamID, 0))
	var whole reply
	require.Eventually(t, func() bool {
		whole = call(chatRequest)
		return whole.code == http.StatusOK
	}, waitFor, tick, "the budget is gone")
	streamed := call(streamRequest)
	require.Equal(t, http.StatusOK, streamed.code, streamed.body)

	spent := costOf(t, limited) + costOf(t, whole) + costOf(t, streamed)
	require.Eventually(t, func() bool { return monthSpend(t, teamID) == spent }, waitFor, tick,
		"the month holds the calls made without a budget")
}

// TestScenario_S2_RunawayJobStoppedAtBudget: a job calling in a loop is
// refused with 429 budget_exceeded once its team's budget is spent, and
// stays refused; the team is never charged more than its budget.
func TestScenario_S2_RunawayJobStoppedAtBudget(t *testing.T) {
	t.Parallel()
	const budget = 2000
	teamID, key := newTeamKey(t, teamLimits{rps: 1000, burst: 1000, budgetMicros: budget})
	// max_tokens 100 reserves about 200 micros a call; each settles at its
	// real, smaller cost, so the loop spends the budget over a few dozen calls.
	small := `{"max_tokens":100,"messages":[{"role":"user","content":"again"}]}`

	answered := 0
	var refused reply
	for range 500 {
		answer := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", small)
		if answer.code != http.StatusOK {
			refused = answer
			break
		}
		answered++
	}
	require.Equal(t, http.StatusTooManyRequests, refused.code, "stopped within 500 calls: %s", refused.body)
	assert.Contains(t, refused.body, `"code":"budget_exceeded"`)
	assert.Positive(t, answered)
	assert.LessOrEqual(t, monthSpend(t, teamID), int64(budget), "never charged more than the budget")
	again := doAs(t, key, http.MethodPost, serviceURL+"/v1/chat/completions", small)
	assert.Equal(t, http.StatusTooManyRequests, again.code, "it stays refused")
}

// TestScenario_ValkeyOutageBudgetDegraded: when Valkey goes down, an
// instance keeps answering a team whose month it already knows, spending
// from its share of what was left, and reports itself degraded; a team it
// knows nothing about is refused with 503 budget_unavailable instead of
// being let through unchecked.
func TestScenario_ValkeyOutageBudgetDegraded(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), containerTimeout)
	defer cancel()
	store, err := valkeytest.Start(ctx, 0, testValkeyPassword)
	require.NoError(t, err)
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), containerTimeout)
		defer stopCancel()
		_ = store.Stop(stopCtx)
	})
	port := freePort(t)
	replica := startService(t, port, instanceConfig(t, instance{port: port, llmURL: startMock(t), valkeyAddr: store.Addr}),
		testEnv, io.Discard)

	_, known := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})
	_, unknown := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})
	call := func(key string) reply {
		return doAs(t, key, http.MethodPost, replica+"/v1/chat/completions", chatRequest)
	}
	waitForKey(t, replica, known)
	waitForKey(t, replica, unknown)
	require.Equal(t, http.StatusOK, call(known).code, "the replica has seen the known team's month")

	require.NoError(t, store.Stop(ctx))
	degraded := call(known)
	assert.Equal(t, http.StatusOK, degraded.code, degraded.body)
	refused := call(unknown)
	assert.Equal(t, http.StatusServiceUnavailable, refused.code, refused.body)
	assert.Contains(t, refused.body, `"code":"budget_unavailable"`)
	assert.Contains(t, do(t, http.MethodGet, replica+"/metrics", "").body, "switchyard_budget_degraded 1")
}

// TestBudget_DegradedWhileUsageLedgerIsDown (RF3): while usage-ledger is
// down, a team whose month Valkey already counts is served as usual, and a
// team whose month must first be seeded from usage-ledger is refused with
// 503 budget_unavailable, never let through unchecked. Once usage-ledger
// is back, the month is seeded and the team served.
func TestBudget_DegradedWhileUsageLedgerIsDown(t *testing.T) {
	t.Parallel()
	ledgerPort := freePort(t)
	ledger, err := startFakeUsageLedger("127.0.0.1:" + ledgerPort)
	require.NoError(t, err)
	port := freePort(t)
	replica := startService(t, port, instanceConfig(t, instance{
		port: port, llmURL: startMock(t), usageLedgerURL: ledger.URL(),
	}), testEnv, io.Discard)
	_, counted := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})
	unseededID, unseeded := newTeamKey(t, teamLimits{rps: 100, burst: 100, budgetMicros: 1_000_000})
	call := func(key string) reply {
		return doAs(t, key, http.MethodPost, replica+"/v1/chat/completions", chatRequest)
	}
	waitForKey(t, replica, counted)
	waitForKey(t, replica, unseeded)
	require.Equal(t, http.StatusOK, call(counted).code, "the counted team's month is now in Valkey")

	ledger.close()
	assert.Equal(t, http.StatusOK, call(counted).code, "a counted month needs no usage-ledger")
	refused := call(unseeded)
	assert.Equal(t, http.StatusServiceUnavailable, refused.code, refused.body)
	assert.Contains(t, refused.body, `"code":"budget_unavailable"`)
	assert.Contains(t, do(t, http.MethodGet, replica+"/metrics", "").body, "switchyard_budget_degraded 1")

	restarted, err := startFakeUsageLedger("127.0.0.1:" + ledgerPort)
	require.NoError(t, err)
	t.Cleanup(restarted.close)
	restarted.setMonthSpend(unseededID, 700)
	served := call(unseeded)
	require.Equal(t, http.StatusOK, served.code, served.body)
	assert.Equal(t, 700+costOf(t, served), monthSpend(t, unseededID), "seeded once usage-ledger is back")
	assert.Contains(t, do(t, http.MethodGet, replica+"/metrics", "").body, "switchyard_budget_degraded 0")
}
