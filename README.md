# Switchyard LLM gateway

**One OpenAI-compatible endpoint in front of every LLM provider.** The LLM gateway is the [Switchyard](https://github.com/switchyard-hq/switchyard-platform) service teams call for chat completions: it checks the team's API key, holds the team to its rate limit and monthly budget, sends the call along a model chain with retries, circuit breakers and fallback across providers, and publishes a usage event for every call.

[![Quality checks](https://github.com/switchyard-hq/llm-gateway/actions/workflows/quality-checks.yml/badge.svg)](https://github.com/switchyard-hq/llm-gateway/actions/workflows/quality-checks.yml)
[![Quality Gate](https://sonarcloud.io/api/project_badges/measure?project=switchyard-hq_llm-gateway&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=switchyard-hq_llm-gateway)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=switchyard-hq_llm-gateway&metric=coverage)](https://sonarcloud.io/summary/new_code?id=switchyard-hq_llm-gateway)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

## Where it sits

```text
edge (/v1/) ──▶ llm-gateway ──▶ Gemini, OpenAI-compatible, Anthropic providers
knowledge-base, agent-runner ──POST /internal/v1/keys/{key_id}/chat/completions──▶ llm-gateway
llm-gateway ──GET /internal/v1/key-snapshot──▶ team-manager
team-manager ──(Kafka: switchyard.tenancy.v1)──▶ llm-gateway          reload keys now
llm-gateway ──GET /internal/v1/teams/{id}/month-spend──▶ usage-ledger  seed a month's budget counter
llm-gateway ──(Kafka: switchyard.usage.v1)──▶ usage-ledger
llm-gateway ◀──▶ Valkey                                                rate limit buckets, budget counters
```

It talks to the other services only through these contracts, whose canonical copies live in the switchyard-platform repo's [`contracts/`](https://github.com/switchyard-hq/switchyard-platform/tree/main/contracts); `resources/contracts/` holds this service's copies, and CI fails if they drift (`make check-contracts`).

| Contract | Role |
|---|---|
| `http/team-manager-internal.v1.yaml` | calls, to load the active keys |
| `events/tenancy-event.v1.json` | consumes, as a signal to reload the keys |
| `http/llm-gateway-internal.v1.yaml` | serves, for other services that call for a team |
| `http/usage-ledger-internal.v1.yaml` | calls, to seed a team's month |
| `events/usage-event.v1.json` | publishes, one per call, keyed by team ID |

## What it does

| | Behaviour | Proven by |
|---|---|---|
| Chat completions | `POST /v1/chat/completions`, whole or streamed (SSE), over Gemini, OpenAI-compatible and Anthropic providers | `TestE2E_ChatCompletion`, `TestScenario_S7_NewProviderByConfig` |
| Model aliases | A request's `model` picks a chain by its alias, such as `fast` or `smart`; no model, or any other name, takes the default chain. The call is held to the budget and charged at that chain's prices | `TestE2E_TheModelNamesTheChain`, `TestE2E_TheBudgetCheckUsesTheNamedChain` |
| Tool calling | `tools` in OpenAI's format; the model's calls come back the same from every provider, whole or streamed, and a conversation goes on after it fails over from one provider to another | `TestE2E_ToolCallingOnEveryProvider`, `TestE2E_ToolCallingSurvivesFailover` |
| Failover | Retries, backoff and circuit breakers along the model chain; a quota error moves on to the next entry, a broken stream ends cleanly | `TestScenario_S1_*`, `TestScenario_S5_*`, `TestScenario_S8_*` |
| Team keys | Only active keys of team-manager's snapshot are served; a revoked or expired key is refused within about a second, on every replica | `TestE2E_GatewayAcceptsOnlyActiveKeys`, `TestScenario_S4_*`, `TestScenario_ExpiredKeyRejected` |
| Calls for a team | Another service, such as an agent run that outlives the team's request, calls with the service token and the ID of the team's key, never the key. The team's limits and budget apply; revoking the key stops the work | `TestE2E_AServiceCallsForATeam`, `TestE2E_CallsForATeamKeepItsLimits`, `TestE2E_OnlyServicesCallForATeam` |
| Rate limits | Each team held to its rate and burst, buckets shared by every replica in Valkey | `TestE2E_RateLimitHoldsATeamToItsBurst`, `TestScenario_S3_*` |
| Budgets | A call that could cost more than the team has left is refused with 429 `budget_exceeded`; each call's real cost is charged to the team's month in Valkey, also while the team has no budget, so one set later in the month starts from all it spent | `TestE2E_ATeamOverItsBudgetIsRefused`, `TestE2E_CallsMadeWithoutABudgetStillCount`, `TestScenario_S2_*` |
| Usage events | One event per call on Kafka, with its tokens, cost and request ID, sent even through a graceful shutdown | `TestE2E_ACallIsChargedToItsTeamAndRecorded`, `TestScenario_GracefulShutdownDropsNothing` |

## When another service is down

| Down | What the gateway does | Proven by |
|---|---|---|
| team-manager, at startup | Alive but not ready; callers get 503 with `Retry-After: 1`; ready as soon as team-manager answers | `TestTeamKeys_GatewayBecomesReadyWhenTeamManagerComesUp` |
| team-manager, later | Stays ready and serves the keys of its last snapshot, retrying every `access.keys_poll_interval` | `TestTeamKeys_LastSnapshotServesWhileTeamManagerIsDown` |
| usage-ledger | Months already counted in Valkey are served as usual; a month that must first be seeded is refused with 503 `budget_unavailable`, never served unchecked | `TestBudget_DegradedWhileUsageLedgerIsDown` |
| Valkey | Each replica spends from its share of what its teams had left (`budget.gateway_replicas`) and reports `switchyard_budget_degraded 1`; a team it knows nothing about is refused with 503 | `TestScenario_ValkeyOutageBudgetDegraded` |
| Kafka | Usage events wait in the client's buffer, which retries; only a full buffer drops events, counted in `switchyard_usage_events_dropped_total` | `internal/infra/usagepublisher` |

## API

| Route | Auth | Use |
|---|---|---|
| `POST /v1/chat/completions` | team key | an OpenAI-style chat completion; `model` picks an alias, `"stream": true` for SSE |
| `POST /internal/v1/keys/{key_id}/chat/completions` | service token | the same, for the team of that key; never routed by the edge |
| `GET /health`, `GET /ready` | none | liveness; readiness (the key snapshot is loaded) |
| `GET /metrics` | none | Prometheus metrics (`switchyard_requests_*`, `switchyard_budget_*`, `switchyard_breaker_state`, ...); never routed by the edge |
| `GET /openapi.yaml`, `GET /docs` | none | the spec, generated from code (`make docs`), and Swagger UI |

### Tool calling

Offer functions in `tools`. When the answer's `finish_reason` is `tool_calls`, run them and ask again with the same messages, the assistant's message **as it came**, and one `tool` message with each result:

```json
{"model": "smart",
 "tools": [{"type": "function", "function": {"name": "get_weather", "description": "Current weather in a city.",
   "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]}}}],
 "messages": [
   {"role": "user", "content": "Do I need a coat in Paris?"},
   {"role": "assistant", "content": null, "tool_calls": [{"id": "call_1", "type": "function",
     "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"},
     "extra_content": {"switchyard": {"state": "gemini:..."}}}]},
   {"role": "tool", "tool_call_id": "call_1", "content": "15°C, rain"}]}
```

- The gateway only passes calls on; the client runs them. Check the arguments first: a model can get them wrong.
- Run calls only when `finish_reason` is `tool_calls`; with `length` they may be cut short.
- Keep `extra_content` on the calls. It is what the provider wants back, such as Claude's encrypted reasoning or Gemini's signature. Without it, or after a failover, the conversation still works, but the model starts its reasoning afresh.
- Send the same `tools` each time. Changing them, or earlier messages, also loses that reasoning.
- What some provider cannot do gets a 400, so a request never works on one and fails on another: `tool_choice` other than `auto` and `none`, `parallel_tool_calls: false`, `strict: true`, and `functions`.
- OpenAI's newer models refuse tools on this API unless reasoning is off. The gateway then turns it off for that model's requests with tools; `reasoning_effort` does not count there.

## Configuration

One file per profile, `resources/config/configuration-<profile>.yaml`, picked by `PROFILE` (default `local`) or `-config <path>`: `local` (switchyard-platform's Compose stack), `local-llm` (Ollama first in the chain), `mock-llm` (the mock provider, `cmd/mock-llm`, in place of Gemini: no key needed), `test` (the e2e spec). Secrets come only from the environment variables the file names:

| Variable | Holds |
|---|---|
| `GEMINI_API_KEY` (and any other `providers[].api_key_env`) | a provider's API key |
| `SWITCHYARD_SERVICE_TOKEN` | the token the services share (`internal_api.service_token_env`, `team_manager.service_token_env`, `usage_ledger.service_token_env`) |
| `VALKEY_PASSWORD` | the Valkey password (`valkey.password_env`) |

### Model chains and aliases

`model` is the default chain: the provider and model pairs tried in order. `model_aliases` (optional) adds chains that a request picks by name:

```yaml
model:                # no model in the request, or a name that is no alias
  attempt_timeout: 30s
  chain:
    - { provider: gemini, model: gemini-3.5-flash-lite, max_output_tokens: 2048 }
model_aliases:
  smart:              # "model": "smart"
    attempt_timeout: 30s
    chain:
      - { provider: gemini, model: gemini-3.6-flash, max_output_tokens: 2048 }
      - { provider: gemini, model: gemini-3.5-flash-lite, max_output_tokens: 2048 }
```

```sh
curl localhost:8080/v1/chat/completions -H "Authorization: Bearer $KEY" \
  -d '{"model":"smart","messages":[{"role":"user","content":"Find the bug in this code: ..."}]}'
```

- The caller chooses; the gateway does not judge how hard a prompt is. The `model` in the answer is the one that served it, not the alias.
- Aliases match exactly, case included, so a misspelt one quietly takes the default chain. The startup log lists the aliases loaded (`model_aliases`).
- Every team may use every alias; its monthly budget is what limits a costlier one.
- Give each entry its price (`input_usd_per_1m`, `output_usd_per_1m`): an entry without one costs nothing, so it never uses up a budget.

## Development

Go 1.27 and Docker (for integration, e2e and load tests). `make help` lists every target; the everyday ones:

```sh
make all              # tidy, docs, lint, unit tests, build: everything a PR needs without Docker
make test-integration # Kafka and Valkey adapters against real containers
make test-e2e         # the real service, as main.go wires it, over Kafka, Valkey and fake services
make cover            # unit, integration and e2e coverage merged; fails under 80%
make docker           # the image, failing over its 15 MB budget
```

The e2e spec (`cmd/llm-gateway/*_test.go`) runs team-manager and usage-ledger as fakes of their internal APIs (in `main_test.go`), answering in the contracts' shapes; the fake team-manager publishes contract-checked tenancy events, so the gateway's own clients and its tenancy feed are exercised end to end.

Layout: `cmd/llm-gateway` (composition root and the e2e spec), `internal/domain/{chat,policy,budget,usage,tenancy}`, `internal/app/{access,completion,provider,routing,spending}`, `internal/infra/{rest,sse,providerhttp,metrics,valkey,tenancyfeed,usagepublisher}`, `internal/integrations/{anthropic,gemini,openaicompat}` (providers) and `{teammanager,usageledger}` (other Switchyard services), `internal/mock/llm` (the fake provider; `cmd/mock-llm` serves it on its own, image target `mock-llm`), `resources/` (configs, contract copies). Config, secrets, logging, telemetry and servers come from [go-service-kit](https://github.com/switchyard-hq/go-service-kit).

To run the whole system, use the switchyard-platform repo's Docker Compose stack.

## Load and chaos test

`make test-load` runs `TestLoad_ChaosWindowWithoutClientErrors` (`cmd/llm-gateway/load_test.go`, build tags `e2e,load`). It answers two questions: what does the gateway add to each call, and does a client notice when a provider fails or a replica restarts?

- **The system:** two replicas built from the shipped test profile, sharing one Kafka, Valkey and pair of fake services, like the Compose stack. A small balancer in the test sends each call to a ready replica in turn (it polls `/ready`) and retries once on a refused connection, as the nginx edge does with `proxy_next_upstream`.
- **The providers:** two fake providers (`internal/mock/llm`), the chain's primary and secondary, each taking 50 ms to answer. No real provider is called, so the test is free to run and its numbers don't depend on a provider's latency or quota.
- **The load:** one team sends `LOAD_RATE` calls a second (200 by default) for `LOAD_DURATION` (5 minutes), one in five streamed, on a fixed schedule.
- **The chaos:** from 20% to 40% of the run the primary provider answers every call with 503; at 60% the second replica is stopped gracefully (as SIGTERM does) and started again.
- **Pass:** every call answered (200, streams ended with `[DONE]`), the chaos window included; overhead (`switchyard_gateway_overhead_seconds`, the call's time minus the provider's) p95 under 10 ms; one usage event per answered call on Kafka.

The last full run predates the split into services (2026-12-23, a developer laptop, the replicas and load generator sharing its CPU): 59,722 of 59,722 calls answered, all 11,943 during the provider outage; the restart needed no retry; overhead p50 / p95 / p99 of 4.22 / 8.62 / 24.68 ms. The tail most likely reflects CPU contention and Docker Desktop's VM network on that machine; re-measure on a dedicated host. `LOAD_RATE=50 LOAD_DURATION=30s make test-load` is a quick smoke run.

## License

[Apache 2.0](LICENSE)
