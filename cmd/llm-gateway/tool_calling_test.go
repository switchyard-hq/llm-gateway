//go:build e2e

package main_test

// Tool calling end to end: the same conversation works on every provider,
// whole and streamed, and goes on when it fails over from one to another.
// The fake provider refuses what the real ones refuse (internal/mock/llm).

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// toolQuestion is what the user asks; the fake provider calls every tool with it.
	toolQuestion = "weather in Paris?"
	// offeredTools is the "tools" of every request.
	offeredTools = `[{"type":"function","function":{"name":"get_weather","description":"Current weather.",` +
		`"parameters":{"type":"object","properties":{"text":{"type":"string"}}}}},` +
		`{"type":"function","function":{"name":"get_time"}}]`
)

// toolAnswer is an assistant message, as a client keeps it to send it back.
type toolAnswer struct {
	Role         string           `json:"role"`
	Content      *string          `json:"content"`
	ToolCalls    []map[string]any `json:"tool_calls,omitempty"`
	finishReason string
	provider     string
}

// startToolGateway starts a gateway over all three provider APIs, with a
// chain per API and one that falls back from each API to the next. It
// returns the base URL and each API's fake provider.
func startToolGateway(t *testing.T) (string, map[string]string) {
	t.Helper()
	mocks := map[string]string{"gemini": startMock(t), "anthropic": startMock(t), "openai": startMock(t)}
	entries := map[string]string{
		"gemini":    "{provider: gemini, model: gemini-3.6-flash}",
		"anthropic": "{provider: anthropic, model: claude-sonnet-5-6}",
		"openai":    "{provider: openai, model: gpt-5.6-terra}",
	}
	port := freePort(t)
	var config strings.Builder
	config.WriteString("service:\n  name: llm-gateway-e2e\nrouting:\n  backoff_base: 1ms\n  backoff_max: 1ms\n" +
		sharedServicesConfig() + "providers:\n" +
		"  - {name: gemini, type: gemini, base_url: " + mocks["gemini"] + ", api_key_env: GEMINI_KEY}\n" +
		"  - {name: anthropic, type: anthropic, base_url: " + mocks["anthropic"] + ", api_key_env: ANTHROPIC_KEY}\n" +
		"  - {name: openai, type: openai, base_url: " + mocks["openai"] + "/v1, api_key_env: OPENAI_KEY}\n" +
		"model:\n  attempt_timeout: 5s\n  chain:\n" +
		"    - " + entries["gemini"] + "\n    - " + entries["anthropic"] + "\n    - " + entries["openai"] + "\n" +
		"model_aliases:\n")
	for alias, entry := range entries {
		config.WriteString("  only-" + alias + ":\n    attempt_timeout: 5s\n    chain:\n      - " + entry + "\n")
	}
	config.WriteString("server:\n  port: " + port + "\n  drain_timeout: 1s\n")
	return startService(t, port, writeConfig(t, config.String()), testEnv, io.Discard), mocks
}

// askWithTools sends messages with the tools and reads the answer, putting
// a streamed one together as an OpenAI client does.
func askWithTools(t *testing.T, baseURL, model string, stream bool, messages ...any) toolAnswer {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"model": model, "stream": stream, "tools": json.RawMessage(offeredTools), "messages": messages,
	})
	require.NoError(t, err)
	response := chat(t, baseURL, string(body))
	require.Equal(t, http.StatusOK, response.code, response.body)
	var answer toolAnswer
	if stream {
		answer = joinStream(t, response.body)
	} else {
		var whole struct {
			Choices []struct {
				Message      toolAnswer `json:"message"`
				FinishReason string     `json:"finish_reason"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal([]byte(response.body), &whole))
		answer = whole.Choices[0].Message
		answer.finishReason = whole.Choices[0].FinishReason
	}
	answer.provider = response.header.Get("X-Switchyard-Provider")
	return answer
}

// joinStream adds up the chunks of a streamed answer.
func joinStream(t *testing.T, body string) toolAnswer {
	t.Helper()
	answer := toolAnswer{Role: "assistant"}
	var text strings.Builder
	data := events(body)
	require.Equal(t, "[DONE]", data[len(data)-1])
	for _, event := range data[:len(data)-1] {
		var chunk struct {
			Choices []struct {
				Delta        toolAnswer `json:"delta"`
				FinishReason string     `json:"finish_reason"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal([]byte(event), &chunk))
		require.Len(t, chunk.Choices, 1, event)
		if content := chunk.Choices[0].Delta.Content; content != nil {
			text.WriteString(*content)
		}
		for _, piece := range chunk.Choices[0].Delta.ToolCalls {
			index := int(piece["index"].(float64))
			delete(piece, "index")
			if index == len(answer.ToolCalls) {
				answer.ToolCalls = append(answer.ToolCalls, piece)
				continue
			}
			call := answer.ToolCalls[index]
			function, more := call["function"].(map[string]any), piece["function"].(map[string]any)
			function["arguments"] = function["arguments"].(string) + more["arguments"].(string)
			if extra, ok := piece["extra_content"]; ok {
				call["extra_content"] = extra
			}
		}
		answer.finishReason = chunk.Choices[0].FinishReason
	}
	answer.Content = new(text.String())
	return answer
}

// runTools checks the answer calls both tools with the question, and
// returns the tool messages with their results.
func runTools(t *testing.T, answer toolAnswer) (weather, time map[string]any) {
	t.Helper()
	require.Equal(t, "tool_calls", answer.finishReason)
	require.Len(t, answer.ToolCalls, 2)
	results := make([]map[string]any, 2)
	for index, name := range []string{"get_weather", "get_time"} {
		call := answer.ToolCalls[index]
		function, ok := call["function"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "function", call["type"])
		assert.Equal(t, name, function["name"])
		assert.JSONEq(t, `{"text":"`+toolQuestion+`"}`, function["arguments"].(string))
		results[index] = map[string]any{"role": "tool", "tool_call_id": call["id"], "content": name + " result"}
	}
	return results[0], results[1]
}

// TestE2E_ToolCallingOnEveryProvider: the same requests get the same tool
// calls, and then the same answer, from each provider.
func TestE2E_ToolCallingOnEveryProvider(t *testing.T) {
	t.Parallel()
	baseURL, _ := startToolGateway(t)
	question := map[string]any{"role": "user", "content": toolQuestion}
	for _, api := range []string{"gemini", "anthropic", "openai"} {
		for name, stream := range map[string]bool{"whole": false, "streamed": true} {
			t.Run(api+" "+name, func(t *testing.T) {
				t.Parallel()
				called := askWithTools(t, baseURL, "only-"+api, stream, question)
				assert.Equal(t, api, called.provider)
				weather, time := runTools(t, called)

				answer := askWithTools(t, baseURL, "only-"+api, stream, question, called, time, weather)

				assert.Equal(t, "stop", answer.finishReason)
				assert.Contains(t, *answer.Content, "get_weather result")
				assert.Contains(t, *answer.Content, "get_time result")
			})
		}
	}
}

// TestE2E_ToolCallingSurvivesFailover: one provider calls the tools, goes
// down, and the next in the chain answers from the results; then the
// conversation, tool calls of two providers in it, goes on with the third.
func TestE2E_ToolCallingSurvivesFailover(t *testing.T) {
	t.Parallel()
	for name, stream := range map[string]bool{"whole": false, "streamed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			baseURL, mocks := startToolGateway(t)
			messages := []any{map[string]any{"role": "user", "content": toolQuestion}}
			step := func(wantProvider string) toolAnswer {
				answer := askWithTools(t, baseURL, "", stream, messages...)
				require.Equal(t, wantProvider, answer.provider)
				messages = append(messages, answer)
				return answer
			}

			weather, time := runTools(t, step("gemini"))
			messages = append(messages, weather, time)
			addFault(t, mocks["gemini"], `{"status":503}`)
			assert.Contains(t, *step("anthropic").Content, "get_weather result", "from the calls Gemini made")

			messages = append(messages, map[string]any{"role": "user", "content": toolQuestion})
			weather, time = runTools(t, step("anthropic"))
			messages = append(messages, weather, time)
			addFault(t, mocks["anthropic"], `{"status":503}`)
			assert.Contains(t, *step("openai").Content, "get_time result", "from the calls Claude made")
		})
	}
}

// TestE2E_ToolChoiceNone: tools offered but not to be called now.
func TestE2E_ToolChoiceNone(t *testing.T) {
	t.Parallel()
	baseURL, _ := startToolGateway(t)
	for _, api := range []string{"gemini", "anthropic", "openai"} {
		answer := chat(t, baseURL, `{"model":"only-`+api+`","tool_choice":"none","tools":`+offeredTools+
			`,"messages":[{"role":"user","content":"hi"}]}`)
		require.Equal(t, http.StatusOK, answer.code, answer.body)
		assert.Contains(t, answer.body, `"finish_reason":"stop"`, api)
	}
}

// TestE2E_ToolCallingRejectsInvalidRequests: what some provider could not
// honour is refused, whichever would have answered.
func TestE2E_ToolCallingRejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	const (
		hiMessages = `"messages":[{"role":"user","content":"hi"}]`
		called     = `{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_time"}}]}`
	)
	for name, testCase := range map[string]struct{ body, names string }{
		"unnamed tool": {`{"tools":[{"type":"function"}],` + hiMessages + `}`, "tools[0]"},
		"a forced call": {
			`{"tools":` + offeredTools + `,"tool_choice":"required",` + hiMessages + `}`,
			"tool_choice",
		},
		"one call at a time":      {`{"parallel_tool_calls":false,` + hiMessages + `}`, "parallel_tool_calls"},
		"a result of no call":     {`{"messages":[{"role":"tool","tool_call_id":"call_1","content":"x"}]}`, "tool_call_id"},
		"a call with no result":   {`{"messages":[` + called + `]}`, "tool call"},
		"a message in the middle": {`{"messages":[` + called + `,{"role":"user","content":"hi"}]}`, "messages[1]"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			answer := chat(t, serviceURL, testCase.body)
			assert.Equal(t, http.StatusBadRequest, answer.code, answer.body)
			assert.Contains(t, answer.body, `"code":"invalid_request"`)
			assert.Contains(t, answer.body, testCase.names)
		})
	}
}
