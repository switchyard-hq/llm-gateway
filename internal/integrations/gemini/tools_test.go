package gemini

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// toolResponse calls two tools at once: Gemini signs only the first call,
// and gives an ID only sometimes.
const toolResponse = `{"responseId":"r1","candidates":[{"content":{"role":"model","parts":[` +
	`{"text":"hmm","thought":true},{"text":"Let me look."},` +
	`{"functionCall":{"id":"fc1","name":"get_weather","args":{"city":"Paris"}},"thoughtSignature":"c2lnLTE="},` +
	`{"functionCall":{"name":"get_time"}}]},"finishReason":"STOP"}],` +
	`"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":3}}`

// askWithTools is a first question, with two tools to answer it with.
func askWithTools() chat.Request {
	request := sayHi()
	schema := json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)
	request.Tools = []chat.Tool{
		{Name: "get_weather", Description: "Current weather in a city.", Parameters: schema},
		{Name: "get_time", Parameters: json.RawMessage(`{"type":"object"}`)},
	}
	return request
}

func asJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	return string(encoded)
}

func TestChat_OffersToolsAndReadsCalls(t *testing.T) {
	t.Parallel()
	client, captured := fakeGemini(t, toolResponse)

	answer, err := client.Chat(t.Context(), askWithTools())

	require.NoError(t, err)
	body := (<-captured).body
	assert.JSONEq(t, `[{"functionDeclarations":[
		{"name":"get_weather","description":"Current weather in a city.",
		 "parametersJsonSchema":{"type":"object","properties":{"city":{"type":"string"}}}},
		{"name":"get_time","description":"get_time","parametersJsonSchema":{"type":"object"}}]}]`,
		asJSON(t, body["tools"]), "Gemini insists on a description")
	assert.NotContains(t, body, "toolConfig", "the model decides")
	assert.Equal(t, chat.FinishToolCalls, answer.FinishReason, "Gemini says STOP")
	assert.Equal(t, "Let me look.", answer.Content)
	require.Len(t, answer.ToolCalls, 2)
	assert.Equal(t, "fc1", answer.ToolCalls[0].ID)
	assert.JSONEq(t, `{"city":"Paris"}`, answer.ToolCalls[0].Arguments)
	assert.True(t, chat.ValidToolCallID(answer.ToolCalls[1].ID), "an ID of our own")
	assert.Equal(t, "{}", answer.ToolCalls[1].Arguments)
	assert.Empty(t, answer.ToolCalls[1].State)
}

func TestChat_ToolChoiceNone(t *testing.T) {
	t.Parallel()
	client, captured := fakeGemini(t, okResponse)
	request := askWithTools()
	request.ToolChoice = chat.ToolChoiceNone

	_, err := client.Chat(t.Context(), request)

	require.NoError(t, err)
	assert.JSONEq(t, `{"functionCallingConfig":{"mode":"NONE"}}`, asJSON(t, (<-captured).body["toolConfig"]))
}

func TestChat_SendsBackCallsAndResults(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct{ state, signature string }{
		"Gemini's own call":       {"gemini:YzJsbkxURT0=", "c2lnLTE="},
		"another provider's call": {"anthropic:W10=", skipSignatureCheck},
		"no state":                {"", skipSignatureCheck},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client, captured := fakeGemini(t, okResponse)
			request := askWithTools()
			request.Messages = append(request.Messages,
				chat.Message{Role: chat.RoleAssistant, ToolCalls: []chat.ToolCall{
					{ID: "fc1", Name: "get_weather", Arguments: `{"city":"Paris"}`, State: testCase.state},
					{ID: "fc2", Name: "get_time"},
				}},
				chat.Message{Role: chat.RoleTool, ToolCallID: "fc2", Content: "noon"},
				chat.Message{Role: chat.RoleTool, ToolCallID: "fc1", Content: "15°C"},
			)

			_, err := client.Chat(t.Context(), request)

			require.NoError(t, err)
			assert.JSONEq(t, `[
				{"role":"user","parts":[{"text":"hi"}]},
				{"role":"model","parts":[
					{"functionCall":{"id":"fc1","name":"get_weather","args":{"city":"Paris"}},
						"thoughtSignature":"`+testCase.signature+`"},
					{"functionCall":{"id":"fc2","name":"get_time","args":{}}}]},
				{"role":"user","parts":[
					{"functionResponse":{"id":"fc1","name":"get_weather","response":{"output":"15°C"}}},
					{"functionResponse":{"id":"fc2","name":"get_time","response":{"output":"noon"}}}]}]`,
				asJSON(t, (<-captured).body["contents"]), "results in the order of the calls")
		})
	}
}

func TestChat_UnusableCallIsRetryable(t *testing.T) {
	t.Parallel()
	const malformed = `{"candidates":[{"content":{},"finishReason":"MALFORMED_FUNCTION_CALL"}]}`
	client, _ := fakeGemini(t, malformed)

	_, err := client.Chat(t.Context(), askWithTools())

	require.ErrorIs(t, err, errUnusableCall)
	assert.True(t, requireProviderError(t, err).Retryable)

	streaming := streamServer(t, []string{malformed})
	chunks, err := streaming.Stream(t.Context(), askWithTools())
	require.NoError(t, err)
	got := collect(chunks)
	require.Len(t, got, 1)
	assert.True(t, requireProviderError(t, got[0].Err).Retryable)
}

func TestStream_ToolCalls(t *testing.T) {
	t.Parallel()
	client := streamServer(t, []string{
		textEvent("Let me look."),
		`{"candidates":[{"content":{"parts":[{"functionCall":{"id":"fc1","name":"get_weather","args":{"city":"Paris"}},` +
			`"thoughtSignature":"c2lnLTE="}]}}]}`,
		`{"candidates":[{"content":{"parts":[{"functionCall":{"id":"fc2","name":"get_time","args":{}}}]}}]}`,
		`{"candidates":[{"content":{"parts":[{"text":""}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":4}}`,
	})

	chunks, err := client.Stream(t.Context(), askWithTools())

	require.NoError(t, err)
	assert.Equal(t, []chat.Chunk{
		{Delta: "Let me look."},
		{ToolCalls: []chat.ToolCallDelta{{
			Index: 0, ID: "fc1", Name: "get_weather", Arguments: `{"city":"Paris"}`, State: "gemini:YzJsbkxURT0=",
		}}},
		{ToolCalls: []chat.ToolCallDelta{{Index: 1, ID: "fc2", Name: "get_time", Arguments: `{}`}}},
		{FinishReason: chat.FinishToolCalls, Usage: &chat.Usage{PromptTokens: 4}},
	}, collect(chunks))
}
