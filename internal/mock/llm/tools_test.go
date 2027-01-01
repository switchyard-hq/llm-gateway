package llm

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTools_RefusesWhatTheRealAPIsRefuse: a gateway that breaks a
// provider's rules must fail against the mock too.
func TestTools_RefusesWhatTheRealAPIsRefuse(t *testing.T) {
	t.Parallel()
	const (
		geminiPath = "/v1beta/models/gemini-3.6-flash:generateContent"
		openAIPath = "/v1/chat/completions"
		claudePath = "/v1/messages"

		geminiAsk    = `{"role":"user","parts":[{"text":"hi"}]},`
		geminiCalled = `{"role":"model","parts":[{"functionCall":{"id":"1","name":"a"},` +
			`"thoughtSignature":"` + geminiSignature + `"}]}`
		openAICalled = `{"role":"assistant","tool_calls":[{"id":"1","function":{"name":"a"}}]}`
		claudeCalled = `{"role":"assistant","content":[{"type":"tool_use","id":"1","name":"a","input":{}}]}`
	)
	for name, testCase := range map[string]struct{ path, body, want string }{
		"Gemini: no signature": {
			geminiPath, `{"contents":[` + geminiAsk + `{"role":"model","parts":[{"functionCall":{"id":"1","name":"a"}}]}]}`,
			errNoSignature.Error(),
		},
		"Gemini: no result": {
			geminiPath, `{"contents":[` + geminiAsk + geminiCalled + `,{"role":"user","parts":[]}]}`,
			errResponseMismatch.Error(),
		},
		"Gemini: result of another call": {
			geminiPath, `{"contents":[` + geminiAsk + geminiCalled +
				`,{"role":"user","parts":[{"functionResponse":{"id":"2","name":"a","response":{}}}]}]}`,
			errResponseMismatch.Error(),
		},
		"OpenAI: no result": {
			openAIPath, `{"messages":[` + openAICalled + `]}`, errToolCallsUnanswered.Error(),
		},
		"OpenAI: a message before the result": {
			openAIPath, `{"messages":[` + openAICalled + `,{"role":"user","content":"hi"}]}`, errToolCallsUnanswered.Error(),
		},
		"OpenAI: result of another call": {
			openAIPath, `{"messages":[` + openAICalled + `,{"role":"tool","tool_call_id":"2"}]}`, errToolCallsUnanswered.Error(),
		},
		"OpenAI: tools with reasoning": {
			openAIPath, `{"model":"gpt-5.6-terra","tools":[{"function":{"name":"a"}}]}`, errToolsNeedNoReasoning.Error(),
		},
		"Anthropic: no result": {
			claudePath, `{"messages":[` + claudeCalled + `]}`, errToolUseNoResults.Error(),
		},
		"Anthropic: result of another call": {
			claudePath, `{"messages":[` + claudeCalled +
				`,{"role":"user","content":[{"type":"tool_result","tool_use_id":"2"}]}]}`, errToolUseNoResults.Error(),
		},
		"Anthropic: thinking it did not write": {
			claudePath, `{"messages":[{"role":"assistant","content":[{"type":"thinking","signature":"x"}]}]}`,
			errThinkingChanged.Error(),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			response, err := http.Post(startMock(t)+testCase.path, "application/json", strings.NewReader(testCase.body))
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			assert.Equal(t, http.StatusBadRequest, response.StatusCode)
			assert.Contains(t, string(body), testCase.want)
		})
	}
}
