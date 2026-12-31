package llm

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const geminiStreamPath = "/v1beta/models/gemini-3.6-flash:streamGenerateContent?alt=sse"

func geminiBody() string {
	return `{"contents": [{"role": "user", "parts": [{"text": "abcdefgh"}]}]}`
}

func TestGemini_StreamGenerateContent(t *testing.T) {
	t.Parallel()
	baseURL := startMock(t)

	events, err := streamFrom(t, baseURL, geminiStreamPath, geminiBody())

	require.NoError(t, err)
	require.Len(t, events, 4, `"Hello from the mock" streams one word per event`)
	var text strings.Builder
	var last geminiResponse
	for _, event := range events {
		var chunk geminiResponse
		require.NoError(t, json.Unmarshal([]byte(event), &chunk))
		text.WriteString(chunk.Candidates[0].Content.Parts[0].Text)
		last = chunk
	}
	assert.Equal(t, testReply, text.String())
	assert.Equal(t, "STOP", last.Candidates[0].FinishReason, "only the last event finishes")
	assert.Equal(t, &geminiUsage{PromptTokenCount: 2, CandidatesTokenCount: 5, TotalTokenCount: 7}, last.UsageMetadata)
	assert.Equal(t, 1, requestCounts(t, baseURL).ByModel["gemini-3.6-flash"])
}
