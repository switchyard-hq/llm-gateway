package provider

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

func TestToolCallID(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "toolu_01A", ToolCallID("toolu_01A"))
	for _, unusable := range []string{"", "functions.search:0"} {
		got := ToolCallID(unusable)
		assert.True(t, chat.ValidToolCallID(got), got)
		assert.NotEqual(t, got, ToolCallID(unusable), "a new ID each time")
	}
}

func TestDecodeState(t *testing.T) {
	t.Parallel()
	state := EncodeState("gemini", []byte("signature"))
	providerState, ok := DecodeState("gemini", state)
	assert.True(t, ok)
	assert.Equal(t, "signature", string(providerState))
	for name, foreign := range map[string]string{
		"another provider's": EncodeState("anthropic", []byte("signature")),
		"damaged":            "gemini:%%%",
		"empty":              "",
		"nothing inside":     "gemini:",
	} {
		_, ok := DecodeState("gemini", foreign)
		assert.False(t, ok, name)
	}
}
