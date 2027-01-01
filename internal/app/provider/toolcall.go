package provider

import (
	"crypto/rand"
	"encoding/base64"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

// toolCallIDPrefix starts the IDs the gateway gives tool calls, as OpenAI's do.
const toolCallIDPrefix = "call_"

// ToolCallID is the ID a provider gave a tool call, or a new one when it
// gave none or one that other providers would refuse after a failover.
func ToolCallID(id string) string {
	if chat.ValidToolCallID(id) {
		return id
	}
	return toolCallIDPrefix + rand.Text()
}

// EncodeState packs what a provider API of type kind wants back with a tool
// call into the opaque text clients carry (chat.ToolCall.State).
func EncodeState(kind string, providerState []byte) string {
	return kind + ":" + base64.StdEncoding.EncodeToString(providerState)
}

// DecodeState unpacks state if an API of type kind made it. State from
// another API, or that a client damaged, is not ok and is to be ignored.
func DecodeState(kind, state string) (providerState []byte, ok bool) {
	encoded, ours := strings.CutPrefix(state, kind+":")
	if !ours {
		return nil, false
	}
	providerState, err := base64.StdEncoding.DecodeString(encoded)
	return providerState, err == nil && len(providerState) > 0
}
