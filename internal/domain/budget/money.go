// Package budget is the money side of the gateway: what a model call costs,
// what one may cost at most before it is made, and how many tokens a call
// may produce. Amounts are whole micro-dollars, so sums are exact.
package budget

import (
	"strconv"
	"unicode/utf8"

	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
)

const (
	// MicrosPerUSD is how many Micros make a dollar.
	MicrosPerUSD = 1_000_000
	// tokensPerPriceUnit is the token count prices are quoted per.
	tokensPerPriceUnit = 1_000_000
	// charsPerToken and tokensPerMessage estimate a prompt's tokens before
	// the provider counts them: about four characters a token, plus the
	// role and framing of each message.
	charsPerToken    = 4
	tokensPerMessage = 8
)

// Micros is an amount of money in millionths of a US dollar.
type Micros int64

// USD formats m as dollars with six decimals, such as "0.000150".
func (m Micros) USD() string {
	sign := ""
	if m < 0 {
		sign, m = "-", -m
	}
	fraction := strconv.FormatInt(int64(m%MicrosPerUSD)+MicrosPerUSD, 10)[1:]
	return sign + strconv.FormatInt(int64(m/MicrosPerUSD), 10) + "." + fraction
}

// Price is what a model charges per million tokens.
type Price struct {
	InputPer1M  Micros
	OutputPer1M Micros
}

// Cost is what usage costs at p, rounded up to a whole micro-dollar so the
// gateway never charges less than the provider does.
func (p Price) Cost(usage chat.Usage) Micros {
	total := int64(usage.PromptTokens)*int64(p.InputPer1M) + int64(usage.CompletionTokens)*int64(p.OutputPer1M)
	return Micros((total + tokensPerPriceUnit - 1) / tokensPerPriceUnit)
}

// Estimate is the most a call can cost: its estimated prompt and every
// output token it may produce.
func (p Price) Estimate(promptTokens, maxOutputTokens int) Micros {
	return p.Cost(chat.Usage{PromptTokens: promptTokens, CompletionTokens: maxOutputTokens})
}

// EstimatePromptTokens guesses a prompt's size, the tools it offers
// included, before the provider counts it. The state providers attach to
// tool calls is left out: its size says little about its tokens.
func EstimatePromptTokens(request chat.Request) int {
	tokens := 0
	for _, message := range request.Messages {
		tokens += estimateTokens(message.Content) + tokensPerMessage
		for _, call := range message.ToolCalls {
			tokens += estimateTokens(call.Name) + estimateTokens(call.Arguments)
		}
	}
	for _, tool := range request.Tools {
		tokens += estimateTokens(tool.Name) + estimateTokens(tool.Description) + estimateTokens(string(tool.Parameters))
	}
	return tokens
}

// estimateTokens guesses the tokens in text, rounded up.
func estimateTokens(text string) int {
	return (utf8.RuneCountInString(text) + charsPerToken - 1) / charsPerToken
}

// CapMaxTokens is the output limit a call is sent with: what the client
// asked for, but never more than limit (the chain entry's cap), and the cap
// itself when the client asked for nothing.
func CapMaxTokens(requested, limit int) int {
	if requested <= 0 || requested > limit {
		return limit
	}
	return requested
}
