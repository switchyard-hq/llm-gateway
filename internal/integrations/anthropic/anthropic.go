// Package anthropic adapts Anthropic's Messages API, plain and streamed, to
// the provider port.
// System messages become the top-level system field, the reasoning level
// becomes output_config.effort, and max_tokens is always sent because the
// API requires it. It speaks API version 2026-10-21, which rejects
// temperature and top_p, so those are not sent.
// Thinking is never shown, but the thinking behind a tool call travels with
// the call (chat.ToolCall.State), because Claude wants it back.
package anthropic

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	// Type is the provider type that selects this adapter in config.
	Type = "anthropic"
	// DefaultBaseURL is used when the config leaves base_url empty.
	DefaultBaseURL = "https://api.anthropic.com"

	apiVersion   = "2026-10-21"
	apiKeyHeader = "X-Api-Key" //nolint:gosec // a header name, not a credential
	messagesPath = "/v1/messages"
)

// ErrMissingAPIKey reports an Anthropic config without an API key.
var ErrMissingAPIKey = errors.New("anthropic needs an api key")

var _ provider.Provider = (*Client)(nil)

// Client calls one Anthropic API key; two keys are two clients.
type Client struct {
	api providerhttp.Client
}

// New builds a client from config. The API key is required.
func New(config providerhttp.Config, client *http.Client) (*Client, error) {
	if config.APIKey.Reveal() == "" {
		return nil, ErrMissingAPIKey
	}
	return &Client{api: providerhttp.Client{
		Name:    config.Name,
		BaseURL: cmp.Or(strings.TrimRight(config.BaseURL, "/"), DefaultBaseURL),
		Timeout: config.Timeout,
		HTTP:    client,
		SetHeaders: func(header http.Header) {
			header.Set("Anthropic-Version", apiVersion)
			header.Set(apiKeyHeader, config.APIKey.Reveal())
		},
		ReadRefusal: readRefusal,
	}}, nil
}

// Register adds the anthropic type to factory.
func Register(factory *providerhttp.Factory) {
	factory.Register(Type, func(config providerhttp.Config, client *http.Client) (provider.Provider, error) {
		return New(config, client)
	})
}

// Name is the instance name from config.
func (c *Client) Name() string { return c.api.Name }

// Chat calls the Messages API and waits for the whole answer.
func (c *Client) Chat(ctx context.Context, request chat.Request) (chat.Response, error) {
	var body messageResponse
	send := func(ctx context.Context) (*http.Response, error) { return c.send(ctx, request, false) }
	if err := c.api.SendAndDecode(ctx, send, &body); err != nil {
		return chat.Response{}, err
	}
	return fromResponseBody(body, request.Model), nil
}

// send posts request. If Claude refuses one that replays earlier thinking,
// it is sent once more without: thinking is only valid while everything
// before it is unchanged, and a client may have trimmed or edited that.
func (c *Client) send(ctx context.Context, request chat.Request, stream bool) (*http.Response, error) {
	body, replayed := toRequestBody(request, stream)
	response, err := c.api.Post(ctx, messagesPath, body)
	if err != nil || !replayed || response.StatusCode != http.StatusBadRequest {
		return response, err
	}
	_ = response.Body.Close() // the second answer is the one that counts
	body, _ = toRequestBody(withoutState(request), stream)
	return c.api.Post(ctx, messagesPath, body)
}
