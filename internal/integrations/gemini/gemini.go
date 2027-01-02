// Package gemini adapts Google's Gemini API (generateContent and
// streamGenerateContent) to the provider port. Text messages, tools,
// sampling options and the reasoning level cross the boundary; thought
// parts are dropped from the answer but their tokens are counted as output,
// because Gemini bills them as output. The signature on a tool call travels
// with it (chat.ToolCall.State), because Gemini wants it back.
package gemini

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	// Type is the provider type that selects this adapter in config.
	Type = "gemini"
	// DefaultBaseURL is used when the config leaves base_url empty.
	DefaultBaseURL = "https://generativelanguage.googleapis.com"

	apiKeyHeader = "X-Goog-Api-Key" //nolint:gosec // a header name, not a credential
	// generateMethod is the method that answers in one response.
	generateMethod = "generateContent"
)

// ErrMissingAPIKey reports a Gemini config without an API key.
var ErrMissingAPIKey = errors.New("gemini needs an api key")

var _ provider.Provider = (*Client)(nil)

// Client calls one Gemini API key; two keys are two clients.
type Client struct {
	api providerhttp.Client
}

// New builds a client from config. The API key is required.
func New(config providerhttp.Config, client *http.Client) (*Client, error) {
	if config.APIKey.Reveal() == "" {
		return nil, ErrMissingAPIKey
	}
	return &Client{api: providerhttp.Client{
		Name:        config.Name,
		BaseURL:     cmp.Or(strings.TrimRight(config.BaseURL, "/"), DefaultBaseURL),
		Timeout:     config.Timeout,
		HTTP:        client,
		SetHeaders:  func(header http.Header) { header.Set(apiKeyHeader, config.APIKey.Reveal()) },
		ReadRefusal: readRefusal,
	}}, nil
}

// Register adds the gemini type to factory.
func Register(factory *providerhttp.Factory) {
	factory.Register(Type, func(config providerhttp.Config, client *http.Client) (provider.Provider, error) {
		return New(config, client)
	})
}

// Name is the instance name from config.
func (c *Client) Name() string { return c.api.Name }

// Chat calls generateContent and waits for the whole answer.
func (c *Client) Chat(ctx context.Context, request chat.Request) (chat.Response, error) {
	var body generateResponse
	if err := c.api.SendAndDecode(ctx, c.call(request, generateMethod), &body); err != nil {
		return chat.Response{}, err
	}
	answer, err := fromResponseBody(body, request.Model)
	if err != nil {
		return chat.Response{}, c.unusable(err)
	}
	return answer, nil
}

// unusable is the error for an answer that arrived but cannot be used.
func (c *Client) unusable(err error) error {
	return &provider.Error{Provider: c.api.Name, Retryable: true, Err: err}
}

// call sends request to a method of its model, e.g. generateContent.
func (c *Client) call(request chat.Request, method string) providerhttp.Send {
	return func(ctx context.Context) (*http.Response, error) {
		return c.api.Post(ctx, "/v1beta/models/"+url.PathEscape(request.Model)+":"+method, toRequestBody(request))
	}
}
