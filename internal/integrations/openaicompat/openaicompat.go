// Package openaicompat adapts OpenAI's Chat Completions API, and any server
// that speaks it (Ollama, vLLM, LM Studio), to the provider port. Text
// messages, tools and sampling options cross the boundary; the reasoning
// level is sent to OpenAI only. Other content types are out of scope.
package openaicompat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/domain/chat"
	"github.com/switchyard-hq/llm-gateway/internal/infra/providerhttp"
)

const (
	// TypeOpenAI selects OpenAI itself: a key is required and the base URL
	// defaults to DefaultOpenAIBaseURL.
	TypeOpenAI = "openai"
	// TypeCompatible selects any other server that speaks the API: the base
	// URL is required and the key optional.
	TypeCompatible = "openai_compatible"
	// DefaultOpenAIBaseURL is OpenAI's API root.
	DefaultOpenAIBaseURL = "https://api.openai.com/v1"

	completionsPath = "/chat/completions"
)

var (
	// ErrMissingAPIKey reports an openai config without an API key.
	ErrMissingAPIKey = errors.New("openai needs an api key")
	// ErrMissingBaseURL reports an openai_compatible config without a base URL.
	ErrMissingBaseURL = errors.New("openai_compatible needs a base url")
)

var _ provider.Provider = (*Client)(nil)

// Client calls one OpenAI-compatible endpoint.
type Client struct {
	api    providerhttp.Client
	openAI bool // true for TypeOpenAI, which gets OpenAI-only fields
	// toolsWithoutReasoning holds the models that refused to reason in a
	// request with tools.
	toolsWithoutReasoning sync.Map
}

// New builds a client for a TypeOpenAI or TypeCompatible config.
func New(config providerhttp.Config, client *http.Client) (*Client, error) {
	baseURL := strings.TrimRight(config.BaseURL, "/")
	switch config.Type {
	case TypeOpenAI:
		if config.APIKey.Reveal() == "" {
			return nil, ErrMissingAPIKey
		}
		if baseURL == "" {
			baseURL = DefaultOpenAIBaseURL
		}
	case TypeCompatible:
		if baseURL == "" {
			return nil, ErrMissingBaseURL
		}
	default:
		return nil, fmt.Errorf("openaicompat: type %q: %w", config.Type, providerhttp.ErrUnknownType)
	}
	return &Client{openAI: config.Type == TypeOpenAI, api: providerhttp.Client{
		Name:    config.Name,
		BaseURL: baseURL,
		Timeout: config.Timeout,
		HTTP:    client,
		SetHeaders: func(header http.Header) {
			if key := config.APIKey.Reveal(); key != "" { // local servers usually have none
				header.Set("Authorization", "Bearer "+key)
			}
		},
		ReadRefusal: readRefusal,
	}}, nil
}

// Register adds the openai and openai_compatible types to factory.
func Register(factory *providerhttp.Factory) {
	build := func(config providerhttp.Config, client *http.Client) (provider.Provider, error) {
		return New(config, client)
	}
	factory.Register(TypeOpenAI, build)
	factory.Register(TypeCompatible, build)
}

// Name is the instance name from config.
func (c *Client) Name() string { return c.api.Name }

// Chat calls /chat/completions and waits for the whole answer.
func (c *Client) Chat(ctx context.Context, request chat.Request) (chat.Response, error) {
	var body chatResponse
	send := func(ctx context.Context) (*http.Response, error) {
		return c.send(ctx, toRequestBody(request, c.openAI))
	}
	if err := c.api.SendAndDecode(ctx, send, &body); err != nil {
		return chat.Response{}, err
	}
	return fromResponseBody(body, request.Model), nil
}

// send posts body. OpenAI's newer models refuse tools here unless reasoning
// is off, though they reason by default, while older ones do not know "off":
// so a refusal turns it off, for this request and the model's next ones.
func (c *Client) send(ctx context.Context, body chatRequest) (*http.Response, error) {
	if !c.openAI || len(body.Tools) == 0 {
		return c.api.Post(ctx, completionsPath, body)
	}
	if _, known := c.toolsWithoutReasoning.Load(body.Model); known {
		body.ReasoningEffort = reasoningNone
		return c.api.Post(ctx, completionsPath, body)
	}
	response, err := c.api.Post(ctx, completionsPath, body)
	if err != nil || response.StatusCode != http.StatusBadRequest {
		return response, err
	}
	// What could be read decides.
	detail, _ := io.ReadAll(io.LimitReader(response.Body, providerhttp.MaxErrorBytes))
	_ = response.Body.Close() // nothing to do if closing a read body fails
	if !bytes.Contains(detail, []byte("reasoning_effort")) {
		response.Body = io.NopCloser(bytes.NewReader(detail)) // for the caller to report
		return response, nil
	}
	c.toolsWithoutReasoning.Store(body.Model, true)
	body.ReasoningEffort = reasoningNone
	return c.api.Post(ctx, completionsPath, body)
}
