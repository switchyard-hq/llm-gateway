// Package providerhttp is the HTTP side the provider adapters share: sending a JSON
// request, reading its answer whole or streamed, and turning every failure
// into a *provider.Error.
package providerhttp

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
)

const (
	// MaxErrorBytes bounds how much of an error body is read.
	MaxErrorBytes = 64 << 10
	// maxAnswerBytes bounds how much of an answer is read.
	maxAnswerBytes = 10 << 20
)

// ErrAPI is wrapped by every error a provider answered with.
var ErrAPI = errors.New("api error")

// Client calls the API of one configured provider instance.
type Client struct {
	Name    string // the instance name, which every error carries
	BaseURL string // without a trailing slash
	Timeout time.Duration
	HTTP    *http.Client
	// SetHeaders adds the API's own headers, such as the key.
	SetHeaders func(http.Header)
	// ReadRefusal reads the body of an answer other than 200.
	ReadRefusal func(body []byte) Refusal
}

// Refusal is what a provider says about a call it did not answer. What it
// leaves empty comes from the HTTP status and the Retry-After header.
type Refusal struct {
	Status     int // set when the HTTP status is misleading
	Kind       string
	Message    string
	RetryAfter time.Duration
}

// Send sends a request, as Client.Post does.
type Send func(ctx context.Context) (*http.Response, error)

// Detail is "kind: message", with fallback for a missing kind.
func (r Refusal) Detail(fallback string) string {
	detail := cmp.Or(r.Kind, fallback)
	if r.Message != "" {
		detail += ": " + r.Message
	}
	return detail
}

// Post sends body as JSON to path, which follows the base URL.
func (c *Client) Post(ctx context.Context, path string, body any) (*http.Response, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, provider.Classify(c.Name, fmt.Errorf("encode request: %w", err))
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(encoded))
	if err != nil {
		return nil, provider.Classify(c.Name, fmt.Errorf("build request: %w", err))
	}
	request.Header.Set("Content-Type", "application/json")
	c.SetHeaders(request.Header)
	response, err := c.HTTP.Do(request)
	if err != nil {
		return nil, provider.Classify(c.Name, err)
	}
	return response, nil
}

// SendAndDecode decodes the whole answer to send into answer. The timeout bounds all
// of it.
func (c *Client) SendAndDecode(ctx context.Context, send Send, answer any) error {
	if c.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.Timeout)
		defer cancel()
	}
	response, err := send(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }() // nothing to do if closing a read body fails
	if response.StatusCode != http.StatusOK {
		return c.refused(response)
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxAnswerBytes)).Decode(answer); err != nil {
		return provider.Classify(c.Name, fmt.Errorf("decode response: %w", err))
	}
	return nil
}

// refused is the error for an answer other than 200.
func (c *Client) refused(response *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(response.Body, MaxErrorBytes)) // the status alone still says enough
	refusal := c.ReadRefusal(body)
	status := cmp.Or(refusal.Status, response.StatusCode)
	return &provider.Error{
		Provider:   c.Name,
		Status:     status,
		Retryable:  provider.RetryableStatus(status),
		RetryAfter: cmp.Or(refusal.RetryAfter, parseRetryAfter(response.Header.Get("Retry-After"), time.Now())),
		Err:        fmt.Errorf("%w: %s", ErrAPI, refusal.Detail(http.StatusText(response.StatusCode))),
	}
}

// parseRetryAfter reads a Retry-After header, given as seconds or as an HTTP
// date relative to now. It returns zero when the header is empty, invalid
// or in the past.
func parseRetryAfter(header string, now time.Time) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(header); err == nil {
		return max(0, time.Duration(seconds)*time.Second)
	}
	if date, err := http.ParseTime(header); err == nil {
		return max(0, date.Sub(now))
	}
	return 0
}
