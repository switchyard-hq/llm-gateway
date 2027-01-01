package rest

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/switchyard-hq/go-service-kit/httpapi"

	"github.com/switchyard-hq/llm-gateway/internal/app/completion"
	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
	"github.com/switchyard-hq/llm-gateway/internal/infra/sse"
)

const (
	// maxBodyBytes caps a chat request body.
	maxBodyBytes = 4 << 20
	// headerProvider names the provider instance that answered.
	headerProvider = "X-Switchyard-Provider"
	// completionIDPrefix starts every completion ID, as OpenAI's do.
	completionIDPrefix = "chatcmpl-"
	roleAssistant      = "assistant"
)

// completer answers a chat call; completion.Service is one.
type completer interface {
	Chat(ctx context.Context, call completion.Call) (routing.Result, error)
	Stream(ctx context.Context, call completion.Call) (routing.Stream, error)
}

// ChatController handles the OpenAI-compatible chat endpoint: it decodes
// the request, has the completion service answer it for the caller, and
// writes the response. The model a client names picks a configured chain by
// its alias, or the default chain. The answer names the model that
// answered, and the X-Switchyard-Provider header the provider instance.
type ChatController struct {
	completions completer
	observer    GatewayObserver // nil tells no one
	log         *slog.Logger
}

// NewChatController returns the chat controller over completions; observer
// (nil for none) is told each served request's overhead.
func NewChatController(completions completer, observer GatewayObserver, log *slog.Logger) *ChatController {
	return &ChatController{completions: completions, observer: observer, log: log}
}

// served reports a served request's overhead: its time so far, less the
// time the router spent upstream.
func (c *ChatController) reportOverhead(ctx context.Context, upstream time.Duration) {
	if c.observer != nil {
		c.observer.Overhead(ctx, time.Since(httpapi.ArrivedAt(ctx))-upstream)
	}
}

// chatCompletions answers POST /v1/chat/completions, streamed or not.
//
//	@Summary		Create a chat completion
//	@Description	"model" picks a configured chain by its alias; any other name, or none, takes the default chain.
//	@Description	stream=true answers with ChatCompletionChunk events, ending in [DONE].
//	@Description	When finish_reason is "tool_calls", run the tools and ask again: the same messages, the assistant's
//	@Description	message as it came, and one tool message with the result of each call. Send the same tools each time.
//	@Tags			chat
//	@Accept			json
//	@Produce		json
//	@Produce		text/event-stream
//	@Param			request	body		completionRequest	true	"the conversation"
//	@Success		200		{object}	completionResponse
//	@Header			200		{string}	X-Switchyard-Provider	"provider that answered"
//	@Header			200		{string}	X-Request-ID			"request ID"
//	@Security		TeamKey
//	@Failure		400	{object}	errorBody	"invalid request, or one the provider refused as such"
//	@Failure		401	{object}	errorBody	"missing, unknown, revoked or expired API key"
//	@Failure		413	{object}	errorBody	"body over 4 MiB"
//	@Failure		429	{object}	errorBody	"the team's rate limit (see Retry-After) or monthly budget is used up"
//	@Failure		502	{object}	errorBody	"every provider failed, or one refused the gateway"
//	@Failure		503	{object}	errorBody	"keys not loaded yet, or the budget store is down with no recent spend known"
//	@Router			/v1/chat/completions [post]
func (c *ChatController) chatCompletions(w http.ResponseWriter, r *http.Request) {
	var body completionRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			writeError(w, http.StatusRequestEntityTooLarge, codeRequestTooLarge, "request body is larger than 4 MiB")
			return
		}
		writeError(w, http.StatusBadRequest, codeInvalidRequest, "request body is not valid JSON: "+err.Error())
		return
	}
	request, err := body.toChat()
	if err == nil {
		err = request.Validate()
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, codeInvalidRequest, err.Error())
		return
	}
	call := completion.Call{RequestID: r.Header.Get(httpapi.HeaderRequestID), Request: request}
	if caller, ok := CallerFrom(r.Context()); ok {
		call.Caller = &caller
	}
	if body.Stream {
		c.stream(w, r, call)
		return
	}
	result, err := c.completions.Chat(r.Context(), call)
	if err != nil {
		c.routeFailed(w, r, err)
		return
	}
	w.Header().Set(headerProvider, result.Provider)
	httpapi.WriteJSON(w, http.StatusOK, completionResponse{
		ID:      newCompletionID(),
		Object:  objectCompletion,
		Created: time.Now().Unix(),
		Model:   result.Model,
		Choices: []jsonChoice{{
			Message:      newAnswer(roleAssistant, result.Response.Content, fromToolCalls(result.Response.ToolCalls)),
			FinishReason: finishReason(result.Response.FinishReason),
		}},
		Usage: toJSONUsage(result.Response.Usage),
	})
	c.reportOverhead(r.Context(), result.Upstream)
}

// stream answers with server-sent events. Once the first chunk is sent the
// provider is fixed; a later failure is sent as an error event.
func (c *ChatController) stream(w http.ResponseWriter, r *http.Request, call completion.Call) {
	events, err := sse.NewWriter(w)
	if err != nil {
		writeError(w, http.StatusInternalServerError, httpapi.CodeInternal, "streaming is not available")
		return
	}
	stream, err := c.completions.Stream(r.Context(), call)
	if err != nil {
		w.Header().Del("Content-Type")
		c.routeFailed(w, r, err)
		return
	}
	w.Header().Set(headerProvider, stream.Provider)
	w.WriteHeader(http.StatusOK)
	id, created := newCompletionID(), time.Now().Unix()
	role := roleAssistant // sent once, on the first chunk
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			c.log.LogAttrs(r.Context(), slog.LevelWarn, "stream failed after it started",
				slog.String("provider", stream.Provider), slog.String("model", stream.Model), slog.Any("error", chunk.Err))
			_ = events.Data(errorBody{Error: jsonError{
				Message: "the provider failed mid-answer", Type: typeUpstream, Code: codeUpstreamError,
			}})
			_ = events.Done()
			return
		}
		event := chunkResponse{
			ID: id, Object: objectChunk, Created: created, Model: stream.Model,
			Choices: []jsonChoice{{
				Delta:        newAnswer(role, chunk.Delta, fromToolCallDeltas(chunk.ToolCalls)),
				FinishReason: finishReason(chunk.FinishReason),
			}},
		}
		role = ""
		if chunk.Usage != nil {
			event.Usage = new(toJSONUsage(*chunk.Usage))
		}
		if events.Data(event) != nil {
			return // the client left; returning cancels the upstream call
		}
		if event.Choices[0].Delta.Role != "" { // the first chunk is out: the time to it is what counts
			c.reportOverhead(r.Context(), stream.Upstream)
		}
		if chunk.FinishReason != "" {
			_ = events.Done()
			return
		}
	}
}

// routeFailed logs a failed request and answers the client.
func (c *ChatController) routeFailed(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		w.WriteHeader(httpapi.StatusClientClosed) // for the log and the metrics: there is no one to answer
		return
	}
	if !errors.Is(err, spending.ErrBudgetExceeded) { // a team at its budget is not a failure
		c.log.LogAttrs(r.Context(), routeFailureLevel(err), "chat call failed", slog.Any("error", err))
	}
	writeRouteError(w, err)
}

// routeFailureLevel is Warn for the failures the gateway expects (providers
// down or rejecting, the budget store down) and Error for anything else, a
// gateway bug answered with 500.
func routeFailureLevel(err error) slog.Level {
	_, exhausted := errors.AsType[*routing.ExhaustedError](err)
	_, rejected := errors.AsType[*provider.Error](err)
	if exhausted || rejected || errors.Is(err, spending.ErrBudgetUnavailable) {
		return slog.LevelWarn
	}
	return slog.LevelError
}

func newCompletionID() string {
	return completionIDPrefix + rand.Text()
}
