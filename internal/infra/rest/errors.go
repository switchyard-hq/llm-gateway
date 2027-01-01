package rest

import (
	"errors"
	"net/http"
	"net/url"

	"github.com/switchyard-hq/go-service-kit/httpapi"

	"github.com/switchyard-hq/llm-gateway/internal/app/provider"
	"github.com/switchyard-hq/llm-gateway/internal/app/routing"
	"github.com/switchyard-hq/llm-gateway/internal/app/spending"
)

// Error codes the gateway returns, in OpenAI's error shape.
const (
	codeInvalidRequest      = "invalid_request"
	codeRequestTooLarge     = "request_too_large"
	codeUpstreamUnavailable = "upstream_unavailable"
	codeUpstreamRejected    = "upstream_rejected"
	codeUpstreamError       = "upstream_error"
	codeInvalidAPIKey       = "invalid_api_key"
	codeKeyNotActive        = "key_not_active"
	codeNotReady            = "not_ready"
	codeRateLimitExceeded   = "rate_limit_exceeded"
	codeBudgetExceeded      = "budget_exceeded"
	codeBudgetUnavailable   = "budget_unavailable"

	typeInvalidRequest = "invalid_request_error"
	typeUpstream       = "upstream_error"
	typeServer         = "server_error"
)

// errorBody is every error answer, in OpenAI's shape.
type errorBody struct {
	Error jsonError `json:"error"`
} //	@name	ErrorResponse

// jsonError says what went wrong.
type jsonError struct {
	Message string `json:"message"`
	Type    string `enums:"invalid_request_error,upstream_error,server_error" json:"type"`
	// invalid_request, request_too_large, invalid_api_key, unauthorized, too_many_attempts,
	// not_found, method_not_allowed, conflict, not_ready, rate_limit_exceeded, budget_exceeded, budget_unavailable,
	// upstream_unavailable, upstream_rejected, upstream_error
	// or internal_error.
	Code string `json:"code"`
	// Every provider tried, when they all failed.
	Attempts []jsonAttempt `json:"attempts,omitempty"`
} //	@name	Error

// jsonAttempt tells the client which providers were tried and why each failed.
type jsonAttempt struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Status   int    `json:"status,omitempty"`
	Error    string `json:"error"`
} //	@name	Attempt

// writeError writes an error response in OpenAI's shape.
func writeError(w http.ResponseWriter, status int, code, message string) {
	httpapi.WriteJSON(w, status, errorBody{Error: jsonError{Message: message, Type: errorType(status), Code: code}})
}

// writeRouteError answers a request whose route failed, or was refused
// before it started.
func writeRouteError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, spending.ErrBudgetExceeded):
		writeError(w, http.StatusTooManyRequests, codeBudgetExceeded, "the team's monthly budget is used up")
		return
	case errors.Is(err, spending.ErrBudgetUnavailable):
		w.Header().Set("Retry-After", notReadyRetryAfter)
		writeError(w, http.StatusServiceUnavailable, codeBudgetUnavailable,
			"the budget store is unavailable; try again shortly")
		return
	}
	if exhausted, ok := errors.AsType[*routing.ExhaustedError](err); ok {
		httpapi.WriteJSON(w, http.StatusBadGateway, errorBody{Error: jsonError{
			Message:  "every provider for this model failed",
			Type:     typeUpstream,
			Code:     codeUpstreamUnavailable,
			Attempts: toJSONAttempts(exhausted.Attempts),
		}})
		return
	}
	if rejected, ok := errors.AsType[*provider.Error](err); ok {
		status := http.StatusBadGateway
		if rejected.BlamesRequest() {
			status = http.StatusBadRequest // sending the same again would fail again
		}
		writeError(w, status, codeUpstreamRejected, "the provider rejected the request: "+publicCause(rejected))
		return
	}
	writeError(w, http.StatusInternalServerError, httpapi.CodeInternal, "internal error")
}

func toJSONAttempts(attempts []routing.Attempt) []jsonAttempt {
	converted := make([]jsonAttempt, len(attempts))
	for i, attempt := range attempts {
		converted[i] = jsonAttempt{Provider: attempt.Provider, Model: attempt.Model, Status: attempt.Status}
		if attempt.Err != nil {
			converted[i].Error = publicCause(attempt.Err)
		}
	}
	return converted
}

// publicCause is err for the client. A connection's error names the
// provider's address, which only the log and the trace may hold.
func publicCause(err error) string {
	connection, ok := errors.AsType[*url.Error](err)
	switch {
	case !ok:
		return err.Error()
	case connection.Timeout():
		return "the provider did not answer in time"
	default:
		return "the provider cannot be reached"
	}
}

func errorType(status int) string {
	switch {
	case status < http.StatusInternalServerError:
		return typeInvalidRequest
	case status == http.StatusBadGateway:
		return typeUpstream
	default:
		return typeServer
	}
}
