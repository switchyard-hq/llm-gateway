package llm

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/switchyard-hq/go-service-kit/httpapi"
)

// The generateContent methods the mock serves.
const (
	geminiGenerate = "generateContent"
	geminiStream   = "streamGenerateContent"
)

const (
	// geminiSignature is the thought signature on the mock's calls.
	geminiSignature = "bW9jayBzaWduYXR1cmU="
	// geminiNoSignature is the stand-in Gemini takes on calls it did not make.
	geminiNoSignature = "skip_thought_signature_validator"
)

// Reasons Gemini refuses a conversation.
var (
	errNoSignature      = errors.New("function call is missing a thought_signature in functionCall parts")
	errResponseMismatch = errors.New("function responses must match the function calls of the turn before")
)

// geminiRequest is the part of a generateContent body the mock reads.
type geminiRequest struct {
	Contents          []geminiContent `json:"contents"`
	SystemInstruction *geminiContent  `json:"systemInstruction"`
	Tools             []struct {
		FunctionDeclarations []struct {
			Name string `json:"name"`
		} `json:"functionDeclarations"`
	} `json:"tools"`
	ToolConfig struct {
		FunctionCallingConfig struct {
			Mode string `json:"mode"`
		} `json:"functionCallingConfig"`
	} `json:"toolConfig"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string              `json:"text,omitempty"`
	ThoughtSignature string              `json:"thoughtSignature,omitempty"`
	FunctionCall     *geminiCall         `json:"functionCall,omitempty"`
	FunctionResponse *geminiCallResponse `json:"functionResponse,omitempty"`
}

type geminiCall struct {
	ID   string          `json:"id"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type geminiCallResponse struct {
	ID       string            `json:"id"`
	Name     string            `json:"name"`
	Response map[string]string `json:"response"`
}

type geminiResponse struct {
	ResponseID    string            `json:"responseId,omitempty"`
	ModelVersion  string            `json:"modelVersion,omitempty"`
	Candidates    []geminiCandidate `json:"candidates"`
	UsageMetadata *geminiUsage      `json:"usageMetadata,omitempty"`
}

type geminiCandidate struct {
	Content      geminiContent `json:"content"`
	FinishReason string        `json:"finishReason,omitempty"`
}

type geminiUsage struct {
	PromptTokenCount     int `json:"promptTokenCount"`
	CandidatesTokenCount int `json:"candidatesTokenCount"`
	TotalTokenCount      int `json:"totalTokenCount"`
}

// handleGemini serves POST /v1beta/models/{model}:{method}.
func (s *Server) handleGemini(w http.ResponseWriter, r *http.Request) {
	model, method, _ := strings.Cut(r.PathValue("call"), ":")
	if method != geminiGenerate && method != geminiStream {
		http.NotFound(w, r)
		return
	}
	var body geminiRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	admitted := s.admit(w, r, model, writeGeminiError)
	if !admitted.proceed {
		return
	}
	if err := body.check(); err != nil {
		writeGeminiErrorMessage(w, http.StatusBadRequest, err.Error())
		return
	}
	asked := body.conversation()
	reply := s.answerTo(asked, admitted.sequence)
	usage := geminiUsage{PromptTokenCount: tokens(asked.prompt), CandidatesTokenCount: reply.tokens()}
	usage.TotalTokenCount = usage.PromptTokenCount + usage.CandidatesTokenCount
	id := fmt.Sprintf("mock-%d", admitted.sequence)
	if method == geminiStream {
		s.streamEvents(w, r, admitted.fault, geminiEvents(id, model, geminiParts(reply), &usage), false)
		return
	}
	parts := []geminiPart{{Text: reply.text}}
	if len(reply.calls) > 0 {
		parts = geminiParts(reply)
	}
	httpapi.WriteJSON(w, http.StatusOK, geminiChunk(id, model, parts, &usage))
}

// check refuses what the real API refuses: results that do not match the
// calls right before them and, in the current turn, which starts at the last
// user text, a step whose first call has no signature.
func (r geminiRequest) check() error {
	turn := 0
	for index, content := range r.Contents {
		if content.Role == roleUser && !hasResponse(content) {
			turn = index
		}
	}
	var calls []geminiCall
	for index, content := range r.Contents {
		if err := content.answers(calls); err != nil {
			return err
		}
		var signed bool
		if calls, signed = content.calls(); !signed && index >= turn {
			return errNoSignature
		}
	}
	return nil
}

// calls is the content's function calls and whether the first is signed.
func (c geminiContent) calls() ([]geminiCall, bool) {
	var calls []geminiCall
	signed := true
	for _, part := range c.Parts {
		if part.FunctionCall == nil {
			continue
		}
		if len(calls) == 0 {
			signed = part.ThoughtSignature == geminiSignature || part.ThoughtSignature == geminiNoSignature
		}
		calls = append(calls, *part.FunctionCall)
	}
	return calls, signed
}

func hasResponse(content geminiContent) bool {
	return slices.ContainsFunc(content.Parts, func(part geminiPart) bool { return part.FunctionResponse != nil })
}

// answers checks that the content has the result of each call, in order.
func (c geminiContent) answers(calls []geminiCall) error {
	if len(calls) > 0 && len(calls) != len(c.Parts) {
		return errResponseMismatch
	}
	for index, call := range calls {
		response := c.Parts[index].FunctionResponse
		if response == nil || response.ID != call.ID || response.Name != call.Name {
			return errResponseMismatch
		}
	}
	return nil
}

func (r geminiRequest) conversation() conversation {
	var asked conversation
	var prompt strings.Builder
	if r.SystemInstruction != nil {
		writeParts(&prompt, r.SystemInstruction.Parts)
	}
	for _, content := range r.Contents {
		writeParts(&prompt, content.Parts)
		asked.toolResults = nil
		for _, part := range content.Parts {
			switch {
			case part.FunctionResponse != nil:
				asked.toolResults = append(asked.toolResults, part.FunctionResponse.Response["output"])
			case content.Role == roleUser:
				asked.question = part.Text
			}
		}
	}
	asked.prompt = prompt.String()
	if r.ToolConfig.FunctionCallingConfig.Mode != "NONE" {
		for _, set := range r.Tools {
			for _, function := range set.FunctionDeclarations {
				asked.toolNames = append(asked.toolNames, function.Name)
			}
		}
	}
	return asked
}

// geminiParts is the reply in the parts it streams in: a word or a whole
// call each. Like Gemini, the mock signs only the first call.
func geminiParts(reply answer) []geminiPart {
	var parts []geminiPart
	if len(reply.calls) == 0 {
		for _, word := range pieces(reply.text) {
			parts = append(parts, geminiPart{Text: word})
		}
	}
	for index, call := range reply.calls {
		part := geminiPart{FunctionCall: &geminiCall{
			ID: call.id, Name: call.name, Args: json.RawMessage(call.arguments),
		}}
		if index == 0 {
			part.ThoughtSignature = geminiSignature
		}
		parts = append(parts, part)
	}
	return parts
}

// geminiEvents is the parts as stream events; the last one finishes and
// carries the usage.
func geminiEvents(id, model string, parts []geminiPart, usage *geminiUsage) []any {
	events := make([]any, 0, len(parts))
	for index, part := range parts {
		var billed *geminiUsage
		if index == len(parts)-1 {
			billed = usage
		}
		events = append(events, geminiChunk(id, model, []geminiPart{part}, billed))
	}
	return events
}

// geminiChunk is a response holding parts; with usage it is the final one.
func geminiChunk(id, model string, parts []geminiPart, usage *geminiUsage) geminiResponse {
	response := geminiResponse{
		ResponseID:    id,
		ModelVersion:  model,
		Candidates:    []geminiCandidate{{Content: geminiContent{Role: "model", Parts: parts}}},
		UsageMetadata: usage,
	}
	if usage != nil {
		response.Candidates[0].FinishReason = "STOP"
	}
	return response
}

func writeParts(text *strings.Builder, parts []geminiPart) {
	for _, p := range parts {
		text.WriteString(p.Text)
		if p.FunctionResponse != nil {
			text.WriteString(p.FunctionResponse.Response["output"])
		}
	}
}
