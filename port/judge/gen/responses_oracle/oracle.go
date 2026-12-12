package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// ===== usage (internal/stream/stream.go:33) =====
type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
	CacheRead        int64 `json:"cache_read,omitempty"`
	CacheWrite       int64 `json:"cache_write,omitempty"`
	Reasoning        int64 `json:"reasoning,omitempty"`
	Compressed       int64 `json:"compressed,omitempty"`
}

// UnmarshalJSON extends the flat OpenAI counters with the provider-specific
// usage details: prompt_tokens_details.cached_tokens (OpenAI cache read),
// completion_tokens_details.reasoning_tokens (DeepSeek-style reasoning),
// cache_read/cache_creation_input_tokens (Anthropic) and compressed_tokens.
func (u *Usage) UnmarshalJSON(data []byte) error {
	type flat Usage
	var f struct {
		flat
		PromptTokensDetails *struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails *struct {
			ReasoningTokens int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
		CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
		ReasoningTokens          int64 `json:"reasoning_tokens"`
		CompressedTokens         int64 `json:"compressed_tokens"`
	}
	if err := json.Unmarshal(data, &f); err != nil {
		return err
	}
	*u = Usage(f.flat)
	if f.PromptTokensDetails != nil {
		u.CacheRead = f.PromptTokensDetails.CachedTokens
	}
	if f.CompletionTokensDetails != nil {
		u.Reasoning = f.CompletionTokensDetails.ReasoningTokens
	}
	if f.CacheReadInputTokens > 0 {
		u.CacheRead = f.CacheReadInputTokens
	}
	if f.CacheCreationInputTokens > 0 {
		u.CacheWrite = f.CacheCreationInputTokens
	}
	if f.ReasoningTokens > 0 {
		u.Reasoning = f.ReasoningTokens
	}
	if f.CompressedTokens > 0 {
		u.Compressed = f.CompressedTokens
	}
	return nil
}

// ===== responsesIn and conversions (internal/gateway/responses_in.go) =====
// responsesIn is the subset of the /responses request we consume.
type responsesIn struct {
	Model              string          `json:"model"`
	Input              json.RawMessage `json:"input"`
	Instructions       json.RawMessage `json:"instructions"`
	Reasoning          json.RawMessage `json:"reasoning"`
	MaxOutputTokens    *int            `json:"max_output_tokens"`
	Tools              json.RawMessage `json:"tools"`
	ToolChoice         json.RawMessage `json:"tool_choice"`
	Stream             bool            `json:"stream"`
	PreviousResponseID string          `json:"previous_response_id"`
	Metadata           json.RawMessage `json:"metadata"`
	Temperature        *float64        `json:"temperature"`
	TopP               *float64        `json:"top_p"`
	ParallelToolCalls  *bool           `json:"parallel_tool_calls"`
	Store              *bool           `json:"store"`
}

func responsesInToChat(in *responsesIn) ([]byte, error) {
	msgs, err := responsesInputToMessages(in.Input, in.Instructions)
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"model":    in.Model,
		"messages": msgs,
		"stream":   in.Stream,
	}
	if in.MaxOutputTokens != nil {
		out["max_completion_tokens"] = *in.MaxOutputTokens
	}
	if len(bytes.TrimSpace(in.Tools)) > 0 && string(bytes.TrimSpace(in.Tools)) != "null" {
		out["tools"] = responsesToolsToChat(in.Tools)
	}
	if len(bytes.TrimSpace(in.ToolChoice)) > 0 && string(bytes.TrimSpace(in.ToolChoice)) != "null" {
		if tc := responsesToolChoiceToChat(in.ToolChoice); len(tc) > 0 {
			out["tool_choice"] = tc
		}
	}
	if len(bytes.TrimSpace(in.Reasoning)) > 0 && string(bytes.TrimSpace(in.Reasoning)) != "null" {
		var rs struct {
			Effort  string `json:"effort"`
			Summary string `json:"summary"`
		}
		if err := json.Unmarshal(in.Reasoning, &rs); err == nil {
			robj := map[string]any{}
			if rs.Effort != "" {
				out["reasoning_effort"] = rs.Effort
				robj["effort"] = rs.Effort
			}
			robj["summary"] = rs.Summary
			out["reasoning"] = robj
		} else {
			var s string
			if json.Unmarshal(in.Reasoning, &s) == nil && s != "" {
				out["reasoning_effort"] = s
				out["reasoning"] = map[string]any{"effort": s}
			}
		}
	}
	if in.Temperature != nil {
		out["temperature"] = *in.Temperature
	}
	if in.TopP != nil {
		out["top_p"] = *in.TopP
	}
	if in.ParallelToolCalls != nil {
		out["parallel_tool_calls"] = *in.ParallelToolCalls
	}
	return json.Marshal(out)
}

// responsesInputToMessages maps Responses input to chat messages.
// String input → single user message (spec: equivalent to user-role text).
// Array items: {role,content} messages (content string or input_text /
// input_image / input_file parts → chat text/image_url parts), assistant
// function_call items → assistant tool_calls, function_call_output items
// → tool messages with tool_call_id.
func responsesInputToMessages(raw, instructions json.RawMessage) ([]any, error) {
	msgs := []any{}
	if len(bytes.TrimSpace(instructions)) > 0 && string(bytes.TrimSpace(instructions)) != "null" {
		var s string
		if err := json.Unmarshal(instructions, &s); err == nil {
			if strings.TrimSpace(s) != "" {
				msgs = append(msgs, map[string]any{"role": "system", "content": s})
			}
		} else {
			// Array-form instructions: flatten to text, same as input.
			if txt := responsesContentToText(instructions); strings.TrimSpace(txt) != "" {
				msgs = append(msgs, map[string]any{"role": "system", "content": txt})
			}
		}
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return msgs, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if strings.TrimSpace(s) == "" {
			return nil, errors.New("field 'input' must not be empty")
		}
		msgs = append(msgs, map[string]any{"role": "user", "content": s})
		return msgs, nil
	}
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, errors.New("field 'input' must be a string or an array of input items")
	}
	pendingCallID := ""
	pendingName := ""
	for i, it := range items {
		typ, _ := it["type"].(string)
		switch typ {
		case "function_call":
			name, _ := it["name"].(string)
			args, _ := it["arguments"].(string)
			cid, _ := it["call_id"].(string)
			if cid == "" {
				cid, _ = it["id"].(string)
			}
			if cid == "" {
				cid = fmt.Sprintf("call_in_%d", i)
			}
			if name == "" {
				name = "tool"
			}
			msgs = append(msgs, map[string]any{
				"role": "assistant",
				"tool_calls": []any{map[string]any{
					"id":   cid,
					"type": "function",
					"function": map[string]any{
						"name":      name,
						"arguments": args,
					},
				}},
			})
			pendingCallID = cid
			pendingName = name
		case "function_call_output":
			cid, _ := it["call_id"].(string)
			if cid == "" {
				cid = pendingCallID
			}
			if cid == "" {
				cid = fmt.Sprintf("call_in_%d", i)
			}
			text := responsesOutputToText(it["output"])
			msg := map[string]any{"role": "tool", "content": text, "tool_call_id": cid}
			if pendingName != "" {
				msg["name"] = pendingName
				pendingName = ""
			}
			msgs = append(msgs, msg)
			pendingCallID = ""
		case "reasoning":
			// Reasoning items are model-internal; not replayed as chat
			// turns (chatToResponses drops them the same way outbound).
			continue
		default:
			// message / easy input message / item with role+content.
			role, _ := it["role"].(string)
			if role == "" {
				role = "user"
			}
			switch role {
			case "system", "developer":
				role = "system"
			case "assistant", "user", "tool":
			default:
				role = "user"
			}
			content, images := responsesItemContent(it["content"])
			if role == "tool" {
				msgs = append(msgs, map[string]any{"role": "tool", "content": content, "tool_call_id": pendingCallID})
				pendingCallID = ""
				continue
			}
			if strings.TrimSpace(content) == "" && len(images) == 0 {
				// Spec mirrors the outbound guard: empty-content items
				// are rejected upstream — skip, never fail the turn.
				continue
			}
			if len(images) == 0 {
				msgs = append(msgs, map[string]any{"role": role, "content": content})
				continue
			}
			parts := []any{}
			if strings.TrimSpace(content) != "" {
				parts = append(parts, map[string]any{"type": "text", "text": content})
			}
			for _, img := range images {
				parts = append(parts, img)
			}
			msgs = append(msgs, map[string]any{"role": role, "content": parts})
		}
	}
	if len(msgs) == 0 {
		return nil, errors.New("field 'input' must contain at least one non-empty message")
	}
	return msgs, nil
}

// responsesItemContent renders Responses content (string | parts array
// with input_text/input_image/input_file) into chat text + image parts.
func responsesItemContent(raw any) (string, []any) {
	switch c := raw.(type) {
	case nil:
		return "", nil
	case string:
		return c, nil
	case []any:
		var b strings.Builder
		var imgs []any
		for _, p := range c {
			m, ok := p.(map[string]any)
			if !ok {
				continue
			}
			pt, _ := m["type"].(string)
			switch pt {
			case "input_text":
				if t, _ := m["text"].(string); t != "" {
					b.WriteString(t)
				}
			case "input_image":
				url, _ := m["image_url"].(string)
				if url != "" {
					imgs = append(imgs, map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}})
				}
			case "input_file":
				if fd, _ := m["file_data"].(string); fd != "" {
					b.WriteString(fd)
				} else if fu, _ := m["file_url"].(string); fu != "" {
					b.WriteString(fu)
				}
			case "output_text":
				if t, _ := m["text"].(string); t != "" {
					b.WriteString(t)
				}
			default:
				if t, _ := m["text"].(string); t != "" {
					b.WriteString(t)
				}
			}
		}
		return b.String(), imgs
	default:
		return "", nil
	}
}

// responsesContentToText flattens instructions arrays / unknown shapes.
func responsesContentToText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var items []any
	if json.Unmarshal(raw, &items) == nil {
		txt, _ := responsesItemContent(items)
		return txt
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) == nil {
		txt, _ := responsesItemContent(m["content"])
		return txt
	}
	return ""
}

// responsesOutputToText renders function_call_output output (string |
// input_text parts array) as plain text.
func responsesOutputToText(raw any) string {
	if s, ok := raw.(string); ok {
		return s
	}
	txt, _ := responsesItemContent(raw)
	return txt
}

// responsesToolsToChat maps flat Responses tools
// ({type:function,name,description,parameters[,strict]}) to chat tools
// ({type:function,function:{...}}). Non-function tools (web_search etc.)
// pass through untouched — the upstream decides.
func responsesToolsToChat(raw json.RawMessage) json.RawMessage {
	var tools []map[string]any
	if err := json.Unmarshal(raw, &tools); err != nil {
		return raw
	}
	chat := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		typ, _ := t["type"].(string)
		if typ == "" || typ == "function" {
			name, _ := t["name"].(string)
			if name == "" {
				if fn, ok := t["function"].(map[string]any); ok {
					name, _ = fn["name"].(string)
				}
			}
			if name == "" {
				continue
			}
			fn := map[string]any{"name": name}
			if d, ok := t["description"].(string); ok && d != "" {
				fn["description"] = d
			} else {
				fn["description"] = name
			}
			if p, ok := t["parameters"]; ok && p != nil {
				fn["parameters"] = p
			} else {
				fn["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			if st, ok := t["strict"]; ok && st != nil {
				fn["strict"] = st
			}
			entry := map[string]any{"type": "function", "function": fn}
			chat = append(chat, entry)
			continue
		}
		chat = append(chat, t)
	}
	out, err := json.Marshal(chat)
	if err != nil {
		return raw
	}
	return out
}

// responsesToolChoiceToChat maps Responses tool_choice to chat shape.
// "none"/"auto"/"required" pass verbatim; {"type":"function",...} and
// {"type":"allowed_tools",...} become chat {"type","function"}.
func responsesToolChoiceToChat(raw json.RawMessage) json.RawMessage {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		switch s {
		case "none", "auto", "required":
			return raw
		default:
			return nil
		}
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return nil
	}
	typ, _ := m["type"].(string)
	switch typ {
	case "function":
		name, _ := m["name"].(string)
		if name == "" {
			return nil
		}
		out, _ := json.Marshal(map[string]any{"type": "function", "function": map[string]any{"name": name}})
		return out
	case "allowed_tools":
		out, _ := json.Marshal(map[string]any{"type": "allowed_tools", "allowed_tools": m["allowed_tools"]})
		return out
	default:
		return nil
	}
}

// chatCompletionToResponse maps a chat.completion body to a Response
// object + stream.Usage. Text answers become one message item with a
// single output_text part; tool calls become function_call items (with
// matching call_id/name/arguments). finish_reason length → incomplete
// with reason max_output_tokens; error finish → failed with error object.
// usage maps 1:1 including reasoning_tokens passthrough; metadata echoes
// the request metadata; previous_response_id chains into the new id
// lineage is NOT fabricated — echo stays null unless the client sent one
// (kept on the envelope for correlation).
func chatCompletionToResponse(data []byte, in *responsesIn) (map[string]any, *Usage) {
	var v struct {
		ID      string `json:"id"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *Usage `json:"usage"`
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &v)
	created := v.Created
	if created == 0 {
		created = time.Now().Unix()
	}
	respID := "resp_" + newRespHex(12)
	msgID := "msg_" + newRespHex(12)
	if idemID := chatCompletionID(v.ID); idemID != "" {
		respID = idemID
	}
	model := v.Model
	if model == "" {
		model = in.Model
	}
	status := "completed"
	var errObj any
	var incomplete any
	output := []any{}
	if v.Error != nil {
		status = "failed"
		errObj = map[string]any{"code": orStr(v.Error.Code, "server_error"), "message": orStr(v.Error.Message, "upstream error")}
	} else if len(v.Choices) > 0 {
		c := v.Choices[0]
		if c.FinishReason == "length" {
			status = "incomplete"
			incomplete = map[string]any{"reason": "max_output_tokens"}
		} else if c.FinishReason == "content_filter" {
			status = "incomplete"
			incomplete = map[string]any{"reason": "content_filter"}
		} else if c.FinishReason == "error" {
			status = "failed"
			errObj = map[string]any{"code": "server_error", "message": "upstream error"}
		}
		for _, tc := range c.Message.ToolCalls {
			cid := tc.ID
			if cid == "" {
				cid = "call_" + newRespHex(12)
			}
			output = append(output, map[string]any{
				"id": cid, "type": "function_call", "status": "completed",
				"call_id": cid, "name": tc.Function.Name, "arguments": tc.Function.Arguments,
			})
		}
		if strings.TrimSpace(c.Message.Content) != "" {
			output = append(output, map[string]any{
				"id": msgID, "type": "message", "status": "completed", "role": "assistant",
				"content": []any{map[string]any{
					"type": "output_text", "text": c.Message.Content, "annotations": []any{},
				}},
			})
		}
	}
	if output == nil {
		output = []any{}
	}
	var usage any
	if v.Usage != nil {
		usage = map[string]any{
			"input_tokens":  v.Usage.PromptTokens,
			"output_tokens": v.Usage.CompletionTokens,
			"total_tokens":  v.Usage.TotalTokens,
			"input_tokens_details": map[string]any{
				"cached_tokens": v.Usage.CacheRead,
			},
			"output_tokens_details": map[string]any{
				"reasoning_tokens": v.Usage.Reasoning,
			},
		}
	}
	var meta any
	if len(bytes.TrimSpace(in.Metadata)) > 0 && string(bytes.TrimSpace(in.Metadata)) != "null" {
		var m map[string]any
		if json.Unmarshal(in.Metadata, &m) == nil {
			meta = m
		}
	}
	if meta == nil {
		meta = map[string]any{}
	}
	var prevID any
	if strings.TrimSpace(in.PreviousResponseID) != "" {
		prevID = in.PreviousResponseID
	}
	obj := map[string]any{
		"id": respID, "object": "response", "created_at": created,
		"status": status, "error": errObj, "incomplete_details": incomplete,
		"instructions":         responsesInstructionsEcho(in.Instructions),
		"max_output_tokens":    in.MaxOutputTokens,
		"model":                model,
		"output":               output,
		"parallel_tool_calls":  responsesParallelEcho(in.ParallelToolCalls),
		"previous_response_id": prevID,
		"reasoning":            responsesReasoningEcho(in.Reasoning),
		"store":                responsesStoreEcho(in.Store),
		"temperature":          responsesFloatEcho(in.Temperature, 1.0),
		"text":                 map[string]any{"format": map[string]any{"type": "text"}},
		"tool_choice":          responsesToolChoiceEcho(in.ToolChoice),
		"tools":                responsesToolsEcho(in.Tools),
		"top_p":                responsesFloatEcho(in.TopP, 1.0),
		"truncation":           "disabled",
		"usage":                usage,
		"user":                 nil,
		"metadata":             meta,
	}
	return obj, v.Usage
}

// responsesInstructionsEcho renders instructions back onto the envelope
// (string stays string; array flattens to text; absent → nil).
func responsesInstructionsEcho(raw json.RawMessage) any {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return responsesContentToText(raw)
}

func responsesReasoningEcho(raw json.RawMessage) any {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return map[string]any{"effort": nil, "summary": nil}
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) == nil {
		eff, _ := m["effort"].(string)
		sum, _ := m["summary"].(string)
		var e any
		if eff != "" {
			e = eff
		}
		var sm any
		if sum != "" {
			sm = sum
		}
		return map[string]any{"effort": e, "summary": sm}
	}
	var s string
	if json.Unmarshal(raw, &s) == nil && s != "" {
		return map[string]any{"effort": s, "summary": nil}
	}
	return map[string]any{"effort": nil, "summary": nil}
}

func responsesParallelEcho(b *bool) any {
	if b == nil {
		return true
	}
	return *b
}

func responsesStoreEcho(b *bool) any {
	if b == nil {
		return true
	}
	return *b
}

func responsesFloatEcho(f *float64, def float64) any {
	if f == nil {
		return def
	}
	return *f
}

func responsesToolChoiceEcho(raw json.RawMessage) any {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return "auto"
	}
	var v any
	if json.Unmarshal(raw, &v) == nil {
		return v
	}
	return "auto"
}

func responsesToolsEcho(raw json.RawMessage) any {
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return []any{}
	}
	var v any
	if json.Unmarshal(raw, &v) == nil {
		return v
	}
	return []any{}
}

// transcodeChatSSEToResponses relays a chat-completions SSE stream as
// Responses SSE: response.created + response.in_progress, one
// output_item/content_part pair, output_text.delta per content delta,
// function_call_arguments deltas for tool calls, output_text.done +
// content_part.done + output_item.done, then response.completed carrying
// the full Response object (output + usage with reasoning_tokens).
// Non-SSE bodies (plain chat.completion JSON) are synthesized into the
// same event sequence. Every event carries an explicit `event:` line per
// the SSE standard, as in the official example.
func transcodeChatSSEToResponses(w http.ResponseWriter, upstream io.Reader, in *responsesIn, allowed map[string]bool) *Usage {
	respID := "resp_" + newRespHex(12)
	msgID := "msg_" + newRespHex(12)
	created := time.Now().Unix()
	emit := func(event string, payload any) {
		b, _ := json.Marshal(payload)
		_, _ = io.WriteString(w, "event: "+event+"\n")
		_, _ = io.WriteString(w, "data: "+string(b)+"\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}
	base := responseEnvelope(in, respID, created, "in_progress", nil, nil)
	emit("response.created", map[string]any{"type": "response.created", "response": base})
	emit("response.in_progress", map[string]any{"type": "response.in_progress", "response": base})

	// Peek: JSON object (non-SSE upstream) vs SSE stream.
	peek := make([]byte, 2048)
	n, _ := io.ReadFull(upstream, peek)
	peek = peek[:n]
	trimmed := bytes.TrimSpace(peek)
	isSSE := bytes.HasPrefix(trimmed, []byte("data: ")) ||
		bytes.HasPrefix(trimmed, []byte("event: ")) ||
		bytes.Contains(trimmed, []byte("\ndata: "))
	restored := io.MultiReader(bytes.NewReader(peek), upstream)

	var text strings.Builder
	var calls []respCall
	callByIdx := map[int]*respCall{}
	// blockedCall/heldArgs implement the declared-name filter: a call whose
	// name the client never declared is dropped with its arguments, and
	// fragments that arrive before the name are held until it is known.
	blockedCall := map[int]bool{}
	heldArgs := map[int]string{}
	var usage *Usage
	status := "completed"
	var failedErr any

	if !isSSE {
		rawAll, _ := io.ReadAll(restored)
		var v struct {
			Choices []struct {
				Message struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"message"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
			Usage *Usage `json:"usage"`
			Error *struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    string `json:"code"`
			} `json:"error"`
		}
		_ = json.Unmarshal(rawAll, &v)
		usage = v.Usage
		if v.Error != nil {
			status = "failed"
			failedErr = map[string]any{"code": orStr(v.Error.Code, "server_error"), "message": orStr(v.Error.Message, "upstream error")}
		} else if len(v.Choices) > 0 {
			c := v.Choices[0]
			text.WriteString(c.Message.Content)
			for _, tc := range c.Message.ToolCalls {
				// Same declared-name contract as the SSE branch: an invented (or
				// withAgentTools-injected) call must not surface as a function_call
				// item just because the upstream answered plain JSON.
				if allowed != nil && !allowed[tc.Function.Name] {
					continue
				}
				calls = append(calls, respCall{ID: orStr(tc.ID, "call_"+newRespHex(12)), Name: tc.Function.Name, Arguments: tc.Function.Arguments})
			}
			switch c.FinishReason {
			case "length":
				status = "incomplete"
			case "error":
				status = "failed"
				failedErr = map[string]any{"code": "server_error", "message": "upstream error"}
			}
		}
	} else {
		itemAdded := false
		partAdded := false
		sc := bufio.NewScanner(restored)
		sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
		emitDelta := func(delta string) {
			if !itemAdded {
				emit("response.output_item.added", map[string]any{
					"type": "response.output_item.added", "output_index": 0,
					"item": map[string]any{"id": msgID, "type": "message", "status": "in_progress", "role": "assistant", "content": []any{}},
				})
				itemAdded = true
			}
			if !partAdded {
				emit("response.content_part.added", map[string]any{
					"type": "response.content_part.added", "item_id": msgID, "output_index": 0, "content_index": 0,
					"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
				})
				partAdded = true
			}
			emit("response.output_text.delta", map[string]any{
				"type": "response.output_text.delta", "item_id": msgID, "output_index": 0, "content_index": 0, "delta": delta,
			})
		}
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			payload := strings.TrimPrefix(line, "data: ")
			if payload == "[DONE]" {
				continue
			}
			var ch struct {
				Choices []struct {
					Delta struct {
						Content   string `json:"content"`
						ToolCalls []struct {
							Index    int    `json:"index"`
							ID       string `json:"id"`
							Function struct {
								Name      string `json:"name"`
								Arguments string `json:"arguments"`
							} `json:"function"`
						} `json:"tool_calls"`
					} `json:"delta"`
					FinishReason string `json:"finish_reason"`
				} `json:"choices"`
				Usage *Usage `json:"usage"`
				Error *struct {
					Message string `json:"message"`
					Type    string `json:"type"`
					Code    string `json:"code"`
				} `json:"error"`
				Type string `json:"type"`
			}
			if json.Unmarshal([]byte(payload), &ch) != nil {
				continue
			}
			if ch.Usage != nil {
				usage = ch.Usage
			}
			if ch.Error != nil && (ch.Error.Message != "" || ch.Error.Type != "" || ch.Error.Code != "") {
				status = "failed"
				failedErr = map[string]any{"code": orStr(ch.Error.Code, "server_error"), "message": orStr(ch.Error.Message, "upstream error")}
				continue
			}
			for _, c := range ch.Choices {
				if c.Delta.Content != "" {
					text.WriteString(c.Delta.Content)
					emitDelta(c.Delta.Content)
				}
				for _, tc := range c.Delta.ToolCalls {
					if blockedCall[tc.Index] {
						continue
					}
					cp := callByIdx[tc.Index]
					if cp == nil {
						calls = append(calls, respCall{ID: tc.ID, Index: tc.Index, Name: tc.Function.Name})
						cp = &calls[len(calls)-1]
						callByIdx[tc.Index] = cp
					}
					if tc.ID != "" {
						cp.ID = tc.ID
					}
					if tc.Function.Name != "" {
						cp.Name = tc.Function.Name
						// The Responses relay must obey the same declared-name
						// contract as the chat path: an invented call is dropped
						// with its argument fragments, never surfaced as a
						// completed function_call (reviewer finding 2).
						if allowed != nil && !allowed[cp.Name] {
							blockedCall[tc.Index] = true
							delete(heldArgs, tc.Index)
							continue
						}
						if held := heldArgs[tc.Index]; held != "" {
							cp.Arguments += held
							emit("response.function_call_arguments.delta", map[string]any{
								"type":    "response.function_call_arguments.delta",
								"item_id": orStr(cp.ID, msgID), "output_index": len(calls) - 1,
								"delta": held,
							})
							delete(heldArgs, tc.Index)
						}
					}
					if tc.Function.Arguments != "" {
						if cp.Name == "" && allowed != nil {
							// Name not seen yet: hold the fragment until it is,
							// otherwise an undeclared call's arguments would
							// already be on the wire.
							heldArgs[tc.Index] += tc.Function.Arguments
							continue
						}
						cp.Arguments += tc.Function.Arguments
						emit("response.function_call_arguments.delta", map[string]any{
							"type":    "response.function_call_arguments.delta",
							"item_id": orStr(cp.ID, msgID), "output_index": len(calls) - 1,
							"delta": tc.Function.Arguments,
						})
					}
				}
				switch c.FinishReason {
				case "length":
					status = "incomplete"
				case "content_filter":
					status = "incomplete"
				case "error":
					status = "failed"
					failedErr = map[string]any{"code": "server_error", "message": "upstream error"}
				}
			}
		}
		if sc.Err() != nil {
			slog.Debug("[responses-in] chat SSE scan err", "err", sc.Err())
		}
	}

	final := text.String()
	output := []any{}
	// Close out per spec: output_text.done + content_part.done +
	// output_item.done for text; output_item.added/done per function call.
	if strings.TrimSpace(final) != "" || len(calls) == 0 {
		streamed := isSSE && text.Len() > 0
		if !streamed && strings.TrimSpace(final) != "" {
			emit("response.output_item.added", map[string]any{
				"type": "response.output_item.added", "output_index": 0,
				"item": map[string]any{"id": msgID, "type": "message", "status": "in_progress", "role": "assistant", "content": []any{}},
			})
			emit("response.content_part.added", map[string]any{
				"type": "response.content_part.added", "item_id": msgID, "output_index": 0, "content_index": 0,
				"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
			})
			emit("response.output_text.delta", map[string]any{
				"type": "response.output_text.delta", "item_id": msgID, "output_index": 0, "content_index": 0, "delta": final,
			})
		}
		emit("response.output_text.done", map[string]any{
			"type": "response.output_text.done", "item_id": msgID, "output_index": 0, "content_index": 0, "text": final,
		})
		emit("response.content_part.done", map[string]any{
			"type": "response.content_part.done", "item_id": msgID, "output_index": 0, "content_index": 0,
			"part": map[string]any{"type": "output_text", "text": final, "annotations": []any{}},
		})
		emit("response.output_item.done", map[string]any{
			"type": "response.output_item.done", "output_index": 0,
			"item": map[string]any{"id": msgID, "type": "message", "status": "completed", "role": "assistant",
				"content": []any{map[string]any{"type": "output_text", "text": final, "annotations": []any{}}}},
		})
		output = append(output, map[string]any{
			"id": msgID, "type": "message", "status": "completed", "role": "assistant",
			"content": []any{map[string]any{"type": "output_text", "text": final, "annotations": []any{}}},
		})
	}
	for i, c := range calls {
		if blockedCall[c.Index] {
			continue
		}
		cid := c.ID
		if cid == "" {
			cid = "call_" + newRespHex(12)
			calls[i].ID = cid
		}
		name := c.Name
		if name == "" {
			name = "tool"
		}
		emit("response.output_item.added", map[string]any{
			"type": "response.output_item.added", "output_index": len(output),
			"item": map[string]any{"id": cid, "type": "function_call", "status": "in_progress", "call_id": cid, "name": name, "arguments": ""},
		})
		emit("response.output_item.done", map[string]any{
			"type": "response.output_item.done", "output_index": len(output),
			"item": map[string]any{"id": cid, "type": "function_call", "status": "completed", "call_id": cid, "name": name, "arguments": c.Arguments},
		})
		output = append(output, map[string]any{
			"id": cid, "type": "function_call", "status": "completed",
			"call_id": cid, "name": name, "arguments": c.Arguments,
		})
	}
	if output == nil {
		output = []any{}
	}
	if status == "failed" {
		if failedErr == nil {
			failedErr = map[string]any{"code": "server_error", "message": "upstream error"}
		}
		done := responseEnvelope(in, respID, created, "failed", output, usage)
		done["error"] = failedErr
		emit("response.failed", map[string]any{"type": "response.failed", "response": done})
	} else if status == "incomplete" {
		done := responseEnvelope(in, respID, created, "incomplete", output, usage)
		done["incomplete_details"] = map[string]any{"reason": "max_output_tokens"}
		emit("response.incomplete", map[string]any{"type": "response.incomplete", "response": done})
	} else {
		done := responseEnvelope(in, respID, created, "completed", output, usage)
		emit("response.completed", map[string]any{"type": "response.completed", "response": done})
	}
	return usage
}

// respCall accumulates one function call across chat-SSE tool deltas.
type respCall struct {
	ID        string
	Index     int
	Name      string
	Arguments string
}

// responseEnvelope builds the Response object carried by created /
// in_progress / completed events: id resp_*, object=response, created_at,
// model, status, output, usage (with reasoning_tokens + cached_tokens),
// plus echoed request fields (instructions, tools, tool_choice,
// temperature, top_p, parallel_tool_calls, reasoning, store, metadata).
func responseEnvelope(in *responsesIn, id string, created int64, status string, output []any, usage *Usage) map[string]any {
	if output == nil {
		output = []any{}
	}
	var u any
	if usage != nil {
		u = map[string]any{
			"input_tokens":  usage.PromptTokens,
			"output_tokens": usage.CompletionTokens,
			"total_tokens":  usage.TotalTokens,
			"input_tokens_details": map[string]any{
				"cached_tokens": usage.CacheRead,
			},
			"output_tokens_details": map[string]any{
				"reasoning_tokens": usage.Reasoning,
			},
		}
	}
	var meta any
	if len(bytes.TrimSpace(in.Metadata)) > 0 && string(bytes.TrimSpace(in.Metadata)) != "null" {
		var m map[string]any
		if json.Unmarshal(in.Metadata, &m) == nil {
			meta = m
		}
	}
	if meta == nil {
		meta = map[string]any{}
	}
	var prevID any
	if strings.TrimSpace(in.PreviousResponseID) != "" {
		prevID = in.PreviousResponseID
	}
	return map[string]any{
		"id": id, "object": "response", "created_at": created,
		"status": status, "error": nil, "incomplete_details": nil,
		"instructions":         responsesInstructionsEcho(in.Instructions),
		"max_output_tokens":    in.MaxOutputTokens,
		"model":                in.Model,
		"output":               output,
		"parallel_tool_calls":  responsesParallelEcho(in.ParallelToolCalls),
		"previous_response_id": prevID,
		"reasoning":            responsesReasoningEcho(in.Reasoning),
		"store":                responsesStoreEcho(in.Store),
		"temperature":          responsesFloatEcho(in.Temperature, 1.0),
		"text":                 map[string]any{"format": map[string]any{"type": "text"}},
		"tool_choice":          responsesToolChoiceEcho(in.ToolChoice),
		"tools":                responsesToolsEcho(in.Tools),
		"top_p":                responsesFloatEcho(in.TopP, 1.0),
		"truncation":           "disabled",
		"usage":                u,
		"user":                 nil,
		"metadata":             meta,
	}
}

// writeResponsesErr writes a Responses-style JSON error:
// {"error":{"code","message","type"}} with the honest HTTP status
// (4xx passthrough, 5xx upstream). Type mirrors OpenAI's envelope
func bodyHash(b []byte) []byte {
	h := 0
	for _, c := range b {
		h = h*31 + int(c)
	}
	return []byte(fmt.Sprintf("%x", h))
}

func chatCompletionID(id string) string {
	// Preserve resp_* ids end to end when the chat layer already minted
	// one (converted zen bodies); chatcmpl-* ids stay chat-scoped.
	if strings.HasPrefix(id, "resp_") {
		return id
	}
	return ""
}

func newRespHex(n int) string {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strings.Repeat("0", 2*n)[:2*n]
	}
	return hex.EncodeToString(b[:n])
}

func orStr(s, def string) string {
	if s != "" {
		return s
	}
	return def
}
