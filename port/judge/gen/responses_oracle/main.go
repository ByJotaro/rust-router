package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
)

type cmd struct {
	Op      string          `json:"op"`
	Body    json.RawMessage `json:"body"`
	Request json.RawMessage `json:"request"`
	Chat    json.RawMessage `json:"chat"`
	SSE     string          `json:"sse"`
	Allowed []string        `json:"allowed"`
}

func main() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	enc := json.NewEncoder(os.Stdout)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var c cmd
		if err := json.Unmarshal(line, &c); err != nil {
			_ = enc.Encode(map[string]any{"ok": false, "error": "cmd: " + err.Error()})
			continue
		}
		switch c.Op {
		case "request":
			var in responsesIn
			if err := json.Unmarshal(c.Body, &in); err != nil {
				_ = enc.Encode(map[string]any{"ok": false, "error": "unmarshal: " + err.Error()})
				continue
			}
			out, err := responsesInToChat(&in)
			if err != nil {
				_ = enc.Encode(map[string]any{"ok": false, "error": err.Error()})
				continue
			}
			var v any
			if err := json.Unmarshal(out, &v); err != nil {
				_ = enc.Encode(map[string]any{"ok": false, "error": "out: " + err.Error()})
				continue
			}
			_ = enc.Encode(map[string]any{"ok": true, "out": v})
		case "response":
			var in responsesIn
			if err := json.Unmarshal(c.Request, &in); err != nil {
				_ = enc.Encode(map[string]any{"ok": false, "error": "req: " + err.Error()})
				continue
			}
			obj, usage := chatCompletionToResponse(c.Chat, &in)
			var u any
			b, _ := json.Marshal(usage)
			_ = json.Unmarshal(b, &u)
			_ = enc.Encode(map[string]any{"ok": true, "out": obj, "usage": u})
		case "stream":
			var in responsesIn
			if err := json.Unmarshal(c.Request, &in); err != nil {
				_ = enc.Encode(map[string]any{"ok": false, "error": "req: " + err.Error()})
				continue
			}
			var allowed map[string]bool
			if c.Allowed != nil {
				allowed = map[string]bool{}
				for _, n := range c.Allowed {
					allowed[n] = true
				}
			}
			rec := httptest.NewRecorder()
			usage := transcodeChatSSEToResponses(rec, stringsReader(c.SSE), &in, allowed)
			var u any
			b, _ := json.Marshal(usage)
			_ = json.Unmarshal(b, &u)
			_ = enc.Encode(map[string]any{"ok": true, "sse": rec.Body.String(), "usage": u})
		default:
			_ = enc.Encode(map[string]any{"ok": false, "error": fmt.Sprintf("unknown op %q", c.Op)})
		}
	}
}
