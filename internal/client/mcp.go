package client

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"
)

// MCP: streamable HTTP без серверных потоков — каждый POST получает JSON-ответ.
// Клиентам, которые просят text/event-stream, отдаём application/json (спецификация это разрешает).

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (r rpcRequest) notification() bool {
	return len(r.ID) == 0 || string(r.ID) == "null"
}

func errResponse(id json.RawMessage, code int, msg string) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: code, Message: msg}}
}

func (l *Local) handleMCPPost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	body = []byte(strings.TrimSpace(string(body)))
	if len(body) == 0 {
		http.Error(w, "empty body", http.StatusBadRequest)
		return
	}
	var batch bool
	var reqs []rpcRequest
	if body[0] == '[' {
		batch = true
		if err := json.Unmarshal(body, &reqs); err != nil {
			writeJSON(w, errResponse(nil, -32700, "parse error"))
			return
		}
	} else {
		var one rpcRequest
		if err := json.Unmarshal(body, &one); err != nil {
			writeJSON(w, errResponse(nil, -32700, "parse error"))
			return
		}
		reqs = []rpcRequest{one}
	}
	var resps []rpcResponse
	for _, req := range reqs {
		if req.notification() {
			continue
		}
		if req.Method == "initialize" && r.Header.Get("Mcp-Session-Id") == "" {
			var sid [8]byte
			rand.Read(sid[:])
			w.Header().Set("Mcp-Session-Id", hex.EncodeToString(sid[:]))
		}
		resps = append(resps, l.dispatchRPC(r, req))
	}
	if len(resps) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if batch {
		writeJSON(w, resps)
		return
	}
	writeJSON(w, resps[0])
}

func (l *Local) dispatchRPC(r *http.Request, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		json.Unmarshal(req.Params, &p)
		ver := p.ProtocolVersion
		switch ver {
		case "2024-11-05", "2025-03-26", "2025-06-18":
		default:
			ver = "2025-06-18"
		}
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{
			"protocolVersion": ver,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "oclink", "version": Version},
			"instructions": "Доступ к компьютерам OpenComputers через мост rm. Начните с list_machines (uid — 9 цифр). " +
				"Для файлов: list_dir / read_file / write_file; для команд: exec (одноразово) или shell_open+shell_write+shell_read (интерактивно); " +
				"screenshot — снимок игрового экрана; type_text — ввод в игровой терминал.",
		}}
	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		type schema struct {
			Type       string         `json:"type"`
			Properties map[string]any `json:"properties"`
			Required   []string       `json:"required,omitempty"`
		}
		tools := make([]map[string]any, 0, len(Tools))
		for _, t := range Tools {
			var sc schema
			if json.Unmarshal([]byte(t.Schema), &sc) != nil {
				sc = schema{Type: "object"}
			}
			tools = append(tools, map[string]any{"name": t.Name, "description": t.Desc, "inputSchema": sc})
		}
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": tools}}
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil || p.Name == "" {
			return errResponse(req.ID, -32602, "invalid params: name required")
		}
		t := FindTool(p.Name)
		if t == nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: toolResult(Result{}, fmt.Errorf("unknown tool %q", p.Name), true)}
		}
		res, err := t.Run(r.Context(), l, p.Arguments)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: toolResult(res, err, true)}
		}
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: toolResult(res, nil, false)}
	case "resources/list":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"resources": []any{}}}
	case "prompts/list":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"prompts": []any{}}}
	case "":
		return errResponse(req.ID, -32600, "invalid request")
	}
	return errResponse(req.ID, -32601, "method not found: "+req.Method)
}

func toolResult(res Result, err error, isErr bool) map[string]any {
	content := []map[string]any{}
	if err != nil {
		text := err.Error()
		if res.Text != "" {
			text = res.Text + "\n" + text
		}
		content = append(content, map[string]any{"type": "text", "text": text})
		return map[string]any{"content": content, "isError": true}
	}
	if len(res.Image) > 0 {
		content = append(content, map[string]any{"type": "image", "data": b64(res.Image), "mimeType": "image/png"})
	}
	text := res.Text
	if text == "" && res.JSON != nil {
		b, _ := json.MarshalIndent(res.JSON, "", "  ")
		text = string(b)
	}
	if text != "" && !utf8.ValidString(text) {
		text = strings.ToValidUTF8(text, "\uFFFD")
	}
	if text != "" {
		content = append(content, map[string]any{"type": "text", "text": text})
	}
	if len(content) == 0 {
		content = append(content, map[string]any{"type": "text", "text": "ok"})
	}
	return map[string]any{"content": content, "isError": isErr}
}
