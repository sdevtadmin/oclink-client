package client_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"oclink/internal/client"
	"oclink/internal/hub"
	"oclink/internal/ocsim"
	"oclink/internal/shot"
)

type env struct {
	hubURL string
	wsURL  string
	state  string
	t      *testing.T
}

type quietLogger struct{ t *testing.T }

func (q quietLogger) Printf(format string, a ...any) { q.t.Logf(format, a...) }

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func startEnv(t *testing.T) *env {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	hp := freePort(t)
	state := t.TempDir()
	h, err := hub.New(hub.Config{Listen: fmt.Sprintf("127.0.0.1:%d", hp), StateDir: state, PollWait: 2 * time.Second, OfflineAfter: 2 * time.Second, Log: quietLogger{t}})
	if err != nil {
		t.Fatal(err)
	}
	go h.Run(ctx)
	e := &env{hubURL: fmt.Sprintf("http://127.0.0.1:%d", hp), wsURL: fmt.Sprintf("ws://127.0.0.1:%d/ws", hp), state: state, t: t}
	for i := 0; i < 50; i++ {
		if resp, err := http.Get(e.hubURL + "/healthz"); err == nil {
			resp.Body.Close()
			return e
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("hub not up")
	return nil
}

func (e *env) sim(token, uid string) context.CancelFunc {
	sctx, cancel := context.WithCancel(context.Background())
	e.t.Cleanup(cancel)
	go ocsim.Run(sctx, ocsim.Options{Hub: e.hubURL, Token: token, UID: uid})
	return cancel
}

func (e *env) link(t *testing.T) *client.Link {
	t.Helper()
	l, err := client.Dial(context.Background(), e.wsURL, quietLogger{t})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	return l
}

func (e *env) waitOnline(t *testing.T, l *client.Link, token, uid string, online bool) {
	t.Helper()
	for i := 0; i < 100; i++ {
		items, err := l.List(context.Background(), token)
		if err == nil {
			for _, it := range items {
				if it.UID == uid && it.Online == online {
					return
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("machine %s online=%v not reached", uid, online)
}

func TestEndToEnd(t *testing.T) {
	e := startEnv(t)
	e.sim("test", "123456789")
	l := e.link(t)
	e.waitOnline(t, l, "test", "123456789", true)

	items, err := l.List(context.Background(), "test")
	if err != nil || len(items) != 1 {
		t.Fatalf("list: %v %v", err, items)
	}
	if items[0].Info == nil || items[0].Info.OS != "OpenSim 1.8.10" || items[0].Info.W != 50 {
		t.Fatalf("info: %+v", items[0].Info)
	}

	if _, err := l.Attach(context.Background(), "notright", "123456789"); err == nil {
		t.Fatal("attach with wrong token must fail")
	}
	if _, err := l.Attach(context.Background(), "test", "000000000"); err == nil {
		t.Fatal("attach to unknown uid must fail")
	}

	m, err := l.Attach(context.Background(), "test", "123456789")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	r, err := m.Exec(ctx, "echo hello world", nil)
	if err != nil || r.Code != 0 || string(r.Stdout) != "hello world\n" || len(r.Stderr) != 0 {
		t.Fatalf("exec echo: %v %+v", err, r)
	}
	r, err = m.Exec(ctx, "unicode", nil)
	if err != nil || string(r.Stdout) != "Привет, мир! Ω ± ×\n" {
		t.Fatalf("exec unicode: %v %q", err, r.Stdout)
	}
	r, err = m.Exec(ctx, "stderr", nil)
	if err != nil || len(r.Stdout) != 0 || string(r.Stderr) != "это stderr\n" {
		t.Fatalf("exec stderr: %v %q %q", err, r.Stdout, r.Stderr)
	}
	r, err = m.Exec(ctx, "fail 3", nil)
	if err != nil || r.Code != 3 {
		t.Fatalf("exec fail: %v %+v", err, r)
	}
	r, err = m.Exec(ctx, "read", &client.ExecOptions{Stdin: []byte("abc\n")})
	if err != nil || string(r.Stdout) != "got: abc\n" {
		t.Fatalf("exec read stdin: %v %q", err, r.Stdout)
	}

	s, err := m.OpenShell(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	readUntil := func(needle string) string {
		var got string
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			wctx, cancel := context.WithTimeout(ctx, time.Second)
			data, exited, _ := s.Wait(wctx)
			cancel()
			got += string(data)
			if strings.Contains(got, needle) || exited {
				break
			}
		}
		return got
	}
	if got := readUntil("$ "); !strings.HasSuffix(got, "$ ") {
		t.Fatalf("prompt: %q", got)
	}
	s.WriteString("pwd\n")
	if got := readUntil("$ "); got != "/home\n$ " {
		t.Fatalf("pwd: %q", got)
	}
	s.WriteString("cd /tmp\npwd\n")
	if got := readUntil("/tmp\n$ "); got != "$ /tmp\n$ " {
		t.Fatalf("cd+pwd: %q", got)
	}
	s.WriteString("exit\n")
	for i := 0; i < 100; i++ {
		s.Wait(ctx)
		if ex, _, _ := s.ExitStatus(); ex {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if ex, code, _ := s.ExitStatus(); !ex || code != 0 {
		t.Fatalf("session must exit with 0: %v %d", ex, code)
	}

	sh, err := m.Shot(ctx)
	if err != nil || sh.W != 50 || sh.H != 16 || len(sh.R) != 16 {
		t.Fatalf("shot: %v %+v", err, sh)
	}
	if txt := shot.Text(sh); !strings.Contains(txt, "привет, мир!") {
		t.Fatalf("shot text: %q", txt)
	}
	png, err := shot.PNG(sh)
	if err != nil || len(png) < 500 || !bytes.HasPrefix(png, []byte("\x89PNG")) {
		t.Fatalf("png: %v %d", err, len(png))
	}
	_ = os.WriteFile(filepath.Join(os.TempDir(), "oclink-test-shot.png"), png, 0o644)
	if ansi := shot.ANSI(sh); !strings.Contains(ansi, "\x1b[38;2;85;255;85;48;2;0;0;0m") {
		t.Fatalf("ansi: %q", ansi)
	}
	if err := m.Type(ctx, "hello\n"); err != nil {
		t.Fatal(err)
	}
	if sh, _ = m.Shot(ctx); !strings.Contains(shot.Text(sh), "$ hello") {
		t.Fatalf("type: %q", shot.Text(sh))
	}

	blob := []byte{0, 1, 2, 255, 254, '\n', 'x'}
	if n, err := m.WriteFile(ctx, "/home/x.bin", blob, false); err != nil || n != int64(len(blob)) {
		t.Fatalf("write: %v %d", err, n)
	}
	if b, err := m.ReadFile(ctx, "/home/x.bin"); err != nil || !bytes.Equal(b, blob) {
		t.Fatalf("read: %v %v", err, b)
	}
	big := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	if n, err := m.WriteFile(ctx, "/home/big.bin", big, false); err != nil || n != int64(len(big)) {
		t.Fatalf("write big: %v %d", err, n)
	}
	if b, err := m.ReadFile(ctx, "/home/big.bin"); err != nil || !bytes.Equal(b, big) {
		t.Fatalf("read big: %v %d", err, len(b))
	}
	entries, err := m.Ls(ctx, "/home")
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, en := range entries {
		names[en.Name] = true
	}
	if !names["x.bin"] || !names["big.bin"] {
		t.Fatalf("ls: %+v", entries)
	}
	if k, n, err := m.Stat(ctx, "/home/x.bin"); err != nil || k != "f" || n != int64(len(blob)) {
		t.Fatalf("stat: %v %s %d", err, k, n)
	}
	if vals, err := m.Lua(ctx, "return 1"); err != nil || len(vals) != 1 || string(vals[0]) != `"sim"` {
		t.Fatalf("lua: %v %v", err, vals)
	}

	ep, err := client.ListenEndpoint(m, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	conn, err := net.Dial("tcp", ep.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	hello, _ := br.ReadString('\n')
	if !strings.Contains(hello, `"t":"hello"`) || !strings.Contains(hello, `"uid":"123456789"`) {
		t.Fatalf("hello: %q", hello)
	}
	fmt.Fprintf(conn, "%s\n", `{"i":"a","m":"exec","a":{"c":"echo from endpoint"}}`)
	var got string
	done := false
	for i := 0; i < 30 && !done; i++ {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		got += line
		if strings.Contains(line, `"t":"res"`) {
			if !strings.Contains(line, `"ok":true`) {
				t.Fatalf("res: %s", line)
			}
			done = true
		}
	}
	if !strings.Contains(got, `"d":"ZnJvbSBlbmRwb2ludAo="`) {
		t.Fatalf("endpoint out: %s", got)
	}
	fmt.Fprintf(conn, "%s\n", `{"i":"b","m":"shell","a":{}}`)
	sid := ""
	for i := 0; i < 30 && sid == ""; i++ {
		line, _ := br.ReadString('\n')
		if strings.Contains(line, `"t":"res"`) {
			var rr struct {
				R struct{ S string } `json:"r"`
			}
			json.Unmarshal([]byte(line), &rr)
			sid = rr.R.S
		}
	}
	if sid == "" {
		t.Fatal("no sid from endpoint")
	}
	fmt.Fprintf(conn, "{\"i\":\"%s\",\"m\":\"in\",\"a\":{\"d\":\"ZWNobyBlcC1vawo=\"}}\n", sid)
	readMsg := func() map[string]any {
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		line, err := br.ReadString('\n')
		if err != nil {
			return nil
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil {
			return nil
		}
		return m
	}
	found := false
	for i := 0; i < 40 && !found; i++ {
		m := readMsg()
		if m == nil {
			break
		}
		if m["i"] == sid && m["t"] == "out" && strings.Contains(fmt.Sprint(m["d"]), "ZXAtb2sK") {
			found = true
		}
	}
	if !found {
		t.Fatal("no pwd output from endpoint session")
	}
	fmt.Fprintf(conn, "{\"i\":\"%s\",\"m\":\"close\"}\n", sid)
	exited := false
	for i := 0; i < 40 && !exited; i++ {
		m := readMsg()
		if m == nil {
			break
		}
		if m["i"] == sid && m["t"] == "exit" {
			exited = true
		}
	}
	if !exited {
		t.Fatal("no exit from endpoint session")
	}
}

func TestLocalElection(t *testing.T) {
	e := startEnv(t)
	e.sim("tok1", "111111111")
	e.sim("tok2", "222222222")
	lp := freePort(t)
	ctxA, cancelA := context.WithCancel(context.Background())
	lA := e.link(t)
	e.waitOnline(t, lA, "tok1", "111111111", true)
	e.waitOnline(t, lA, "tok2", "222222222", true)
	if _, err := lA.Attach(ctxA, "tok1", "111111111"); err != nil {
		t.Fatal(err)
	}
	locA := client.NewLocal(lA, fmt.Sprintf("127.0.0.1:%d", lp), "", quietLogger{t})
	locA.Start(ctxA)
	lB := e.link(t)
	if _, err := lB.Attach(context.Background(), "tok2", "222222222"); err != nil {
		t.Fatal(err)
	}
	locB := client.NewLocal(lB, fmt.Sprintf("127.0.0.1:%d", lp), "", quietLogger{t})
	locB.Start(context.Background())
	wait := func(what string, cond func() bool) {
		for i := 0; i < 80; i++ {
			if cond() {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("timeout: %s", what)
	}
	wait("A main", locA.IsMain)
	wait("B not main", func() bool { return !locB.IsMain() })
	wait("A knows both machines", func() bool {
		ms, _ := locA.ListMachines(context.Background())
		return len(ms) == 2
	})
	call := func(path string, body string) (int, string) {
		resp, err := http.Post(fmt.Sprintf("http://127.0.0.1:%d%s", lp, path), "application/json", strings.NewReader(body))
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	code, body := call("/api/exec", `{"uid":"111111111","command":"echo from rest"}`)
	if code != 200 || !strings.Contains(body, `"stdout": "from rest\n"`) {
		t.Fatalf("rest exec: %d %s", code, body)
	}
	code, body = call("/api/exec", `{"uid":"222222222","command":"echo машина б"}`)
	if code != 200 || !strings.Contains(body, "машина б") {
		t.Fatalf("rest exec B: %d %s", code, body)
	}
	cancelA()
	lA.Close()
	wait("B becomes main", locB.IsMain)
	wait("B lists own machine", func() bool {
		ms, _ := locB.ListMachines(context.Background())
		return len(ms) == 1 && ms[0].UID == "222222222"
	})
	code, body = call("/api/exec", `{"uid":"222222222","command":"echo after failover"}`)
	if code != 200 || !strings.Contains(body, "after failover") {
		t.Fatalf("exec after failover: %d %s", code, body)
	}
}

func TestMCP(t *testing.T) {
	e := startEnv(t)
	e.sim("test", "333333333")
	l := e.link(t)
	e.waitOnline(t, l, "test", "333333333", true)
	if _, err := l.Attach(context.Background(), "test", "333333333"); err != nil {
		t.Fatal(err)
	}
	lp := freePort(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loc := client.NewLocal(l, fmt.Sprintf("127.0.0.1:%d", lp), "", quietLogger{t})
	loc.Start(ctx)
	for i := 0; i < 50 && !loc.IsMain(); i++ {
		time.Sleep(100 * time.Millisecond)
	}
	rpc := func(method string, params any, id any) map[string]any {
		req := map[string]any{"jsonrpc": "2.0", "method": method}
		if params != nil {
			req["params"] = params
		}
		if id != nil {
			req["id"] = id
		}
		b, _ := json.Marshal(req)
		resp, err := http.Post(fmt.Sprintf("http://127.0.0.1:%d/mcp", lp), "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		json.NewDecoder(resp.Body).Decode(&out)
		return out
	}
	init := rpc("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test", "version": "1"}}, 1)
	if init["error"] != nil || init["result"] == nil {
		t.Fatalf("initialize: %v", init)
	}
	if r := init["result"].(map[string]any); r["protocolVersion"] != "2025-06-18" {
		t.Fatalf("protocolVersion: %v", r)
	}
	if p := rpc("ping", nil, 2); p["error"] != nil {
		t.Fatalf("ping: %v", p)
	}
	tl := rpc("tools/list", nil, 3)
	tools := tl["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 18 {
		t.Fatalf("tools: %d", len(tools))
	}
	tc := func(name string, args map[string]any) map[string]any {
		r := rpc("tools/call", map[string]any{"name": name, "arguments": args}, 9)
		res, ok := r["result"].(map[string]any)
		if !ok {
			t.Fatalf("tools/call %s: %v", name, r)
		}
		return res
	}
	contentText := func(r map[string]any) string {
		parts := r["content"].([]any)
		var sb strings.Builder
		for _, p := range parts {
			m := p.(map[string]any)
			if m["type"] == "text" {
				sb.WriteString(m["text"].(string))
			}
		}
		return sb.String()
	}
	r := tc("exec", map[string]any{"uid": "333333333", "command": "echo via mcp"})
	if r["isError"] == true || !strings.Contains(contentText(r), "via mcp") {
		t.Fatalf("exec tool: %v", r)
	}
	r = tc("screenshot", map[string]any{"uid": "333333333"})
	img, ok := r["content"].([]any)[0].(map[string]any)
	if !ok || img["type"] != "image" || img["mimeType"] != "image/png" || len(img["data"].(string)) < 100 {
		t.Fatalf("screenshot tool: %v", r)
	}
	r = tc("write_file", map[string]any{"uid": "333333333", "path": "/home/dep/a.lua", "content": "print(1)\n"})
	if r["isError"] == true {
		t.Fatalf("write_file: %v", r)
	}
	r = tc("read_file", map[string]any{"uid": "333333333", "path": "/home/dep/a.lua"})
	if !strings.Contains(contentText(r), "print(1)") {
		t.Fatalf("read_file: %v", r)
	}
	r = tc("list_dir", map[string]any{"uid": "333333333", "path": "/home/dep"})
	if !strings.Contains(contentText(r), "a.lua") {
		t.Fatalf("list_dir: %v", r)
	}
	r = tc("shell_open", map[string]any{"uid": "333333333"})
	if r["isError"] == true {
		t.Fatalf("shell_open: %v", r)
	}
	var rr map[string]any
	json.Unmarshal([]byte(contentText(r)), &rr)
	sid, _ := rr["sid"].(string)
	if sid == "" {
		t.Fatalf("no sid: %v", r)
	}
	tc("shell_write", map[string]any{"sid": sid, "data": "echo in session\n"})
	var out strings.Builder
	for i := 0; i < 6 && !strings.Contains(out.String(), "in session"); i++ {
		r = tc("shell_read", map[string]any{"sid": sid, "wait_ms": 2000})
		out.WriteString(contentText(r))
	}
	if !strings.Contains(out.String(), "in session") {
		t.Fatalf("shell_read: %v", r)
	}
	r = tc("shell_close", map[string]any{"sid": sid})
	if r["isError"] == true {
		t.Fatalf("shell_close: %v", r)
	}
	r = tc("exec", map[string]any{"uid": "000000000", "command": "x"})
	if r["isError"] != true {
		t.Fatalf("unknown uid must be error: %v", r)
	}
}

func TestOfflineAndPersistence(t *testing.T) {
	e := startEnv(t)
	cancelSim := e.sim("test", "444444444")
	l := e.link(t)
	e.waitOnline(t, l, "test", "444444444", true)
	m, err := l.Attach(context.Background(), "test", "444444444")
	if err != nil {
		t.Fatal(err)
	}
	cancelSim()
	e.waitOnline(t, l, "test", "444444444", false)
	if _, err := m.Exec(context.Background(), "echo x", nil); err == nil {
		t.Fatal("exec on offline machine must fail")
	}
	items, _ := l.List(context.Background(), "test")
	if len(items) != 1 || items[0].UID != "444444444" || items[0].Online {
		t.Fatalf("offline list: %+v", items)
	}
	b, err := os.ReadFile(filepath.Join(e.state, "machines.json"))
	if err != nil || !strings.Contains(string(b), "444444444") || strings.Contains(string(b), "test") {
		t.Fatalf("state: %v %s", err, b)
	}
	e.sim("test", "444444444")
	e.waitOnline(t, l, "test", "444444444", true)
	if r, err := m.Exec(context.Background(), "echo back", nil); err != nil || string(r.Stdout) != "back\n" {
		t.Fatalf("exec after return: %v", err)
	}
	items, _ = l.List(context.Background(), "other")
	if len(items) != 0 {
		t.Fatalf("other token list: %+v", items)
	}
}
