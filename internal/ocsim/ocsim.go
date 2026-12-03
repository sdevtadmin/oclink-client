// Package ocsim — имитатор агента OpenComputers для тестов: говорит с хабом ровно так,
// как Lua-агент (HTTPS long-poll, NDJSON, base64), и изображает компьютер с экраном,
// файловой системой и shell.
package ocsim

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"oclink/internal/proto"
)

// Options — параметры имитатора.
type Options struct {
	Hub     string // http://127.0.0.1:7778
	Token   string
	UID     string
	Root    string // корень «диска» (по умолчанию временный каталог)
	ScreenW int
	ScreenH int
	OSName  string
	Logf    func(format string, a ...any)
}

type task struct {
	id     string
	in     []string
	inEOF  bool
	cancel context.CancelFunc
}

// Sim — состояние имитатора.
type Sim struct {
	o     Options
	log   func(format string, a ...any)
	mu    sync.Mutex
	out   []*proto.Msg
	wake  chan struct{}
	tasks map[string]*task
	files map[int]*os.File
	next  int
	sid   int
	quit  bool
	cwd   string

	screenMu sync.Mutex
	w, h     int
	lines    []string
}

// Run подключается к хабу и работает до отмены ctx.
func Run(ctx context.Context, o Options) error {
	if o.Root == "" {
		o.Root, _ = os.MkdirTemp("", "ocsim")
	}
	if o.ScreenW <= 0 {
		o.ScreenW = 50
	}
	if o.ScreenH <= 0 {
		o.ScreenH = 16
	}
	if o.OSName == "" {
		o.OSName = "OpenSim 1.8.10"
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	s := &Sim{o: o, log: o.Logf, wake: make(chan struct{}), tasks: map[string]*task{}, files: map[int]*os.File{}, w: o.ScreenW, h: o.ScreenH, cwd: "/home"}
	s.lines = make([]string, o.ScreenH)
	_ = os.MkdirAll(filepath.Join(o.Root, "home"), 0o755)
	s.putLine("OpenSim " + o.UID + "  привет, мир!")
	s.emit(&proto.Msg{T: proto.THi, R: s.info()})
	go s.sender(ctx)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.quit {
			return nil
		}
		lines, err := s.poll(ctx)
		if err != nil {
			s.log("poll: %v", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		for _, line := range lines {
			var msg proto.Msg
			if json.Unmarshal(line, &msg) != nil {
				continue
			}
			s.handle(ctx, &msg)
		}
	}
}

func (s *Sim) info() json.RawMessage {
	b, _ := json.Marshal(&proto.Info{OS: s.o.OSName, Addr: "sim-" + s.o.UID, W: s.w, H: s.h, Dep: 1, Ram: 180 * 1024, RamT: 192 * 1024, Agent: "sim", Hub: s.o.Hub})
	return b
}

func (s *Sim) putLine(text string) {
	s.screenMu.Lock()
	s.lines = append(s.lines[1:], text)
	s.screenMu.Unlock()
}

func (s *Sim) emit(m *proto.Msg) {
	s.mu.Lock()
	s.out = append(s.out, m)
	close(s.wake)
	s.wake = make(chan struct{})
	s.mu.Unlock()
}

// poll — GET /oc/poll, как агент.
func (s *Sim) poll(ctx context.Context) ([][]byte, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.o.Hub+"/oc/poll?uid="+s.o.UID+"&wait=5", nil)
	req.Header.Set("X-OCLink-Token", s.o.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("poll status %d", resp.StatusCode)
	}
	var lines [][]byte
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if t := bytes.TrimSpace(sc.Bytes()); len(t) > 0 {
			lines = append(lines, append([]byte(nil), t...))
		}
	}
	return lines, sc.Err()
}

// sender — POST /oc/send с накопленными сообщениями.
func (s *Sim) sender(ctx context.Context) {
	for {
		s.mu.Lock()
		msgs := s.out
		wake := s.wake
		s.mu.Unlock()
		if len(msgs) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			}
			continue
		}
		time.Sleep(20 * time.Millisecond) // копим
		s.mu.Lock()
		msgs = s.out
		s.out = nil
		s.mu.Unlock()
		var body bytes.Buffer
		for _, m := range msgs {
			line, _ := proto.EncodeLine(m)
			body.Write(line)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.o.Hub+"/oc/send?uid="+s.o.UID, &body)
		if err != nil {
			continue
		}
		req.Header.Set("X-OCLink-Token", s.o.Token)
		req.Header.Set("Content-Type", "application/x-ndjson")
		if resp, err := http.DefaultClient.Do(req); err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		} else {
			s.log("send: %v", err)
		}
	}
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
func unb64(s string) []byte {
	b, _ := base64.StdEncoding.DecodeString(s)
	return b
}

func args(a json.RawMessage) proto.A {
	var x proto.A
	json.Unmarshal(a, &x)
	return x
}

func res(i string, v any) *proto.Msg {
	r, _ := json.Marshal(v)
	return &proto.Msg{T: proto.TRes, I: i, OK: proto.OK(true), R: r}
}

func fail(i, text string) *proto.Msg {
	return &proto.Msg{T: proto.TRes, I: i, OK: proto.OK(false), E: text}
}

func (s *Sim) outMsg(id, stream, text string) *proto.Msg {
	return &proto.Msg{T: proto.TOut, I: id, S: stream, D: b64([]byte(text))}
}

func target(s *Sim, id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tasks[id] != nil {
		return id
	}
	if i := strings.IndexByte(id, '.'); i >= 0 {
		if s.tasks[id[i+1:]] != nil {
			return id[i+1:]
		}
	}
	return id
}

func (s *Sim) handle(ctx context.Context, m *proto.Msg) {
	switch m.M {
	case proto.MPing:
		s.emit(res(m.I, proto.ResPing{U: 12.5}))
	case proto.MInfo:
		s.emit(res(m.I, s.info()))
	case proto.MShot:
		s.emit(res(m.I, s.shot()))
	case proto.MExec:
		a := args(m.A)
		cctx, cancel := context.WithCancel(ctx)
		rid := m.I
		s.mu.Lock()
		s.tasks[rid] = &task{id: rid, cancel: cancel}
		s.mu.Unlock()
		go func() {
			code := s.run(cctx, rid, a.C, true)
			s.emit(res(rid, proto.ResExec{C: code}))
			s.mu.Lock()
			delete(s.tasks, rid)
			s.mu.Unlock()
		}()
	case proto.MShell:
		a := args(m.A)
		cctx, cancel := context.WithCancel(ctx)
		s.mu.Lock()
		s.sid++
		sid := fmt.Sprintf("s%d", s.sid)
		s.tasks[sid] = &task{id: sid, cancel: cancel}
		cwd := s.cwd
		if a.D != "" {
			cwd = a.D
		}
		s.mu.Unlock()
		s.emit(res(m.I, proto.ResShell{S: sid}))
		go s.shell(cctx, sid, cwd)
	case proto.MIn:
		id := target(s, m.I)
		a := args(m.A)
		s.mu.Lock()
		if t := s.tasks[id]; t != nil {
			if a.D != "" {
				t.in = append(t.in, string(unb64(a.D)))
			}
			if a.E {
				t.inEOF = true
			}
		}
		s.mu.Unlock()
	case proto.MClose, proto.MInterrupt:
		id := target(s, m.I)
		s.mu.Lock()
		if t := s.tasks[id]; t != nil {
			if m.M == proto.MInterrupt {
				t.in = append(t.in, "\x03")
			} else {
				t.cancel()
				delete(s.tasks, id)
			}
		}
		s.mu.Unlock()
		if m.M == proto.MClose {
			s.emit(&proto.Msg{T: proto.TExit, I: id, C: proto.Code(0)})
		}
	case proto.MLs:
		a := args(m.A)
		ents, err := os.ReadDir(s.path(a.P))
		if err != nil {
			s.emit(fail(m.I, err.Error()))
			return
		}
		names := make([]string, 0, len(ents))
		for _, e := range ents {
			names = append(names, e.Name())
		}
		sort.Strings(names)
		var list []any
		for _, n := range names {
			fi, _ := os.Stat(filepath.Join(s.path(a.P), n))
			if fi.IsDir() {
				list = append(list, []any{n, "d"})
			} else {
				list = append(list, []any{n, "f", fi.Size()})
			}
		}
		s.emit(res(m.I, map[string]any{"e": list}))
	case proto.MStat:
		fi, err := os.Stat(s.path(args(m.A).P))
		if err != nil {
			s.emit(fail(m.I, "no such file"))
			return
		}
		k, n := "f", fi.Size()
		if fi.IsDir() {
			k = "d"
		}
		s.emit(res(m.I, proto.ResStat{K: k, N: n}))
	case proto.MRm:
		s.emit(res(m.I, map[string]any{}))
	case proto.MMv, proto.MMkdir:
		s.emit(res(m.I, map[string]any{}))
	case proto.MWOpen:
		a := args(m.A)
		flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		if a.MD == "a" {
			flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
		}
		os.MkdirAll(filepath.Dir(s.path(a.P)), 0o755)
		f, err := os.OpenFile(s.path(a.P), flags, 0o644)
		if err != nil {
			s.emit(fail(m.I, err.Error()))
			return
		}
		s.mu.Lock()
		s.next++
		h := 100 + s.next
		s.files[h] = f
		s.mu.Unlock()
		s.emit(res(m.I, proto.ResHandle{H: h}))
	case proto.MWChunk:
		a := args(m.A)
		s.mu.Lock()
		f := s.files[a.H]
		s.mu.Unlock()
		if f != nil {
			f.Write(unb64(a.D))
		}
	case proto.MWClose:
		a := args(m.A)
		s.mu.Lock()
		f := s.files[a.H]
		delete(s.files, a.H)
		s.mu.Unlock()
		if f == nil {
			s.emit(fail(m.I, "bad handle"))
			return
		}
		fi, _ := f.Stat()
		f.Close()
		s.emit(res(m.I, proto.ResBytes{N: fi.Size()}))
	case proto.MRead:
		a := args(m.A)
		data, err := os.ReadFile(s.path(a.P))
		if err != nil {
			s.emit(fail(m.I, err.Error()))
			return
		}
		for off := 0; off < len(data); off += 4096 {
			end := off + 4096
			if end > len(data) {
				end = len(data)
			}
			s.emit(&proto.Msg{T: proto.TFch, I: m.I, D: b64(data[off:end])})
		}
		s.emit(res(m.I, proto.ResBytes{N: int64(len(data))}))
	case proto.MType:
		for _, line := range strings.Split(strings.TrimSuffix(args(m.A).X, "\n"), "\n") {
			s.putLine("$ " + line)
		}
		s.emit(res(m.I, map[string]any{}))
	case proto.MLua:
		s.emit(res(m.I, proto.ResLua{V: []json.RawMessage{json.RawMessage(`"sim"`)}}))
	case proto.MReboot, proto.MStop, proto.MUpgrade:
		s.emit(res(m.I, map[string]any{}))
		s.emit(&proto.Msg{T: proto.TBye})
		s.mu.Lock()
		s.quit = true
		s.mu.Unlock()
	default:
		s.emit(fail(m.I, "unknown method "+m.M))
	}
}

// path отображает путь «компьютера» на диск.
func (s *Sim) path(p string) string {
	if p == "" {
		p = "/"
	}
	if runtime.GOOS == "windows" {
		p = strings.TrimPrefix(p, "/")
		p = filepath.FromSlash(p)
	} else {
		p = strings.TrimPrefix(p, "/")
	}
	return filepath.Join(s.o.Root, p)
}

func (s *Sim) shot() *proto.Shot {
	s.screenMu.Lock()
	defer s.screenMu.Unlock()
	sh := &proto.Shot{W: s.w, H: s.h, Dep: 1}
	for i, line := range s.lines {
		row := []rune(line)
		for len(row) < s.w {
			row = append(row, ' ')
		}
		fg, bg := int64(0xFFFFFF), int64(0x000000)
		if i == len(s.lines)-1 {
			fg = 0x55FF55
		}
		sh.R = append(sh.R, proto.ShotRow{T: string(row), C: [][3]int64{{fg, bg, int64(s.w)}}})
	}
	return sh
}

// readLine читает строку из stdin задачи (блокирует до данных, EOF или отмены).
func (s *Sim) readLine(ctx context.Context, id string) (string, bool) {
	for {
		s.mu.Lock()
		t := s.tasks[id]
		var line string
		have := false
		if t != nil && len(t.in) > 0 {
			chunk := t.in[0]
			if i := strings.IndexByte(chunk, '\n'); i >= 0 {
				line = chunk[:i+1]
				if i+1 < len(chunk) {
					t.in[0] = chunk[i+1:]
				} else {
					t.in = t.in[1:]
				}
			} else {
				line = chunk
				t.in = t.in[1:]
			}
			have = true
		} else if t == nil || t.inEOF {
			s.mu.Unlock()
			return "", false
		}
		s.mu.Unlock()
		if have {
			return line, true
		}
		select {
		case <-ctx.Done():
			return "", false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// run исполняет командную строку мини-shell'ом; возвращает код выхода.
func (s *Sim) run(ctx context.Context, id, cmdline string, single bool) int {
	out := func(text string) { s.emit(s.outMsg(id, "o", text)) }
	errf := func(text string) { s.emit(s.outMsg(id, "e", text)) }
	fields := strings.Fields(cmdline)
	if len(fields) == 0 {
		return 0
	}
	switch fields[0] {
	case "echo":
		out(strings.Join(fields[1:], " ") + "\n")
		return 0
	case "unicode":
		out("Привет, мир! Ω ± ×\n")
		return 0
	case "pwd":
		s.mu.Lock()
		cwd := s.cwd
		s.mu.Unlock()
		out(cwd + "\n")
		return 0
	case "ls":
		p := "."
		if len(fields) > 1 {
			p = fields[1]
		}
		ents, err := os.ReadDir(s.path(p))
		if err != nil {
			errf("ls: " + err.Error() + "\n")
			return 1
		}
		for _, e := range ents {
			n := e.Name()
			if e.IsDir() {
				n += "/"
			}
			out(n + "  ")
		}
		out("\n")
		return 0
	case "cat":
		data, err := os.ReadFile(s.path(fields[1]))
		if err != nil {
			errf("cat: " + err.Error() + "\n")
			return 1
		}
		s.emit(s.outMsg(id, "o", string(data)))
		return 0
	case "stderr":
		errf("это stderr\n")
		return 0
	case "fail":
		code := 3
		if len(fields) > 1 {
			code, _ = strconv.Atoi(fields[1])
		}
		return code
	case "sleep":
		d := time.Second
		if len(fields) > 1 {
			if f, err := strconv.ParseFloat(fields[1], 64); err == nil {
				d = time.Duration(f * float64(time.Second))
			}
		}
		select {
		case <-ctx.Done():
			return 130
		case <-time.After(d):
		}
		return 0
	case "read":
		line, ok := s.readLine(ctx, id)
		if !ok {
			out("(eof)\n")
			return 1
		}
		out("got: " + strings.TrimRight(line, "\r\n") + "\n")
		return 0
	case "touch":
		if len(fields) < 3 {
			errf("usage: touch name text\n")
			return 2
		}
		if err := os.WriteFile(s.path(fields[1]), []byte(strings.Join(fields[2:], " ")), 0o644); err != nil {
			errf(err.Error() + "\n")
			return 1
		}
		return 0
	case "cd":
		s.mu.Lock()
		s.cwd = fields[1]
		s.mu.Unlock()
		return 0
	}
	errf(fields[0] + ": command not found\n")
	return 127
}

// shell — интерактивная сессия: приглашение, чтение строк, исполнение.
func (s *Sim) shell(ctx context.Context, sid, cwd string) {
	s.mu.Lock()
	s.cwd = cwd
	s.mu.Unlock()
	for {
		s.emit(s.outMsg(sid, "o", "$ "))
		line, ok := s.readLine(ctx, sid)
		if !ok {
			s.emit(&proto.Msg{T: proto.TExit, I: sid, C: proto.Code(0)})
			s.mu.Lock()
			delete(s.tasks, sid)
			s.mu.Unlock()
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "exit" {
			s.emit(&proto.Msg{T: proto.TExit, I: sid, C: proto.Code(0)})
			s.mu.Lock()
			delete(s.tasks, sid)
			s.mu.Unlock()
			return
		}
		if line != "" {
			s.run(ctx, sid, line, false)
		}
	}
}
