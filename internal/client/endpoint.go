package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"oclink/internal/proto"
)

// Endpoint — локальный TCP-эндпоинт (localhost:<порт>) одного компьютера.
//
// Протокол: NDJSON в обе стороны, одно сообщение — строка.
//
//	Запрос:  {"i":"r1","m":"exec","a":{"c":"ls"}}        i можно опустить
//	Ответы:  {"i":"r1","t":"out","s":"o","d":"<base64>"}   поток вывода (s: o|e)
//	         {"i":"r1","t":"fch","d":"<base64>"}          куски файла (read)
//	         {"i":"r1","t":"res","ok":true,"r":{...}}     итог; при ошибке ok=false и e
//	         {"i":"sid","t":"exit","c":0}                 конец сессии shell
//	События: {"t":"hello",...}, {"t":"state","online":true,"info":{...}}
//	Сессия:  запрос m=shell → r.s = sid; далее {"i":"sid","m":"in","a":{"d":<b64>}}
//	         и {"i":"sid","m":"close"}.
type Endpoint struct {
	m   *Machine
	ln  net.Listener
	mu  sync.Mutex
	wg  sync.WaitGroup
	seq uint64
}

// ListenEndpoint открывает эндпоинт (addr вида 127.0.0.1:0 — случайный порт).
func ListenEndpoint(m *Machine, addr string) (*Endpoint, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	e := &Endpoint{m: m, ln: ln}
	e.wg.Add(1)
	go e.serve()
	return e, nil
}

// Addr — адрес эндпоинта.
func (e *Endpoint) Addr() net.Addr { return e.ln.Addr() }

// Port — TCP-порт эндпоинта.
func (e *Endpoint) Port() int { return e.ln.Addr().(*net.TCPAddr).Port }

// Close останавливает эндпоинт.
func (e *Endpoint) Close() {
	e.ln.Close()
	e.wg.Wait()
}

func (e *Endpoint) serve() {
	defer e.wg.Done()
	for {
		conn, err := e.ln.Accept()
		if err != nil {
			return
		}
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.handle(conn)
		}()
	}
}

type lineWriter struct {
	mu   sync.Mutex
	conn io.Writer
	err  error
}

func (w *lineWriter) write(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	b = append(b, '\n')
	if _, w.err = w.conn.Write(b); w.err != nil {
		w.err = errors.New("client closed")
	}
}

func (w *lineWriter) failed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err != nil
}

type epRequest struct {
	I string          `json:"i"`
	M string          `json:"m"`
	A json.RawMessage `json:"a"`
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func rawToA(raw json.RawMessage) *proto.A {
	var a proto.A
	if len(raw) > 0 {
		json.Unmarshal(raw, &a)
	}
	return &a
}

func (e *Endpoint) handle(conn net.Conn) {
	defer conn.Close()
	m := e.m
	out := &lineWriter{conn: conn}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out.write(map[string]any{"t": "hello", "uid": m.UID, "online": m.Online(), "info": m.Info()})

	go func() {
		for {
			ch := m.Notify()
			select {
			case <-ctx.Done():
				return
			case <-ch:
				out.write(map[string]any{"t": "state", "online": m.Online(), "info": m.Info()})
			}
		}
	}()

	dec := json.NewDecoder(conn)
	var sessions []*Session
	defer func() {
		for _, s := range sessions {
			s.Close()
		}
	}()
	for {
		var req epRequest
		if err := dec.Decode(&req); err != nil {
			return
		}
		if req.M == "" {
			continue
		}
		e.mu.Lock()
		e.seq++
		id := req.I
		if id == "" {
			id = fmt.Sprintf("r%d", e.seq)
		}
		e.mu.Unlock()

		switch req.M {
		case proto.MIn, proto.MClose:
			m.send(req.I, req.M, rawToA(req.A))
		case proto.MShell:
			if s := e.openSession(ctx, m, req.A, out, id); s != nil {
				sessions = append(sessions, s)
			}
		default:
			go e.runCall(ctx, m, req.M, req.A, out, id)
		}
	}
}

// openSession создаёт shell-сессию и стримит её вывод в соединение.
func (e *Endpoint) openSession(ctx context.Context, m *Machine, a json.RawMessage, out *lineWriter, id string) *Session {
	c, err := m.Call(ctx, proto.MShell, rawToA(a), &CallOpts{Timeout: time.Minute})
	if err != nil {
		out.write(map[string]any{"i": id, "t": proto.TRes, "ok": false, "e": err.Error()})
		return nil
	}
	var r proto.ResShell
	if err := c.Decode(&r); err != nil || r.S == "" {
		out.write(map[string]any{"i": id, "t": proto.TRes, "ok": false, "e": "bad shell reply"})
		return nil
	}
	out.write(map[string]any{"i": id, "t": proto.TRes, "ok": true, "r": r})
	s := &Session{ID: r.S, m: m, notify: make(chan struct{})}
	m.mu.Lock()
	m.sessions[s.ID] = s
	m.mu.Unlock()
	m.drainOrphans(s)
	go e.pumpSession(ctx, s, out)
	return s
}

func (e *Endpoint) pumpSession(ctx context.Context, s *Session, out *lineWriter) {
	for {
		data, exited, err := s.Wait(ctx)
		fmt.Printf("DBG pump %s data=%q exited=%v err=%v\n", s.ID, string(data), exited, err)
		if len(data) > 0 {
			out.write(map[string]any{"i": s.ID, "t": proto.TOut, "s": "o", "d": b64(data)})
		}
		if out.failed() || err != nil {
			return
		}
		if exited {
			_, code, text := s.ExitStatus()
			msg := map[string]any{"i": s.ID, "t": proto.TExit, "c": code}
			if text != "" {
				msg["e"] = text
			}
			out.write(msg)
			return
		}
	}
}

// runCall выполняет один запрос и стримит ответ в соединение.
func (e *Endpoint) runCall(ctx context.Context, m *Machine, method string, a json.RawMessage, out *lineWriter, id string) {
	timeout := 30 * time.Minute
	if method == proto.MExec {
		timeout = 24 * time.Hour
		var probe struct {
			TO float64 `json:"to"`
		}
		if json.Unmarshal(a, &probe) == nil && probe.TO > 0 {
			timeout = time.Duration(probe.TO*float64(time.Second)) + 2*time.Minute
		}
	}
	c, err := m.CallRaw(ctx, method, a, &CallOpts{
		Timeout: timeout,
		OnOut: func(stream string, data []byte) {
			out.write(map[string]any{"i": id, "t": proto.TOut, "s": stream, "d": b64(data)})
		},
		Chunks: writerFunc(func(p []byte) (int, error) {
			out.write(map[string]any{"i": id, "t": proto.TFch, "d": b64(p)})
			return len(p), nil
		}),
	})
	if err != nil {
		if !out.failed() {
			out.write(map[string]any{"i": id, "t": proto.TRes, "ok": false, "e": err.Error()})
		}
		return
	}
	out.write(map[string]any{"i": id, "t": proto.TRes, "ok": true, "r": c.Raw().R})
}
