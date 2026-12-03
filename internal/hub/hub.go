// Package hub — сервер rm: мост между агентами на OpenComputers (HTTPS long-poll)
// и клиентами на ПК (websocket). Регистрирует компьютеры по токену + 9-значному коду,
// хранит их на диске и держит очередь команд для каждого.
package hub

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"oclink/internal/proto"

	"github.com/coder/websocket"
)

const (
	maxPollBytes  = 96 * 1024 // сколько команд отдавать агенту за один poll
	maxController = 1 << 20   // лимит кадра от клиента
)

var errForbidden = errors.New("forbidden")

// Config — параметры хаба.
type Config struct {
	Listen       string        // например 127.0.0.1:7778
	StateDir     string        // каталог для machines.json
	PollWait     time.Duration // сколько держать long-poll без команд
	OfflineAfter time.Duration // нет poll дольше этого — компьютер offline
	MaxBody      int64         // лимит тела POST от агента
	Log          Logger
}

// Logger — минимальный интерфейс логгера (*log.Logger подходит).
type Logger interface {
	Printf(format string, a ...any)
}

// Hub — состояние сервера.
type Hub struct {
	cfg      Config
	log      Logger
	mu       sync.RWMutex
	machines map[string]*Machine
	seq      uint64
	saveMu   sync.Mutex
	dirty    bool
}

// Machine — зарегистрированный компьютер OpenComputers.
type Machine struct {
	uid       string
	tokenHash string
	first     time.Time
	seen      time.Time

	mu       sync.Mutex
	info     json.RawMessage
	inbox    []*proto.Msg
	wake     chan struct{}
	polls    int
	lastPoll time.Time
	bye      bool
	on       bool
	ctrls    map[uint64]*ctrlConn
}

type ctrlConn struct {
	id       uint64
	h        *Hub
	ws       *websocket.Conn
	send     chan []byte
	mu       sync.Mutex
	attached map[string]bool
}

// New создаёт хаб и загружает сохранённые компьютеры.
func New(cfg Config) (*Hub, error) {
	if cfg.PollWait <= 0 {
		cfg.PollWait = 25 * time.Second
	}
	if cfg.OfflineAfter <= 0 {
		cfg.OfflineAfter = 75 * time.Second
	}
	if cfg.MaxBody <= 0 {
		cfg.MaxBody = 1 << 20
	}
	if cfg.Log == nil {
		cfg.Log = log.New(os.Stderr, "", log.LstdFlags)
	}
	h := &Hub{cfg: cfg, machines: map[string]*Machine{}}
	h.log = cfg.Log
	if err := h.load(); err != nil {
		return nil, err
	}
	return h, nil
}

// --- хранилище ----------------------------------------------------------------

type storedMachine struct {
	UID   string          `json:"uid"`
	Token string          `json:"token"` // sha256 от токена
	First int64           `json:"first"`
	Seen  int64           `json:"seen"`
	Info  json.RawMessage `json:"info,omitempty"`
}

type stateFile struct {
	Machines map[string]storedMachine `json:"machines"`
}

func (h *Hub) statePath() string { return filepath.Join(h.cfg.StateDir, "machines.json") }

func (h *Hub) load() error {
	b, err := os.ReadFile(h.statePath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st stateFile
	if err := json.Unmarshal(b, &st); err != nil {
		return fmt.Errorf("state %s: %w", h.statePath(), err)
	}
	for uid, s := range st.Machines {
		if !proto.ValidUID(uid) || len(s.Token) != 64 {
			continue
		}
		m := newMachine(uid, s.Token)
		m.first, m.seen, m.info = time.Unix(s.First, 0), time.Unix(s.Seen, 0), s.Info
		h.machines[uid] = m
	}
	return nil
}

// saveLocked пишет состояние на диск; вызывающий держит h.mu.
func (h *Hub) saveLocked() {
	st := stateFile{Machines: map[string]storedMachine{}}
	for uid, m := range h.machines {
		m.mu.Lock()
		st.Machines[uid] = storedMachine{UID: uid, Token: m.tokenHash, First: m.first.Unix(), Seen: m.seen.Unix(), Info: m.info}
		m.mu.Unlock()
	}
	h.dirty = false
	b, err := json.Marshal(st)
	if err != nil {
		return
	}
	h.saveMu.Lock()
	defer h.saveMu.Unlock()
	tmp := h.statePath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		h.log.Printf("hub: save state: %v", err)
		return
	}
	if err := os.Rename(tmp, h.statePath()); err != nil {
		h.log.Printf("hub: rename state: %v", err)
	}
}

func (h *Hub) markDirty() {
	h.mu.Lock()
	h.dirty = true
	h.mu.Unlock()
}

func newMachine(uid, tokenHash string) *Machine {
	return &Machine{uid: uid, tokenHash: tokenHash, first: time.Now(), seen: time.Now(), wake: make(chan struct{}), ctrls: map[uint64]*ctrlConn{}}
}

func tokenHash(token string) string {
	s := sha256.Sum256([]byte(token))
	return hex.EncodeToString(s[:])
}

// --- HTTP ---------------------------------------------------------------------

// Handler возвращает маршруты хаба.
func (h *Hub) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /oc/poll", h.handlePoll)
	mux.HandleFunc("POST /oc/send", h.handleSend)
	mux.HandleFunc("POST /oc/forget", h.handleForget)
	mux.HandleFunc("GET /ws", h.handleWS)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("oclink hub (rm). agent: GET /oc/poll, POST /oc/send; client: ws /ws\n"))
	})
	return mux
}

// Run поднимает сервер и работает до отмены ctx.
func (h *Hub) Run(ctx context.Context) error {
	if err := os.MkdirAll(h.cfg.StateDir, 0o700); err != nil {
		return err
	}
	srv := &http.Server{Addr: h.cfg.Listen, Handler: h.Handler(), ReadHeaderTimeout: 15 * time.Second, IdleTimeout: 120 * time.Second}
	go h.janitor(ctx)
	go func() {
		<-ctx.Done()
		sh, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(sh)
	}()
	h.log.Printf("hub: listening on %s, state %s", h.cfg.Listen, h.cfg.StateDir)
	err := srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// janitor отмечает пропавших агентов offline и периодически сохраняет состояние.
func (h *Hub) janitor(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	lastSave := time.Now()
	for {
		select {
		case <-ctx.Done():
			h.mu.Lock()
			h.saveLocked()
			h.mu.Unlock()
			return
		case <-t.C:
			h.mu.RLock()
			ms := make([]*Machine, 0, len(h.machines))
			for _, m := range h.machines {
				ms = append(ms, m)
			}
			d := h.dirty
			h.mu.RUnlock()
			for _, m := range ms {
				h.refresh(m)
			}
			if d && time.Since(lastSave) > 30*time.Second {
				h.mu.Lock()
				h.saveLocked()
				h.mu.Unlock()
				lastSave = time.Now()
			}
		}
	}
}

func (h *Hub) agentAuth(r *http.Request) (uid, token string, ok bool) {
	uid = r.URL.Query().Get("uid")
	token = r.Header.Get("X-OCLink-Token")
	if token == "" {
		token = r.URL.Query().Get("tok")
	}
	if !proto.ValidUID(uid) || !proto.ValidToken(token) {
		return "", "", false
	}
	return uid, token, true
}

// agentMachine находит компьютер по uid; неизвестный регистрируется.
func (h *Hub) agentMachine(uid, token string) (*Machine, error) {
	th := tokenHash(token)
	h.mu.Lock()
	defer h.mu.Unlock()
	m := h.machines[uid]
	if m == nil {
		m = newMachine(uid, th)
		h.machines[uid] = m
		h.saveLocked()
		h.log.Printf("hub: new machine %s", uid)
		return m, nil
	}
	if subtle.ConstantTimeCompare([]byte(m.tokenHash), []byte(th)) != 1 {
		return nil, errForbidden
	}
	return m, nil
}

func (h *Hub) machine(uid string) *Machine {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.machines[uid]
}

func (h *Hub) lookupTokenHash(uid, token string) (m *Machine, ok bool) {
	m = h.machine(uid)
	if m != nil && subtle.ConstantTimeCompare([]byte(m.tokenHash), []byte(tokenHash(token))) == 1 {
		return m, true
	}
	return nil, false
}

// touch фиксирует обращение агента.
func (h *Hub) touch(m *Machine) {
	now := time.Now()
	m.mu.Lock()
	m.seen, m.lastPoll, m.bye = now, now, false
	m.mu.Unlock()
	h.markDirty()
}

// enqueue кладёт команду агенту и будит poll.
func (m *Machine) enqueue(msg *proto.Msg) {
	m.mu.Lock()
	m.inbox = append(m.inbox, msg)
	close(m.wake)
	m.wake = make(chan struct{})
	m.mu.Unlock()
}

// take забирает из очереди команды суммарно не больше limit байт.
func (m *Machine) take(limit int) (msgs []*proto.Msg, lines [][]byte) {
	total := 0
	m.mu.Lock()
	defer m.mu.Unlock()
	for len(m.inbox) > 0 {
		line, err := proto.EncodeLine(m.inbox[0])
		if err != nil {
			m.inbox = m.inbox[1:]
			continue
		}
		if total+len(line) > limit && len(msgs) > 0 {
			break
		}
		total += len(line)
		msgs = append(msgs, m.inbox[0])
		lines = append(lines, line)
		m.inbox = m.inbox[1:]
	}
	return msgs, lines
}

func writeNDJSON(w http.ResponseWriter, lines [][]byte) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	bw := bufio.NewWriter(w)
	for _, line := range lines {
		bw.Write(line)
	}
	bw.Flush()
}

func (h *Hub) handlePoll(w http.ResponseWriter, r *http.Request) {
	uid, token, ok := h.agentAuth(r)
	if !ok {
		http.Error(w, "bad auth", http.StatusUnauthorized)
		return
	}
	pollLimit := maxPollBytes
	if v := r.URL.Query().Get("max"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1024 && n <= maxPollBytes {
			pollLimit = n
		}
	}
	wait := h.cfg.PollWait
	if v := r.URL.Query().Get("wait"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f >= 0 && f <= 60 {
			wait = time.Duration(f * float64(time.Second))
		}
	}
	m, err := h.agentMachine(uid, token)
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	h.touch(m)
	m.mu.Lock()
	m.polls++
	wake := m.wake
	m.mu.Unlock()
	h.refresh(m)

	timer := time.NewTimer(wait)
	defer timer.Stop()
	var lines [][]byte
	for {
		if _, lines = m.take(pollLimit); len(lines) > 0 {
			break
		}
		select {
		case <-timer.C:
		case <-r.Context().Done():
		case <-wake:
			m.mu.Lock()
			wake = m.wake
			m.mu.Unlock()
			continue
		}
		break
	}
	m.mu.Lock()
	m.polls--
	m.mu.Unlock()
	if len(lines) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeNDJSON(w, lines)
}

func (h *Hub) handleSend(w http.ResponseWriter, r *http.Request) {
	uid, token, ok := h.agentAuth(r)
	if !ok {
		http.Error(w, "bad auth", http.StatusUnauthorized)
		return
	}
	m, err := h.agentMachine(uid, token)
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	sc := bufio.NewScanner(http.MaxBytesReader(w, r.Body, h.cfg.MaxBody))
	sc.Buffer(make([]byte, 0, 64*1024), int(h.cfg.MaxBody))
	sc.Split(splitLines)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg proto.Msg
		if err := json.Unmarshal(line, &msg); err != nil {
			h.log.Printf("hub: %s: bad message: %v", uid, err)
			continue
		}
		h.agentMsg(m, &msg)
	}
	h.touch(m)
	h.refresh(m)
	// Команды отдаются только через /oc/poll: если их подмешивать и здесь,
	// агент читает два потока и порядок wchunk/wclose ломается.
	w.WriteHeader(http.StatusNoContent)
}

// handleForget удаляет запись компьютера (например тестовую) — нужен тот же токен.
func (h *Hub) handleForget(w http.ResponseWriter, r *http.Request) {
	uid, token, ok := h.agentAuth(r)
	if !ok {
		http.Error(w, "bad auth", http.StatusUnauthorized)
		return
	}
	m, ok := h.lookupTokenHash(uid, token)
	if !ok {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	m.broadcast(wrapRes(uid, "", "machine removed"))
	h.mu.Lock()
	delete(h.machines, uid)
	h.saveLocked()
	h.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// agentMsg обрабатывает сообщение от агента.
func (h *Hub) agentMsg(m *Machine, msg *proto.Msg) {
	switch msg.T {
	case proto.THi:
		if len(msg.R) > 0 {
			m.mu.Lock()
			m.info = append(json.RawMessage(nil), msg.R...)
			m.mu.Unlock()
			h.log.Printf("hub: %s online: %s", m.uid, shorten(string(msg.R), 300))
			h.mu.Lock()
			h.saveLocked()
			h.mu.Unlock()
		}
		h.broadcastState(m)
	case proto.TBye:
		m.mu.Lock()
		m.bye = true
		m.mu.Unlock()
		h.refresh(m)
	case proto.TLog:
		m.broadcast(wrap(m.uid, msg))
	default:
		h.route(m, msg)
	}
}

// route отправляет сообщение агента клиенту: ответ на запрос — тому, кто просил,
// вывод сессии (i = sid) — всем подключённым к компьютеру.
func (h *Hub) route(m *Machine, msg *proto.Msg) {
	if conn, rid, ok := proto.SplitRID(msg.I); ok {
		id, err := strconv.ParseUint(conn, 10, 64)
		if err != nil {
			return
		}
		msg.I = rid
		b := wrap(m.uid, msg)
		m.mu.Lock()
		c := m.ctrls[id]
		m.mu.Unlock()
		if c != nil {
			c.trySend(b)
		}
		return
	}
	m.broadcast(wrap(m.uid, msg))
}

func wrap(uid string, msg *proto.Msg) []byte {
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil
	}
	b, _ := json.Marshal(&proto.Envelope{T: proto.RMsg, UID: uid, Msg: raw})
	return b
}

func wrapRes(uid string, rid string, errText string) []byte {
	return wrap(uid, &proto.Msg{T: proto.TRes, I: rid, OK: proto.OK(false), E: errText})
}

// refresh пересчитывает состояние online/offline и оповещает клиентов.
func (h *Hub) refresh(m *Machine) {
	m.mu.Lock()
	on := !m.bye && (m.polls > 0 || (!m.lastPoll.IsZero() && time.Since(m.lastPoll) < h.cfg.OfflineAfter))
	changed := on != m.on
	m.on = on
	var inbox []*proto.Msg
	if !on {
		inbox, m.inbox = m.inbox, nil
	}
	m.mu.Unlock()
	if !on {
		// Команды, которые агент не успел забрать, возвращаем отправителю с ошибкой.
		for _, msg := range inbox {
			if msg.M != proto.MWChunk {
				h.route(m, &proto.Msg{T: proto.TRes, I: msg.I, OK: proto.OK(false), E: "machine went offline"})
			}
		}
	}
	if changed {
		h.broadcastState(m)
	}
}

func (h *Hub) broadcastState(m *Machine) {
	m.mu.Lock()
	on := m.on
	info := append(json.RawMessage(nil), m.info...)
	m.mu.Unlock()
	var pi *proto.Info
	if len(info) > 0 {
		pi = new(proto.Info)
		if json.Unmarshal(info, pi) != nil {
			pi = nil
		}
	}
	m.broadcast(mustJSON(&proto.Envelope{T: proto.RState, UID: m.uid, Online: on, Info: pi}))
}

func (m *Machine) broadcast(b []byte) {
	if b == nil {
		return
	}
	m.mu.Lock()
	cs := make([]*ctrlConn, 0, len(m.ctrls))
	for _, c := range m.ctrls {
		cs = append(cs, c)
	}
	m.mu.Unlock()
	for _, c := range cs {
		c.trySend(b)
	}
}

// --- websocket с клиентами ------------------------------------------------------

func (h *Hub) handleWS(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	h.mu.Lock()
	h.seq++
	id := h.seq
	h.mu.Unlock()
	conn := &ctrlConn{id: id, h: h, ws: c, send: make(chan []byte, 4096), attached: map[string]bool{}}
	c.SetReadLimit(maxController)
	defer conn.close()
	go conn.writer(r.Context())
	for {
		typ, data, err := c.Read(r.Context())
		if err != nil {
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		var env proto.Envelope
		if json.Unmarshal(data, &env) != nil {
			continue
		}
		h.onEnvelope(conn, &env)
	}
}

func (h *Hub) onEnvelope(c *ctrlConn, env *proto.Envelope) {
	switch env.T {
	case proto.CPing:
		c.trySend(mustJSON(&proto.Envelope{T: proto.RPong}))
	case proto.CAttach:
		h.attach(c, env)
	case proto.CDetach:
		h.detach(c, env.UID)
		c.trySend(mustJSON(&proto.Envelope{T: proto.RDetached, UID: env.UID, OK: true}))
	case proto.CList:
		h.list(c, env)
	case proto.CCall:
		h.call(c, env)
	}
}

func (h *Hub) attach(c *ctrlConn, env *proto.Envelope) {
	m, ok := h.lookupTokenHash(env.UID, env.Token)
	if !ok {
		time.Sleep(200 * time.Millisecond)
		c.trySend(mustJSON(&proto.Envelope{T: proto.RAttached, UID: env.UID, Error: "unknown machine or wrong token"}))
		return
	}
	m.mu.Lock()
	m.ctrls[c.id] = c
	on := m.on
	info := append(json.RawMessage(nil), m.info...)
	m.mu.Unlock()
	c.mu.Lock()
	c.attached[env.UID] = true
	c.mu.Unlock()
	c.trySend(mustJSON(&proto.Envelope{T: proto.RAttached, UID: env.UID, OK: true, Online: on, Info: parseInfo(info)}))
}

func parseInfo(raw json.RawMessage) *proto.Info {
	if len(raw) == 0 {
		return nil
	}
	pi := new(proto.Info)
	if json.Unmarshal(raw, pi) != nil {
		return nil
	}
	return pi
}

func (h *Hub) detach(c *ctrlConn, uid string) {
	c.mu.Lock()
	delete(c.attached, uid)
	c.mu.Unlock()
	if m := h.machine(uid); m != nil {
		m.mu.Lock()
		delete(m.ctrls, c.id)
		m.mu.Unlock()
	}
}

func (h *Hub) list(c *ctrlConn, env *proto.Envelope) {
	th := tokenHash(env.Token)
	h.mu.RLock()
	var items []proto.ListItem
	for uid, m := range h.machines {
		if subtle.ConstantTimeCompare([]byte(m.tokenHash), []byte(th)) != 1 {
			continue
		}
		m.mu.Lock()
		it := proto.ListItem{UID: uid, Online: m.on, Seen: m.seen.Unix(), First: m.first.Unix(), Info: parseInfo(m.info)}
		m.mu.Unlock()
		items = append(items, it)
	}
	h.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].UID < items[j].UID })
	c.trySend(mustJSON(&proto.Envelope{T: proto.RMachines, UID: env.UID, Items: items}))
}

func (h *Hub) call(c *ctrlConn, env *proto.Envelope) {
	c.mu.Lock()
	attached := c.attached[env.UID]
	c.mu.Unlock()
	if !attached {
		c.trySend(wrapRes(env.UID, env.I, "not attached"))
		return
	}
	m := h.machine(env.UID)
	if m == nil {
		c.trySend(wrapRes(env.UID, env.I, "unknown machine"))
		return
	}
	h.refresh(m)
	m.mu.Lock()
	on := m.on
	m.mu.Unlock()
	if !on {
		c.trySend(wrapRes(env.UID, env.I, "machine offline"))
		return
	}
	m.enqueue(&proto.Msg{I: fmt.Sprintf("%d.%s", c.id, env.I), M: env.M, A: env.A})
}

// --- ctrlConn -------------------------------------------------------------------

func (c *ctrlConn) trySend(b []byte) {
	if b == nil {
		return
	}
	select {
	case c.send <- b:
	default:
		// Клиент не читает: рвём соединение, чтобы не терять данные молча.
		c.h.log.Printf("hub: controller %d too slow, closing", c.id)
		c.ws.Close(websocket.StatusPolicyViolation, "too slow")
	}
}

func (c *ctrlConn) writer(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case b := <-c.send:
			if err := c.ws.Write(ctx, websocket.MessageText, b); err != nil {
				return
			}
		}
	}
}

func (c *ctrlConn) close() {
	c.mu.Lock()
	uids := make([]string, 0, len(c.attached))
	for uid := range c.attached {
		uids = append(uids, uid)
	}
	c.mu.Unlock()
	for _, uid := range uids {
		c.h.detach(c, uid)
	}
	c.ws.Close(websocket.StatusNormalClosure, "")
}

// --- утилиты ----------------------------------------------------------------------

func splitLines(data []byte, atEOF bool) (int, []byte, error) {
	if atEOF && len(data) == 0 {
		return 0, nil, io.EOF
	}
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i], nil
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
