// Package client — клиент на ПК: соединение с хабом (rm), вызовы к компьютерам
// OpenComputers, консоль, локальные эндпоинты и сервер 7779 (REST + MCP).
package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"oclink/internal/proto"

	"github.com/coder/websocket"
)

// Logger — минимальный интерфейс логгера.
type Logger interface {
	Printf(format string, a ...any)
}

var (
	ErrOffline  = errors.New("machine offline")
	ErrTimeout  = errors.New("timeout")
	ErrLinkDown = errors.New("нет связи с хабом")
	ErrClosed   = errors.New("closed")
)

// Link — одно websocket-соединение с хабом; через него работают все компьютеры.
type Link struct {
	url    string
	log    Logger
	ctx    context.Context
	cancel context.CancelFunc
	http   *http.Client

	mu       sync.Mutex
	conn     *websocket.Conn
	writeMu  sync.Mutex
	next     uint64
	pending  map[string]chan *proto.Envelope
	machines map[string]*Machine
	down     bool
	closed   bool
}

// Machine — компьютер OpenComputers, известный клиенту.
type Machine struct {
	Token string
	UID   string
	link  *Link

	mu       sync.Mutex
	want     bool
	attached bool
	online   bool
	info     *proto.Info
	calls    map[string]*Call
	sessions map[string]*Session
	orphans  map[string][]*proto.Msg
	notify   chan struct{}
}

// CallOpts — параметры запроса к агенту.
type CallOpts struct {
	Timeout time.Duration
	OnOut   func(stream string, data []byte) // живой вывод exec ("o" — stdout, "e" — stderr)
	Chunks  io.Writer                        // куда писать куски файла (read); nil — в память
	OnStart func(c *Call)                    // запрос ушёл хабу: можно слать in-сообщения с этим rid
}

// Call — один запрос к агенту и накопленный ответ.
type Call struct {
	ID   string
	Done chan struct{}

	mu     sync.Mutex
	msg    *proto.Msg
	opts   CallOpts
	out    bytes.Buffer
	errOut bytes.Buffer
	chunks bytes.Buffer
	nchunk int64
}

// Session — удалённый интерактивный shell на компьютере.
type Session struct {
	ID string
	m  *Machine

	mu      sync.Mutex
	queue   bytes.Buffer
	notify  chan struct{}
	exited  bool
	code    int
	errText string
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
func unb64(s string) []byte {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil
	}
	return b
}

// normalizeHub принимает http(s)://host:port и превращает в ws(s)://host:port/ws.
func normalizeHub(u string) string {
	u = strings.TrimRight(strings.TrimSpace(u), "/")
	if strings.HasPrefix(u, "http://") {
		u = "ws://" + strings.TrimPrefix(u, "http://")
	} else if strings.HasPrefix(u, "https://") {
		u = "wss://" + strings.TrimPrefix(u, "https://")
	}
	if !strings.HasSuffix(u, "/ws") {
		u += "/ws"
	}
	return u
}

// Dial подключается к хабу (ws:// или wss://).
func Dial(ctx context.Context, url string, log Logger) (*Link, error) {
	if log == nil {
		log = discardLogger{}
	}
	lctx, cancel := context.WithCancel(ctx)
	url = normalizeHub(url)
	l := &Link{
		url: url, log: log, ctx: lctx, cancel: cancel,
		pending:  map[string]chan *proto.Envelope{},
		machines: map[string]*Machine{},
		http: &http.Client{Transport: &http.Transport{
			ResponseHeaderTimeout: 20 * time.Second,
			TLSHandshakeTimeout:   15 * time.Second,
			Proxy:                 http.ProxyFromEnvironment,
		}},
	}
	conn, err := l.dialOnce()
	if err != nil {
		cancel()
		return nil, err
	}
	l.conn = conn
	go l.readLoop()
	return l, nil
}

type discardLogger struct{}

func (discardLogger) Printf(string, ...any) {}

// Done закрывается, когда Link закрыт.
func (l *Link) Done() <-chan struct{} { return l.ctx.Done() }

// Close закрывает соединение с хабом.
func (l *Link) Close() {
	l.mu.Lock()
	l.closed = true
	conn := l.conn
	l.conn = nil
	ms := l.snapshotMachines()
	l.machines = map[string]*Machine{}
	l.mu.Unlock()
	l.cancel()
	if conn != nil {
		conn.Close(websocket.StatusNormalClosure, "bye")
	}
	for _, m := range ms {
		m.failCalls(ErrClosed)
		m.kick()
	}
}

func (l *Link) dialOnce() (*websocket.Conn, error) {
	dialCtx, cancel := context.WithTimeout(l.ctx, 20*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(dialCtx, l.url, &websocket.DialOptions{HTTPClient: l.http})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(64 << 20)
	return conn, nil
}

// readLoop читает кадры хаба и переподключается при обрыве.
func (l *Link) readLoop() {
	backoff := time.Second
	for {
		if l.ctx.Err() != nil {
			return
		}
		l.mu.Lock()
		conn := l.conn
		l.mu.Unlock()
		if conn == nil {
			c, err := l.dialOnce()
			if err != nil {
				l.sleep(backoff)
				if backoff < 5*time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = time.Second
			l.mu.Lock()
			l.conn = c
			wasDown := l.down
			l.down = false
			l.mu.Unlock()
			if wasDown {
				l.log.Printf("связь с хабом восстановлена")
			}
			l.reattachAll()
			conn = c
		}
		_, data, err := conn.Read(l.ctx)
		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			l.drop(fmt.Sprintf("связь с хабом потеряна: %v", err))
			conn.Close(websocket.StatusNormalClosure, "")
			l.sleep(backoff)
			continue
		}
		l.dispatch(data)
	}
}

func (l *Link) sleep(d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-l.ctx.Done():
	case <-t.C:
	}
}

func (l *Link) drop(reason string) {
	l.mu.Lock()
	l.down = true
	l.conn = nil
	ms := l.snapshotMachines()
	l.mu.Unlock()
	l.log.Printf("%s", reason)
	err := errors.New(reason)
	for _, m := range ms {
		m.linkLost(err)
	}
}

// reattachAll переподключает все компьютеры после восстановления связи.
func (l *Link) reattachAll() {
	l.mu.Lock()
	ms := l.snapshotMachines()
	l.mu.Unlock()
	for _, m := range ms {
		m.mu.Lock()
		want := m.want
		m.mu.Unlock()
		if want {
			m.sendAttach()
		}
	}
}

func (l *Link) snapshotMachines() []*Machine {
	ms := make([]*Machine, 0, len(l.machines))
	for _, m := range l.machines {
		ms = append(ms, m)
	}
	return ms
}

// Machines возвращает копию списка машин клиента.
func (l *Link) Machines() []*Machine {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshotMachines()
}

func (l *Link) machine(uid string) *Machine {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.machines[uid]
}

func (l *Link) dispatch(data []byte) {
	var env proto.Envelope
	if json.Unmarshal(data, &env) != nil {
		return
	}
	switch env.T {
	case proto.RMsg:
		if m := l.machine(env.UID); m != nil {
			var msg proto.Msg
			if json.Unmarshal(env.Msg, &msg) == nil {
				m.deliver(&msg)
			}
		}
		return
	case proto.RState:
		if m := l.machine(env.UID); m != nil {
			m.updateState(env.Online, env.Info)
		}
		return
	case proto.RAttached:
		if m := l.machine(env.UID); m != nil {
			m.attachResult(env)
		}
	}
	key := env.T + ":" + env.UID
	l.mu.Lock()
	ch := l.pending[key]
	delete(l.pending, key)
	l.mu.Unlock()
	if ch != nil {
		ch <- &env
	}
}

func (l *Link) write(env *proto.Envelope) error {
	data, err := json.Marshal(env)
	if err != nil {
		return err
	}
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	l.mu.Lock()
	conn := l.conn
	l.mu.Unlock()
	if conn == nil {
		return ErrLinkDown
	}
	wctx, cancel := context.WithTimeout(l.ctx, 20*time.Second)
	defer cancel()
	return conn.Write(wctx, websocket.MessageText, data)
}

func (l *Link) nextID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next++
	return strconv.FormatUint(l.next, 10)
}

// request отправляет конверт и ждёт ответа нужного типа.
func (l *Link) request(ctx context.Context, env *proto.Envelope, replyType string, timeout time.Duration) (*proto.Envelope, error) {
	key := replyType + ":" + env.UID
	ch := make(chan *proto.Envelope, 1)
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, ErrClosed
	}
	if l.conn == nil {
		l.mu.Unlock()
		return nil, ErrLinkDown
	}
	l.pending[key] = ch
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.pending, key)
		l.mu.Unlock()
	}()
	if err := l.write(env); err != nil {
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r, nil
	case <-timer.C:
		return nil, ErrTimeout
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// List возвращает компьютеры, зарегистрированные с данным токеном (включая offline).
func (l *Link) List(ctx context.Context, token string) ([]proto.ListItem, error) {
	if !proto.ValidToken(token) {
		return nil, fmt.Errorf("bad token")
	}
	env := &proto.Envelope{T: proto.CList, Token: token, UID: "list-" + l.nextID()}
	r, err := l.request(ctx, env, proto.RMachines, 20*time.Second)
	if err != nil {
		return nil, err
	}
	return r.Items, nil
}

// Attach подключает клиент к компьютеру. Ошибка — если пара токен/uid не зарегистрирована.
func (l *Link) Attach(ctx context.Context, token, uid string) (*Machine, error) {
	if !proto.ValidToken(token) || !proto.ValidUID(uid) {
		return nil, fmt.Errorf("bad token or uid")
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil, ErrClosed
	}
	existing := l.machines[uid]
	l.mu.Unlock()
	if existing != nil && existing.Token != token {
		return nil, fmt.Errorf("uid %s уже подключён с другим токеном", uid)
	}
	r, err := l.request(ctx, &proto.Envelope{T: proto.CAttach, Token: token, UID: uid}, proto.RAttached, 20*time.Second)
	if err != nil {
		return nil, err
	}
	if !r.OK {
		return nil, errors.New(r.Error)
	}
	l.mu.Lock()
	m := l.machines[uid]
	if m == nil {
		m = &Machine{Token: token, UID: uid, link: l, calls: map[string]*Call{}, sessions: map[string]*Session{}, notify: make(chan struct{})}
		l.machines[uid] = m
	}
	m.mu.Lock()
	m.want = true
	m.mu.Unlock()
	l.mu.Unlock()
	m.attachResult(*r)
	return m, nil
}

// --- Machine -------------------------------------------------------------------

// UID компьютера.
func (m *Machine) Label() string { return m.Token + "/" + m.UID }

// Online — подключён ли агент к хабу сейчас.
func (m *Machine) Online() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.online
}

// Info возвращает последние сведения от агента.
func (m *Machine) Info() *proto.Info {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.info
}

// Notify возвращает канал, который закрывается при любом изменении состояния машины
// (online/offline, новые сведения). После каждого срабатывания нужно запросить заново.
func (m *Machine) Notify() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.notify
}

func (m *Machine) kick() {
	m.mu.Lock()
	close(m.notify)
	m.notify = make(chan struct{})
	m.mu.Unlock()
}

func (m *Machine) attachResult(env proto.Envelope) {
	m.mu.Lock()
	m.attached = env.OK
	m.online = env.OK && env.Online
	if env.Info != nil {
		m.info = env.Info
	}
	m.mu.Unlock()
	m.kick()
}

func (m *Machine) updateState(online bool, info *proto.Info) {
	m.mu.Lock()
	changed := online != m.online
	m.online = online
	if info != nil {
		m.info = info
	}
	m.mu.Unlock()
	if !online {
		m.failCalls(ErrOffline)
	}
	if changed || info != nil {
		m.kick()
	}
}

func (m *Machine) linkLost(err error) {
	m.mu.Lock()
	m.attached, m.online = false, false
	m.orphans = nil
	m.mu.Unlock()
	m.failCalls(err)
	m.kick()
}

func (m *Machine) sendAttach() {
	if err := m.link.write(&proto.Envelope{T: proto.CAttach, Token: m.Token, UID: m.UID}); err != nil {
		m.link.log.Printf("[%s] переподключение: %v", m.UID, err)
	}
}

// Detach отключает клиент от компьютера.
func (m *Machine) Detach() {
	m.mu.Lock()
	m.want = false
	sessions := m.sessions
	calls := m.calls
	m.sessions = map[string]*Session{}
	m.calls = map[string]*Call{}
	m.mu.Unlock()
	for _, s := range sessions {
		s.exit(0, "detached")
	}
	for _, c := range calls {
		c.fail(ErrClosed)
	}
	l := m.link
	l.mu.Lock()
	delete(l.machines, m.UID)
	l.mu.Unlock()
	l.write(&proto.Envelope{T: proto.CDetach, UID: m.UID})
}

func (m *Machine) removeCall(id string) {
	m.mu.Lock()
	delete(m.calls, id)
	m.mu.Unlock()
}

func (m *Machine) failCalls(err error) {
	m.mu.Lock()
	calls := m.calls
	m.calls = map[string]*Call{}
	m.mu.Unlock()
	for _, c := range calls {
		c.fail(err)
	}
}

// deliver разбирает сообщение агента.
func (m *Machine) deliver(msg *proto.Msg) {
	switch msg.T {
	case proto.TOut:
		data := unb64(msg.D)
		if msg.I == "" {
			return
		}
		m.mu.Lock()
		c := m.calls[msg.I]
		var s *Session
		if c == nil {
			s = m.sessions[msg.I]
		}
		if c == nil && s == nil {
			// Вывод мог прийти раньше, чем клиент узнал sid (ответ на shell ещё в пути).
			m.pushOrphan(msg)
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		if c != nil {
			c.pushOut(msg.S, data)
			return
		}
		s.push(msg.S, data)
	case proto.TFch:
		m.mu.Lock()
		c := m.calls[msg.I]
		m.mu.Unlock()
		if c != nil {
			c.pushChunk(unb64(msg.D))
		}
	case proto.TRes:
		m.mu.Lock()
		c := m.calls[msg.I]
		delete(m.calls, msg.I)
		m.mu.Unlock()
		if c != nil {
			c.finish(msg)
		}
	case proto.TExit:
		m.mu.Lock()
		s := m.sessions[msg.I]
		if s == nil {
			m.pushOrphan(msg)
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		code := 0
		if msg.C != nil {
			code = *msg.C
		}
		s.exit(code, msg.E)
	case proto.TLog:
		m.link.log.Printf("[%s] %s", m.UID, msg.E)
	}
}

// pushOrphan придерживает сообщения сессий, о которых клиент ещё не знает.
func (m *Machine) pushOrphan(msg *proto.Msg) { // m.mu удерживается вызывающим
	if m.orphans == nil {
		m.orphans = map[string][]*proto.Msg{}
	}
	if len(m.orphans[msg.I]) >= 256 {
		return
	}
	m.orphans[msg.I] = append(m.orphans[msg.I], msg)
}

// drainOrphans отдаёт сессии отложенные сообщения.
func (m *Machine) drainOrphans(s *Session) {
	m.mu.Lock()
	msgs := m.orphans[s.ID]
	delete(m.orphans, s.ID)
	m.mu.Unlock()
	for _, msg := range msgs {
		switch msg.T {
		case proto.TOut:
			s.push(msg.S, unb64(msg.D))
		case proto.TExit:
			code := 0
			if msg.C != nil {
				code = *msg.C
			}
			s.exit(code, msg.E)
		}
	}
}

// send отправляет агенту сообщение, не ждущее ответа (in, close, wchunk).
func (m *Machine) send(target string, method string, args *proto.A) error {
	var a json.RawMessage
	if args != nil {
		var err error
		if a, err = json.Marshal(args); err != nil {
			return err
		}
	}
	return m.link.write(&proto.Envelope{T: proto.CCall, UID: m.UID, I: target, M: method, A: a})
}

// Call выполняет метод агента и ждёт результата.
func (m *Machine) Call(ctx context.Context, method string, args *proto.A, opts *CallOpts) (*Call, error) {
	var a json.RawMessage
	if args != nil {
		var err error
		if a, err = json.Marshal(args); err != nil {
			return nil, err
		}
	}
	return m.CallRaw(ctx, method, a, opts)
}

// CallRaw — то же, но аргументы уже в JSON.
func (m *Machine) CallRaw(ctx context.Context, method string, a json.RawMessage, opts *CallOpts) (*Call, error) {
	var o CallOpts
	if opts != nil {
		o = *opts
	}
	if o.Timeout <= 0 {
		o.Timeout = 2 * time.Minute
	}
	id := m.link.nextID()
	c := &Call{ID: id, Done: make(chan struct{}), opts: o}
	m.mu.Lock()
	if !m.online {
		m.mu.Unlock()
		return nil, ErrOffline
	}
	m.calls[id] = c
	m.mu.Unlock()
	if err := m.link.write(&proto.Envelope{T: proto.CCall, UID: m.UID, I: id, M: method, A: a}); err != nil {
		m.removeCall(id)
		return nil, err
	}
	if o.OnStart != nil {
		o.OnStart(c)
	}
	select {
	case <-c.Done:
	case <-time.After(o.Timeout):
		m.removeCall(id)
		return nil, ErrTimeout
	case <-ctx.Done():
		m.removeCall(id)
		return nil, ctx.Err()
	}
	c.mu.Lock()
	msg := c.msg
	c.mu.Unlock()
	if msg == nil {
		return nil, ErrOffline
	}
	if msg.OK == nil || !*msg.OK {
		text := "agent error"
		if msg.E != "" {
			text = msg.E
		}
		return c, errors.New(text)
	}
	return c, nil
}

// --- Call ----------------------------------------------------------------------

func (c *Call) finish(msg *proto.Msg) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.msg != nil {
		return
	}
	c.msg = msg
	close(c.Done)
}

func (c *Call) fail(err error) {
	c.finish(&proto.Msg{T: proto.TRes, OK: proto.OK(false), E: err.Error()})
}

func (c *Call) pushOut(stream string, data []byte) {
	if len(data) == 0 {
		return
	}
	c.mu.Lock()
	if stream == "e" {
		c.errOut.Write(data)
	} else {
		c.out.Write(data)
	}
	cb := c.opts.OnOut
	c.mu.Unlock()
	if cb != nil {
		cb(stream, data)
	}
}

func (c *Call) pushChunk(data []byte) {
	if len(data) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nchunk += int64(len(data))
	if c.opts.Chunks != nil {
		c.opts.Chunks.Write(data)
	} else {
		c.chunks.Write(data)
	}
}

// Raw возвращает итоговое сообщение агента (res).
func (c *Call) Raw() *proto.Msg {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.msg
}

// Decode расшифровывает r ответа в v.
func (c *Call) Decode(v any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.msg == nil || len(c.msg.R) == 0 {
		return errors.New("empty result")
	}
	return json.Unmarshal(c.msg.R, v)
}

// Stdout возвращает stdout команды.
func (c *Call) Stdout() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.out.Bytes()...)
}

// Stderr возвращает stderr команды.
func (c *Call) Stderr() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.errOut.Bytes()...)
}

// ChunkBytes возвращает всё, что пришло кусочками (read), если Chunks не задан.
func (c *Call) ChunkBytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.chunks.Bytes()...)
}

// --- Session -------------------------------------------------------------------

// OpenShell открывает на компьютере интерактивный shell (аналог sh).
func (m *Machine) OpenShell(ctx context.Context, cwd string) (*Session, error) {
	c, err := m.Call(ctx, proto.MShell, &proto.A{D: cwd}, &CallOpts{Timeout: time.Minute})
	if err != nil {
		return nil, err
	}
	var r proto.ResShell
	if err := c.Decode(&r); err != nil || r.S == "" {
		return nil, fmt.Errorf("bad shell reply: %v", err)
	}
	s := &Session{ID: r.S, m: m, notify: make(chan struct{})}
	m.mu.Lock()
	m.sessions[s.ID] = s
	m.mu.Unlock()
	m.drainOrphans(s)
	return s, nil
}

func (s *Session) kick() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *Session) push(stream string, data []byte) {
	s.mu.Lock()
	s.queue.Write(data)
	s.mu.Unlock()
	s.kick()
}

func (s *Session) exit(code int, errText string) {
	s.mu.Lock()
	if s.exited {
		s.mu.Unlock()
		return
	}
	s.exited, s.code, s.errText = true, code, errText
	s.mu.Unlock()
	s.kick()
}

func (s *Session) closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exited
}

// Write отправляет данные в stdin сессии.
func (s *Session) Write(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	return s.m.send(s.ID, proto.MIn, &proto.A{D: b64(data)})
}

// WriteString отправляет текст в stdin сессии.
func (s *Session) WriteString(text string) error { return s.Write([]byte(text)) }

// CloseInput закрывает stdin сессии (EOF).
func (s *Session) CloseInput() error { return s.m.send(s.ID, proto.MIn, &proto.A{E: true}) }

// Notify возвращает канал, закрытый при новом выводе или выходе сессии.
func (s *Session) Notify() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notify
}

// Wait ждёт нового вывода и отдаёт его целиком; exited=true, когда сессия закончилась.
func (s *Session) Wait(ctx context.Context) (data []byte, exited bool, err error) {
	for {
		ch := s.Notify()
		s.mu.Lock()
		if s.queue.Len() > 0 {
			data = append([]byte(nil), s.queue.Bytes()...)
			s.queue.Reset()
			s.mu.Unlock()
			return data, false, nil
		}
		if s.exited {
			s.mu.Unlock()
			return nil, true, nil
		}
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
}

// ExitStatus возвращает признак завершения, код и причину (если агент её назвал).
func (s *Session) ExitStatus() (exited bool, code int, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exited, s.code, s.errText
}

// Close убивает сессию на компьютере.
func (s *Session) Close() {
	s.m.mu.Lock()
	delete(s.m.sessions, s.ID)
	s.m.mu.Unlock()
	s.m.send(s.ID, proto.MClose, nil)
	s.exit(0, "closed")
}

// sendRaw отправляет агенту сообщение с rid, не ждущее ответа (in для exec).
func (m *Machine) sendRaw(rid string, method string, args *proto.A) error {
	var a json.RawMessage
	if args != nil {
		var err error
		if a, err = json.Marshal(args); err != nil {
			return err
		}
	}
	return m.link.write(&proto.Envelope{T: proto.CCall, UID: m.UID, I: rid, M: method, A: a})
}
