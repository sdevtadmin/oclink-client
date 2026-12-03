package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"oclink/internal/proto"
)

// Version — версия клиента.
const Version = "0.1.3"

// Local — сервер на 127.0.0.1:7779: REST и MCP для всех машин, известных клиентам на этом ПК.
//
// Первый запущенный клиент захватывает порт и становится главным. Остальные регистрируют
// у него свои машины через локальную шину (POST /_bus) и раз в секунду пробуют снова:
// если главный умер, порт мгновенно переходит к следующему.
type Local struct {
	link     *Link
	log      Logger
	addr     string
	token    string // необязательный Bearer для /api и /mcp
	sessions *SessionRegistry

	mu    sync.Mutex
	main  bool
	ln    net.Listener
	srv   *http.Server
	known map[string]*knownMachine
}

type knownMachine struct {
	Token string
	Own   bool
	Seen  time.Time
}

// NewLocal создаёт локальный сервер (без запуска).
func NewLocal(link *Link, addr, token string, log Logger) *Local {
	if addr == "" {
		addr = "127.0.0.1:7779"
	}
	return &Local{link: link, log: log, addr: addr, token: token, sessions: NewSessionRegistry(), known: map[string]*knownMachine{}}
}

// Start запускает выборы главного в отдельной горутине; останавливается по ctx.
func (l *Local) Start(ctx context.Context) {
	go l.run(ctx)
}

// IsMain — этот клиент держит порт 7779.
func (l *Local) IsMain() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.main
}

// Addr — адрес локального сервера.
func (l *Local) Addr() string { return l.addr }

func (l *Local) run(ctx context.Context) {
	l.step(ctx)
	t := time.NewTicker(700 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			l.stop()
			return
		case <-t.C:
			l.step(ctx)
		}
	}
}

func (l *Local) stop() {
	l.mu.Lock()
	main := l.main
	srv := l.srv
	l.main, l.srv = false, nil
	l.mu.Unlock()
	if main && srv != nil {
		sh, cancel := context.WithTimeout(context.Background(), time.Second)
		srv.Shutdown(sh)
		cancel()
	}
}

func (l *Local) step(ctx context.Context) {
	l.mu.Lock()
	main := l.main
	l.mu.Unlock()
	if main {
		// Порт должен слушаться нами; если нет — теряем статус и пробуем снова.
		c, err := net.DialTimeout("tcp", l.addr, 400*time.Millisecond)
		if err != nil {
			l.log.Printf("local: порт %s больше не наш (%v), перевыборы", l.addr, err)
			l.stop()
		} else {
			c.Close()
		}
		return
	}
	ln, err := net.Listen("tcp", l.addr)
	if err == nil {
		srv := &http.Server{Handler: l.handler(), ReadHeaderTimeout: 15 * time.Second}
		l.mu.Lock()
		l.ln, l.srv, l.main = ln, srv, true
		l.mu.Unlock()
		l.log.Printf("этот клиент — главный: REST/MCP на http://%s ( /api , /mcp )", l.addr)
		go srv.Serve(ln)
		return
	}
	l.heartbeat(ctx)
}

// heartbeat регистрирует свои машины у действующего главного.
func (l *Local) heartbeat(ctx context.Context) {
	type item struct {
		UID   string `json:"uid"`
		Token string `json:"token"`
	}
	var items []item
	for _, m := range l.link.Machines() {
		if m.Want() {
			items = append(items, item{m.UID, m.Token})
		}
	}
	l.expireKnown()
	if len(items) == 0 {
		return
	}
	body, _ := json.Marshal(map[string]any{"items": items})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+l.addr+"/_bus", bytes.NewReader(body))
	if err != nil {
		return
	}
	if l.token != "" {
		req.Header.Set("Authorization", "Bearer "+l.token)
	}
	c := &http.Client{Timeout: 900 * time.Millisecond}
	if resp, err := c.Do(req); err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

func (l *Local) expireKnown() {
	l.mu.Lock()
	now := time.Now()
	for uid, k := range l.known {
		if !k.Own && now.Sub(k.Seen) > 4*time.Second {
			delete(l.known, uid)
		}
	}
	l.mu.Unlock()
}

// Want — клиент хочет быть подключён к машине.
func (m *Machine) Want() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.want
}

func (l *Local) authorized(r *http.Request) bool {
	if l.token == "" {
		return true
	}
	return r.Header.Get("Authorization") == "Bearer "+l.token
}

func (l *Local) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("POST /_bus", l.handleBus)
	mux.HandleFunc("GET /api/machines", l.guard(l.apiMachines))
	mux.HandleFunc("GET /api/machines/{uid}", l.guard(l.apiMachine))
	mux.HandleFunc("POST /api/{tool}", l.guard(l.apiTool))
	mux.HandleFunc("GET /api", l.guard(l.apiIndex))
	mux.HandleFunc("POST /mcp", l.guard(l.handleMCPPost))
	mux.HandleFunc("GET /mcp", l.guard(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Allow", "POST, DELETE")
		http.Error(w, "server-initiated streams are not supported", http.StatusMethodNotAllowed)
	}))
	mux.HandleFunc("DELETE /mcp", l.guard(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if !l.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "oclink %s — локальный сервер.\n\nGET  /api/machines            — все машины клиентов на этом ПК\nPOST /api/<инструмент>       — %s\nPOST /mcp                    — MCP (streamable HTTP)\n", Version, toolNames())
	})
	return mux
}

func (l *Local) guard(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !l.authorized(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h(w, r)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func (l *Local) handleBus(w http.ResponseWriter, r *http.Request) {
	if !l.authorized(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	var body struct {
		Items []struct {
			UID   string `json:"uid"`
			Token string `json:"token"`
		} `json:"items"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	now := time.Now()
	l.mu.Lock()
	for _, it := range body.Items {
		if proto.ValidUID(it.UID) && it.Token != "" {
			l.known[it.UID] = &knownMachine{Token: it.Token, Seen: now}
		}
	}
	l.mu.Unlock()
	writeJSON(w, map[string]any{"ok": true, "main": true})
}

func (l *Local) apiIndex(w http.ResponseWriter, _ *http.Request) {
	names := make([]string, 0, len(Tools))
	for _, t := range Tools {
		names = append(names, t.Name)
	}
	writeJSON(w, map[string]any{"tools": names})
}

func toolNames() string {
	s := ""
	for i, t := range Tools {
		if i > 0 {
			s += ", "
		}
		s += t.Name
	}
	return s
}

func (l *Local) apiMachines(w http.ResponseWriter, r *http.Request) {
	ms, err := l.ListMachines(r.Context())
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, map[string]any{"machines": ms, "count": len(ms)})
}

func (l *Local) apiMachine(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	for _, mv := range l.mustList(r) {
		if mv.UID == uid {
			writeJSON(w, mv)
			return
		}
	}
	http.Error(w, "machine not found", http.StatusNotFound)
}

func (l *Local) mustList(r *http.Request) []MachineView {
	ms, _ := l.ListMachines(r.Context())
	return ms
}

func (l *Local) apiTool(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("tool")
	t := FindTool(name)
	if t == nil {
		http.Error(w, "unknown tool "+name+" (see GET /api)", http.StatusNotFound)
		return
	}
	var raw json.RawMessage
	if r.ContentLength != 0 {
		b, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
		if err != nil {
			http.Error(w, "read body", http.StatusBadRequest)
			return
		}
		if len(bytes.TrimSpace(b)) > 0 {
			raw = json.RawMessage(b)
		}
	}
	res, err := t.Run(r.Context(), l, raw)
	if err != nil {
		writeJSONStatus(w, map[string]any{"error": err.Error()}, http.StatusOK)
		return
	}
	writeJSON(w, res.JSON)
}

func httpError(w http.ResponseWriter, err error) {
	writeJSONStatus(w, map[string]any{"error": err.Error()}, http.StatusBadGateway)
}

func writeJSONStatus(w http.ResponseWriter, v any, code int) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// --- Backend ---------------------------------------------------------------------

// ListMachines возвращает все машины, известные клиентам этого ПК (свои + по шине),
// включая offline под теми же токенами.
func (l *Local) ListMachines(ctx context.Context) ([]MachineView, error) {
	type src struct {
		token string
		own   bool
	}
	uids := map[string]src{}
	for _, m := range l.link.Machines() {
		if m.Want() {
			uids[m.UID] = src{m.Token, true}
		}
	}
	l.expireKnown()
	l.mu.Lock()
	for uid, k := range l.known {
		if _, ok := uids[uid]; !ok {
			uids[uid] = src{k.Token, false}
		}
	}
	l.mu.Unlock()
	byToken := map[string]map[string]bool{}
	for uid, s := range uids {
		if byToken[s.token] == nil {
			byToken[s.token] = map[string]bool{}
		}
		byToken[s.token][uid] = s.own
	}
	var out []MachineView
	var firstErr error
	for token, set := range byToken {
		items, err := l.link.List(ctx, token)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, it := range items {
			own := set[it.UID]
			out = append(out, MachineView{UID: it.UID, Online: it.Online, Attached: own || l.link.machine(it.UID) != nil, Seen: it.Seen, First: it.First, Info: it.Info})
		}
	}
	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Online != out[j].Online {
			return out[i].Online
		}
		return out[i].UID < out[j].UID
	})
	return out, nil
}

// Resolve подключает машину по uid (токен берётся у клиентов, если не указан).
func (l *Local) Resolve(ctx context.Context, token, uid string) (*Machine, error) {
	if token == "" {
		if m := l.link.machine(uid); m != nil {
			token = m.Token
		} else {
			l.mu.Lock()
			k := l.known[uid]
			if k != nil {
				token = k.Token
			}
			l.mu.Unlock()
		}
	}
	if token == "" {
		return nil, fmt.Errorf("машина %s неизвестна: сначала подключите её клиентом (oclink attach <токен> %s)", uid, uid)
	}
	m, err := l.link.Attach(ctx, token, uid)
	if err != nil {
		return nil, err
	}
	if !m.Online() {
		return m, errors.New("машина offline (компьютер выключен или недоступен)")
	}
	return m, nil
}

// Sessions — реестр сессий.
func (l *Local) Sessions() *SessionRegistry { return l.sessions }
