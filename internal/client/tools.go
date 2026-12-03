package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sync"
	"time"
	"unicode/utf8"

	"oclink/internal/proto"
	"oclink/internal/shot"
)

// MachineView — компьютер в списке машин локального сервера.
type MachineView struct {
	UID      string      `json:"uid"`
	Online   bool        `json:"online"`
	Attached bool        `json:"attached"`
	Seen     int64       `json:"seen"`
	First    int64       `json:"first"`
	Info     *proto.Info `json:"info,omitempty"`
}

// Backend даёт инструментам доступ к компьютерам (один и тот же код для REST и MCP).
type Backend interface {
	// ListMachines возвращает все машины, известные локальным клиентам.
	ListMachines(ctx context.Context) ([]MachineView, error)
	// Resolve возвращает подключённую машину по uid; token можно опустить, если uid известен.
	Resolve(ctx context.Context, token, uid string) (*Machine, error)
	// Sessions — реестр интерактивных сессий.
	Sessions() *SessionRegistry
}

// SessionRegistry — открытые shell-сессии для инструментов.
type SessionRegistry struct {
	mu    sync.Mutex
	next  int
	items map[string]*SessionItem
}

// SessionItem — сессия с ключом для инструментов.
type SessionItem struct {
	Key string
	S   *Session
	M   *Machine
}

// NewSessionRegistry создаёт реестр.
func NewSessionRegistry() *SessionRegistry {
	return &SessionRegistry{items: map[string]*SessionItem{}}
}

// Open открывает shell на машине и возвращает ключ сессии.
func (r *SessionRegistry) Open(ctx context.Context, m *Machine, cwd string) (*SessionItem, error) {
	s, err := m.OpenShell(ctx, cwd)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.next++
	it := &SessionItem{Key: fmt.Sprintf("sh%d", r.next), S: s, M: m}
	r.items[it.Key] = it
	r.mu.Unlock()
	return it, nil
}

// Get находит живую сессию по ключу.
func (r *SessionRegistry) Get(key string) (*SessionItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	it := r.items[key]
	if it == nil {
		return nil, fmt.Errorf("no such session %q", key)
	}
	if exited, _, _ := it.S.ExitStatus(); exited {
		delete(r.items, key)
		return nil, fmt.Errorf("session %s already closed", key)
	}
	return it, nil
}

// Close закрывает сессию.
func (r *SessionRegistry) Close(key string) {
	r.mu.Lock()
	it := r.items[key]
	delete(r.items, key)
	r.mu.Unlock()
	if it != nil {
		it.S.Close()
	}
}

// Tool — один инструмент REST/MCP.
type Tool struct {
	Name   string
	Desc   string
	Schema string
	Run    func(ctx context.Context, b Backend, args json.RawMessage) (Result, error)
}

// Result — результат инструмента.
type Result struct {
	JSON  any    // ответ REST; для MCP — текст (JSON), если нет Text
	Text  string // текст для MCP (если пусто — печается JSON)
	Image []byte // PNG для MCP (image-контент); REST получает его в image_b64
}

func decodeArgs(raw json.RawMessage, v any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("bad arguments: %w", err)
	}
	return nil
}

// textOf возвращает строку, если b — валидный UTF-8, иначе пустую строку.
func textOf(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	return ""
}

type ident struct {
	Token string `json:"token"`
	UID   string `json:"uid"`
}

func (id ident) machine(ctx context.Context, b Backend) (*Machine, error) {
	if id.UID == "" {
		return nil, errors.New("uid is required (9 digits; see list_machines)")
	}
	return b.Resolve(ctx, id.Token, id.UID)
}

func withImage(r Result) Result {
	if len(r.Image) > 0 {
		m, _ := r.JSON.(map[string]any)
		if m != nil {
			m["image_b64"] = b64(r.Image)
		}
	}
	return r
}

// Tools — все инструменты локального сервера.
var Tools = []Tool{
	{
		Name:   "list_machines",
		Desc:   "Компьютеры OpenComputers, известные локальным клиентам: uid, online, сведения. Offline-машины остаются в списке (недоступны, пока не включатся).",
		Schema: `{"type":"object","properties":{}}`,
		Run: func(ctx context.Context, b Backend, _ json.RawMessage) (Result, error) {
			ms, err := b.ListMachines(ctx)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"machines": ms, "count": len(ms)}}, nil
		},
	},
	{
		Name:   "machine_info",
		Desc:   "Сведения о компьютере от агента: ОС, экран, память, диски.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var id ident
			if err := decodeArgs(raw, &id); err != nil {
				return Result{}, err
			}
			m, err := id.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			info, err := m.FetchInfo(ctx)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: info}, nil
		},
	},
	{
		Name: "exec",
		Desc: "Выполнить командную строку в shell OpenComputers на компьютере и дождаться завершения. " +
			"Возвращает код выхода и точный вывод (stdout/stderr; *_b64 — те же байты в base64, если есть не-UTF-8).",
		Schema: `{"type":"object","required":["uid","command"],"properties":{
			"uid":{"type":"string"},"token":{"type":"string"},
			"command":{"type":"string","description":"командная строка OpenOS: ls, cat a.lua, lua x.lua, ..."},
			"cwd":{"type":"string","description":"рабочий каталог, по умолчанию /home"},
			"timeout_sec":{"type":"integer","description":"лимит времени; по истечении процесс убивается"},
			"stdin":{"type":"string","description":"данные в stdin"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Command string `json:"command"`
				Cwd     string `json:"cwd"`
				Timeout int    `json:"timeout_sec"`
				Stdin   string `json:"stdin"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if a.Command == "" {
				return Result{}, errors.New("command is required")
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			o := &ExecOptions{Cwd: a.Cwd, Stdin: []byte(a.Stdin)}
			if a.Timeout > 0 {
				o.Timeout = time.Duration(a.Timeout) * time.Second
			}
			r, err := m.Exec(ctx, a.Command, o)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{
				"code": r.Code, "stdout": textOf(r.Stdout), "stderr": textOf(r.Stderr),
				"stdout_b64": b64(r.Stdout), "stderr_b64": b64(r.Stderr),
			}}, nil
		},
	},
	{
		Name:   "shell_open",
		Desc:   "Открыть интерактивный shell (как sh) на компьютере. Возвращает sid для shell_write/shell_read.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"cwd":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Cwd string `json:"cwd"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			it, err := b.Sessions().Open(ctx, m, a.Cwd)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"sid": it.Key, "uid": m.UID}}, nil
		},
	},
	{
		Name:   "shell_write",
		Desc:   "Отправить данные в stdin открытого shell (команда — со строки с \\n).",
		Schema: `{"type":"object","required":["sid","data"],"properties":{"sid":{"type":"string"},"data":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				SID  string `json:"sid"`
				Data string `json:"data"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			it, err := b.Sessions().Get(a.SID)
			if err != nil {
				return Result{}, err
			}
			if err := it.S.WriteString(a.Data); err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, nil
		},
	},
	{
		Name:   "shell_read",
		Desc:   "Прочитать новый вывод сессии shell (ждёт до wait_ms, по умолчанию 1500).",
		Schema: `{"type":"object","required":["sid"],"properties":{"sid":{"type":"string"},"wait_ms":{"type":"integer"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				SID    string `json:"sid"`
				WaitMS int    `json:"wait_ms"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			it, err := b.Sessions().Get(a.SID)
			if err != nil {
				return Result{}, err
			}
			wait := time.Duration(a.WaitMS) * time.Millisecond
			if wait <= 0 || wait > 60*time.Second {
				wait = 1500 * time.Millisecond
			}
			rctx, cancel := context.WithTimeout(ctx, wait)
			defer cancel()
			data, exited, _ := it.S.Wait(rctx)
			_, code, text := it.S.ExitStatus()
			return Result{JSON: map[string]any{
				"data": textOf(data), "data_b64": b64(data), "exited": exited, "code": code, "reason": text,
			}}, nil
		},
	},
	{
		Name:   "shell_close",
		Desc:   "Закрыть сессию shell (убивает запущенные в ней процессы).",
		Schema: `{"type":"object","required":["sid"],"properties":{"sid":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				SID string `json:"sid"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if _, err := b.Sessions().Get(a.SID); err != nil {
				return Result{}, err
			}
			b.Sessions().Close(a.SID)
			return Result{JSON: map[string]any{"ok": true}}, nil
		},
	},
	{
		Name:   "list_dir",
		Desc:   "Содержимое каталога на компьютере.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"path":{"type":"string","description":"по умолчанию /"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Path string `json:"path"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if a.Path == "" {
				a.Path = "/"
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			entries, err := m.Ls(ctx, a.Path)
			if err != nil {
				return Result{}, err
			}
			out := make([]proto.Entry, 0, len(entries))
			for _, e := range entries {
				if e.Kind == "d" {
					e.Size = 0
				}
				out = append(out, e)
			}
			return Result{JSON: map[string]any{"path": a.Path, "entries": entriesJSON(out)}}, nil
		},
	},
	{
		Name: "read_file",
		Desc: "Прочитать файл с компьютера. content — если это UTF-8, иначе только content_b64. " +
			"Максимум 64 MiB; для больших файлов используйте exec с head/tail на месте.",
		Schema: `{"type":"object","required":["uid","path"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"path":{"type":"string"},"max_bytes":{"type":"integer"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Path string `json:"path"`
				Max  int64  `json:"max_bytes"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if a.Path == "" {
				return Result{}, errors.New("path is required")
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			var w memBuffer
			n, err := m.ReadTo(ctx, a.Path, &w, a.Max)
			if err != nil {
				return Result{}, err
			}
			data := w.b
			res := map[string]any{"path": a.Path, "size": n, "content_b64": b64(data)}
			if utf8.Valid(data) {
				res["content"] = string(data)
			}
			if a.Max > 0 && n > int64(len(data)) {
				res["truncated"] = true
			}
			return Result{JSON: res}, nil
		},
	},
	{
		Name: "write_file",
		Desc: "Записать файл на компьютер (content — текст, content_b64 — байты). Родительские каталоги создаются.",
		Schema: `{"type":"object","required":["uid","path"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"path":{"type":"string"},
			"content":{"type":"string"},"content_b64":{"type":"string"},"append":{"type":"boolean"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Path       string `json:"path"`
				Content    string `json:"content"`
				ContentB64 string `json:"content_b64"`
				Append     bool   `json:"append"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if a.Path == "" {
				return Result{}, errors.New("path is required")
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			data := []byte(a.Content)
			if a.ContentB64 != "" {
				if data = unb64(a.ContentB64); data == nil {
					return Result{}, errors.New("content_b64 is not valid base64")
				}
			}
			if dir := path.Dir(a.Path); dir != "" && dir != "." && dir != "/" {
				m.Mkdir(ctx, dir)
			}
			n, err := m.WriteFile(ctx, a.Path, data, a.Append)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"path": a.Path, "bytes": n}}, nil
		},
	},
	{
		Name:   "remove",
		Desc:   "Удалить файл или пустой каталог.",
		Schema: `{"type":"object","required":["uid","path"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"path":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Path string `json:"path"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, m.Rm(ctx, a.Path)
		},
	},
	{
		Name:   "move",
		Desc:   "Переименовать или переместить файл/каталог.",
		Schema: `{"type":"object","required":["uid","from","to"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"from":{"type":"string"},"to":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				From string `json:"from"`
				To   string `json:"to"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, m.Mv(ctx, a.From, a.To)
		},
	},
	{
		Name:   "mkdir",
		Desc:   "Создать каталог со всеми родителями.",
		Schema: `{"type":"object","required":["uid","path"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"path":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Path string `json:"path"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, m.Mkdir(ctx, a.Path)
		},
	},
	{
		Name:   "screenshot",
		Desc:   "Снимок экрана OpenComputers (игровой screen): картинка PNG + текстовое содержимое. Проверяйте так вывод программ с UI.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var id ident
			if err := decodeArgs(raw, &id); err != nil {
				return Result{}, err
			}
			m, err := id.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			s, err := m.Shot(ctx)
			if err != nil {
				return Result{}, err
			}
			png, err := shot.PNG(s)
			if err != nil {
				return Result{}, err
			}
			txt := shot.Text(s)
			return withImage(Result{JSON: map[string]any{"width": s.W, "height": s.H, "text": txt}, Text: "Экран " +
				fmt.Sprint(s.W) + "x" + fmt.Sprint(s.H) + ":\n" + txt, Image: png}), nil
		},
	},
	{
		Name:   "screen_text",
		Desc:   "Текст с экрана OpenComputers без картинки.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var id ident
			if err := decodeArgs(raw, &id); err != nil {
				return Result{}, err
			}
			m, err := id.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			s, err := m.Shot(ctx)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"width": s.W, "height": s.H, "text": shot.Text(s)}}, nil
		},
	},
	{
		Name: "type_text",
		Desc: "Напечатать текст в клавиатуру игрового терминала OpenComputers (как игрок): попадает в программу, " +
			"работающая на экране. Каждая строка подтверждается Enter, если текст кончается на \\n. Смотрите результат через screenshot.",
		Schema: `{"type":"object","required":["uid","text"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"text":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Text string `json:"text"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			if a.Text == "" {
				return Result{}, errors.New("text is required")
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, m.Type(ctx, a.Text)
		},
	},
	{
		Name:   "run_lua",
		Desc:   "Выполнить Lua-код на компьютере (OpenOS, Lua 5.2) и вернуть значения всех return.",
		Schema: `{"type":"object","required":["uid","code"],"properties":{"uid":{"type":"string"},"token":{"type":"string"},"code":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var a struct {
				ident
				Code string `json:"code"`
			}
			if err := decodeArgs(raw, &a); err != nil {
				return Result{}, err
			}
			m, err := a.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			vals, err := m.Lua(ctx, a.Code)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"values": vals}}, nil
		},
	},
	{
		Name:   "reboot",
		Desc:   "Перезагрузить компьютер. Агент поднимется сам (rc-сервис) и вернётся онлайн через несколько секунд.",
		Schema: `{"type":"object","required":["uid"],"properties":{"uid":{"type":"string"},"token":{"type":"string"}}}`,
		Run: func(ctx context.Context, b Backend, raw json.RawMessage) (Result, error) {
			var id ident
			if err := decodeArgs(raw, &id); err != nil {
				return Result{}, err
			}
			m, err := id.machine(ctx, b)
			if err != nil {
				return Result{}, err
			}
			return Result{JSON: map[string]any{"ok": true}}, m.Reboot(ctx)
		},
	},
}

// entriesJSON выдаёт листинг массивами [name, kind, size] — как от агента.
func entriesJSON(e []proto.Entry) [][3]any {
	out := make([][3]any, 0, len(e))
	for _, x := range e {
		out = append(out, [3]any{x.Name, x.Kind, x.Size})
	}
	return out
}

// FindTool находит инструмент по имени.
func FindTool(name string) *Tool {
	for i := range Tools {
		if Tools[i].Name == name {
			return &Tools[i]
		}
	}
	return nil
}
