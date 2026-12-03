// Package proto описывает сообщения между агентом на OpenComputers, хабом (rm) и клиентом.
//
// Агент <-> хаб: HTTP long-poll, тело = NDJSON (один JSON-объект в строке), только ASCII
// (не-ASCII экранируется как \uXXXX, бинарные данные - base64).
// Клиент <-> хаб: websocket, один JSON-объект на кадр.
package proto

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// Версия протокола агента.
const Version = 1

// Методы (хаб -> агент), поле "m".
const (
	MPing      = "ping"
	MInfo      = "info"
	MExec      = "exec"      // a.c = команда, a.d = cwd, a.to = таймаут (сек)
	MShell     = "shell"     // a.d = cwd; ответ r.s = id сессии
	MIn        = "in"        // i = rid|sid, a.d = base64, a.e = eof
	MClose     = "close"     // i = rid|sid
	MShot      = "shot"      // r = Shot
	MLs        = "ls"        // a.p
	MStat      = "stat"      // a.p
	MRm        = "rm"        // a.p
	MMv        = "mv"        // a.a, a.b
	MMkdir     = "mkdir"     // a.p
	MWOpen     = "wopen"     // a.p, a.m (w|a); ответ r.h = handle
	MWChunk    = "wchunk"    // a.h, a.d; без ответа
	MWClose    = "wclose"    // a.h; ответ r.n = всего байт
	MRead      = "read"      // a.p, a.o, a.n; поток fch, затем res r.n = размер
	MType      = "type"      // a.x = текст в клавиатуру игрового терминала
	MInterrupt = "interrupt" // i = sid; послать interrupted в сессию (Ctrl-C)
	MLua       = "lua"       // a.s = код; r.v = значения
	MReboot    = "reboot"
	MStop      = "stop"
	MUpgrade   = "upgrade" // перечитать свой файл и рестартовать
)

// Типы (агент -> хаб), поле "t".
const (
	THi   = "hi"   // r = Info
	TOut  = "out"  // i, s = "o"|"e", d = base64
	TRes  = "res"  // i, ok, r | e
	TExit = "exit" // i = sid, c = код
	TFch  = "fch"  // i, d = base64 (кусок файла для read)
	TLog  = "log"  // e = текст
	TBye  = "bye"
)

// Аргументы метода. Одна структура на все методы; поля по смыслу не пересекаются.
type A struct {
	C  string  `json:"c,omitempty"`  // exec: командная строка
	D  string  `json:"d,omitempty"`  // cwd (exec/shell) | base64 данные (in/wchunk)
	TO float64 `json:"to,omitempty"` // exec: таймаут, сек
	E  bool    `json:"e,omitempty"`  // in: закрыть stdin
	P  string  `json:"p,omitempty"`  // путь
	B  string  `json:"b,omitempty"`  // mv: куда
	MD string  `json:"md,omitempty"` // wopen: режим
	H  int     `json:"h,omitempty"`  // handle файла
	O  int64   `json:"o,omitempty"`  // read: смещение
	N  int64   `json:"n,omitempty"`  // read: максимум байт
	X  string  `json:"x,omitempty"`  // type: текст
	S  string  `json:"s,omitempty"`  // lua: исходник
}

// Msg — универсальное сообщение агента.
type Msg struct {
	T  string          `json:"t,omitempty"`
	I  string          `json:"i,omitempty"`
	M  string          `json:"m,omitempty"`
	A  json.RawMessage `json:"a,omitempty"`
	S  string          `json:"s,omitempty"`
	D  string          `json:"d,omitempty"`
	OK *bool           `json:"ok,omitempty"`
	R  json.RawMessage `json:"r,omitempty"`
	E  string          `json:"e,omitempty"`
	C  *int            `json:"c,omitempty"`
}

func OK(v bool) *bool { return &v }
func Code(v int) *int { return &v }

// --- ответы (r) ---------------------------------------------------------------

type ResPing struct {
	U float64 `json:"u"` // uptime, сек
}

type ResExec struct {
	C int `json:"c"` // код выхода
}

type ResShell struct {
	S string `json:"s"` // id сессии
}

// Entry — строка листинга: JSON-массив [name, kind, size].
type Entry struct {
	Name string
	Kind string // "f" | "d"
	Size int64
}

func (e *Entry) UnmarshalJSON(b []byte) error {
	var raw [3]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if len(raw[0]) == 0 || len(raw[1]) == 0 {
		return errors.New("bad entry")
	}
	if err := json.Unmarshal(raw[0], &e.Name); err != nil {
		return err
	}
	if err := json.Unmarshal(raw[1], &e.Kind); err != nil {
		return err
	}
	if len(raw[2]) > 0 {
		if err := json.Unmarshal(raw[2], &e.Size); err != nil {
			return err
		}
	}
	return nil
}

type ResLs struct {
	E []Entry `json:"e"`
}

type ResStat struct {
	K string `json:"k"` // "f" | "d"
	N int64  `json:"n"`
}

type ResHandle struct {
	H int `json:"h"`
}

type ResBytes struct {
	N int64 `json:"n"`
}

type ResLua struct {
	V []json.RawMessage `json:"v"`
}

// FsSpace — один смонтированный диск в Info.
type FsSpace struct {
	P string `json:"p"` // точка монтирования
	T int64  `json:"t"` // всего
	F int64  `json:"f"` // свободно
	R bool   `json:"r"` // read-only
}

// Info — то, что агент сообщает о компьютере.
type Info struct {
	OS    string    `json:"os,omitempty"` // "OpenOS 1.8.10"
	Addr  string    `json:"a,omitempty"`  // адрес компьютера
	W     int       `json:"w,omitempty"`  // экран, колонок
	H     int       `json:"h,omitempty"`  // экран, строк
	Dep   int       `json:"dep,omitempty"`
	Ram   int64     `json:"ram,omitempty"`  // свободно, байт
	RamT  int64     `json:"ramt,omitempty"` // всего
	Fs    []FsSpace `json:"fs,omitempty"`
	Agent string    `json:"ag,omitempty"` // версия агента
	Hub   string    `json:"hub,omitempty"`
}

// Shot — снимок экрана OpenComputers.
type Shot struct {
	W   int       `json:"w"`
	H   int       `json:"h"`
	Dep int       `json:"dep,omitempty"`
	R   []ShotRow `json:"r"`
}

// ShotRow — строка экрана: текст (одна кодовая точка на клетку) и runs цветов.
type ShotRow struct {
	T string     `json:"t"`
	C [][3]int64 `json:"c"` // [fg 0xRRGGBB, bg 0xRRGGBB, длина]
}

// --- конверт клиент <-> хаб ---------------------------------------------------

const (
	CAttach = "attach"
	CDetach = "detach"
	CList   = "list"
	CCall   = "call"
	CPing   = "ping"

	RAttached = "attached"
	RDetached = "detached"
	RMachines = "machines"
	RMsg      = "m"
	RState    = "state"
	RPong     = "pong"
)

// Envelope — кадр websocket между клиентом и хабом.
type Envelope struct {
	T      string          `json:"t"`
	Token  string          `json:"token,omitempty"`
	UID    string          `json:"uid,omitempty"`
	I      string          `json:"i,omitempty"`
	M      string          `json:"m,omitempty"`
	A      json.RawMessage `json:"a,omitempty"`
	OK     bool            `json:"ok,omitempty"`
	Error  string          `json:"error,omitempty"`
	Online bool            `json:"online,omitempty"`
	Info   *Info           `json:"info,omitempty"`
	Items  []ListItem      `json:"items,omitempty"`
	Msg    json.RawMessage `json:"msg,omitempty"` // для RMsg: сообщение агента
}

type ListItem struct {
	UID    string `json:"uid"`
	Online bool   `json:"online"`
	Seen   int64  `json:"seen"`
	First  int64  `json:"first"`
	Info   *Info  `json:"info,omitempty"`
}

// ValidToken проверяет пользовательский токен.
func ValidToken(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

// ValidUID проверяет 9-значный код компьютера.
func ValidUID(s string) bool {
	if len(s) != 9 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// SplitRID делит "<conn>.<rid>" на id соединения и rid клиента.
func SplitRID(s string) (conn, rid string, ok bool) {
	dot := strings.IndexByte(s, '.')
	if dot <= 0 || dot == len(s)-1 {
		return "", "", false
	}
	for i := 0; i < dot; i++ {
		if s[i] < '0' || s[i] > '9' {
			return "", "", false
		}
	}
	return s[:dot], s[dot+1:], true
}

// EncodeLine кодирует сообщение одной строкой NDJSON.
func EncodeLine(m *Msg) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(m); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
