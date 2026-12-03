// Package lineedit — маленький редактор строки для сырого терминала (raw mode):
// ввод с историей и переносом, вывод поверх печатающей строки.
package lineedit

import (
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"oclink/internal/textw"

	"golang.org/x/term"
)

// Kind — вид нажатия.
type Kind int

const (
	KeyRune Kind = iota
	KeyEnter
	KeyBackspace
	KeyDelete
	KeyLeft
	KeyRight
	KeyUp
	KeyDown
	KeyHome
	KeyEnd
	KeyCtrl
	KeyEscape
	KeyInterrupt // Ctrl-C
	KeyEOF       // Ctrl-D
	KeyUnknown
)

// Key — одно нажатие.
type Key struct {
	Kind Kind
	R    rune // для KeyRune и KeyCtrl — символ
}

// Editor — состояние строки ввода.
type Editor struct {
	in  *os.File
	out *os.File

	mu     sync.Mutex
	prompt string
	buf    []rune
	pos    int
	hist   []string
	hi     int
	stash  string
	cols   int

	bytes   chan byte
	keys    chan Key
	done    chan struct{}
	state   *term.State
	restore func()
}

// New переводит терминал в raw mode.
func New() (*Editor, error) {
	in, out := os.Stdin, os.Stdout
	if !term.IsTerminal(int(in.Fd())) || !term.IsTerminal(int(out.Fd())) {
		return nil, os.ErrInvalid // нет интерактивного терминала
	}
	e := &Editor{in: in, out: out, bytes: make(chan byte, 1024), keys: make(chan Key, 64), done: make(chan struct{})}
	st, err := term.MakeRaw(int(in.Fd()))
	if err != nil {
		return nil, err
	}
	e.state = st
	e.restore = setupConsole(out)
	go e.readLoop()
	go e.parseLoop()
	return e, nil
}

// Close возвращает терминал в исходный вид.
func (e *Editor) Close() {
	select {
	case <-e.done:
	default:
		close(e.done)
	}
	if e.restore != nil {
		e.restore()
		e.restore = nil
	}
	if e.state != nil {
		term.Restore(int(e.in.Fd()), e.state)
		e.state = nil
	}
}

// Keys — канал нажатий; закрывается при EOF на stdin.
func (e *Editor) Keys() <-chan Key { return e.keys }

// SetPrompt меняет приглашение.
func (e *Editor) SetPrompt(p string) {
	e.mu.Lock()
	e.prompt = p
	e.mu.Unlock()
}

func (e *Editor) colsNow() int {
	if cols, _, err := term.GetSize(int(e.out.Fd())); err == nil && cols > 0 {
		e.cols = cols
	}
	if e.cols <= 0 {
		e.cols = 80
	}
	return e.cols
}

// rows — сколько физических строк занимает w колонок текста (курсор в конце).
func rows(w, cols int) int { return w/cols + 1 }

func (e *Editor) lineWidth() int { return textw.Width(e.prompt) + textw.Width(string(e.buf)) }

// erase стирает показанную строку ввода. Вызывать под e.mu.
func (e *Editor) erase() {
	cols := e.colsNow()
	w := e.lineWidth()
	e.out.WriteString("\r" + strings.Repeat("\x1b[A", rows(w, cols)-1) + "\x1b[J")
}

// redraw печатает prompt + буфер и ставит курсор на позицию. Вызывать под e.mu.
func (e *Editor) redraw() {
	cols := e.colsNow()
	var b strings.Builder
	b.WriteString(e.prompt)
	b.WriteString(string(e.buf))
	w := e.lineWidth()
	if w > 0 && w%cols == 0 {
		// Терминал держит курсор в последней колонке до следующего символа — доталкиваем.
		b.WriteString(" \x1b[D")
	}
	wt := textw.Width(e.prompt) + textw.Width(string(e.buf[:e.pos]))
	b.WriteString("\r" + strings.Repeat("\x1b[A", w/cols-wt/cols))
	b.WriteString("\x1b[" + itoa(wt%cols+1) + "G")
	e.out.WriteString(b.String())
}

// Redraw перерисовывает строку ввода.
func (e *Editor) Redraw() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.redraw()
}

// ClearLine стирает строку ввода (перед выводом вне редактора).
func (e *Editor) ClearLine() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.erase()
}

// Print выводит данные поверх строки ввода, затем восстанавливает строку.
func (e *Editor) Print(data []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(data) == 0 {
		return
	}
	e.erase()
	e.out.Write(data)
	e.redraw()
}

// Newline переводит строку после Enter (строка ввода остаётся на экране).
func (e *Editor) Newline() { e.out.WriteString("\r\n") }

// Println печатает строку поверх ввода.
func (e *Editor) Println(s string) { e.Print([]byte(s + "\r\n")) }

// Line возвращает текущий буфер.
func (e *Editor) Line() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return string(e.buf)
}

// Handle применяет нажатие; для Enter возвращает готовую строку.
func (e *Editor) Handle(k Key) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch k.Kind {
	case KeyRune:
		if k.R == 0 {
			return "", false
		}
		e.buf = append(e.buf, 0)
		copy(e.buf[e.pos+1:], e.buf[e.pos:])
		e.buf[e.pos] = k.R
		e.pos++
	case KeyEnter:
		line := string(e.buf)
		if line != "" && (len(e.hist) == 0 || e.hist[len(e.hist)-1] != line) {
			e.hist = append(e.hist, line)
		}
		e.hi = len(e.hist)
		e.buf, e.pos = nil, 0
		return line, true
	case KeyBackspace:
		if e.pos > 0 {
			e.buf = append(e.buf[:e.pos-1], e.buf[e.pos:]...)
			e.pos--
		}
	case KeyDelete:
		if e.pos < len(e.buf) {
			e.buf = append(e.buf[:e.pos], e.buf[e.pos+1:]...)
		}
	case KeyLeft:
		if e.pos > 0 {
			e.pos--
		}
	case KeyRight:
		if e.pos < len(e.buf) {
			e.pos++
		}
	case KeyHome:
		e.pos = 0
	case KeyEnd:
		e.pos = len(e.buf)
	case KeyUp:
		if e.hi > 0 {
			if e.hi == len(e.hist) {
				e.stash = string(e.buf)
			}
			e.hi--
			e.setBuf(e.hist[e.hi])
		}
	case KeyDown:
		if e.hi < len(e.hist) {
			e.hi++
			s := e.stash
			if e.hi < len(e.hist) {
				s = e.hist[e.hi]
			}
			e.setBuf(s)
		}
	case KeyCtrl:
		switch k.R {
		case 'a':
			e.pos = 0
		case 'e':
			e.pos = len(e.buf)
		case 'b':
			if e.pos > 0 {
				e.pos--
			}
		case 'f':
			if e.pos < len(e.buf) {
				e.pos++
			}
		case 'k':
			e.buf = append([]rune(nil), e.buf[:e.pos]...)
		case 'u':
			e.buf, e.pos = append([]rune(nil), e.buf[e.pos:]...), 0
		case 'w':
			i := e.pos
			for i > 0 && e.buf[i-1] == ' ' {
				i--
			}
			for i > 0 && e.buf[i-1] != ' ' {
				i--
			}
			e.buf = append(append([]rune(nil), e.buf[:i]...), e.buf[e.pos:]...)
			e.pos = i
		}
	default:
		return "", false
	}
	e.redraw()
	return "", false
}

func (e *Editor) setBuf(s string) {
	e.buf, e.pos = []rune(s), len([]rune(s))
}

// ResetLine очищает буфер (после Ctrl-C).
func (e *Editor) ResetLine() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setBuf("")
	e.hi = len(e.hist)
	e.redraw()
}

func (e *Editor) readLoop() {
	buf := make([]byte, 256)
	for {
		n, err := e.in.Read(buf)
		for i := 0; i < n; i++ {
			select {
			case e.bytes <- buf[i]:
			case <-e.done:
				return
			}
		}
		if err != nil {
			close(e.bytes)
			return
		}
	}
}

func (e *Editor) parseLoop() {
	for {
		k, ok := nextKey(e.bytes)
		if !ok {
			close(e.keys)
			return
		}
		select {
		case e.keys <- k:
		case <-e.done:
			return
		}
	}
}

var ctrlKeys = map[byte]rune{
	0x01: 'a', 0x02: 'b', 0x05: 'e', 0x06: 'f', 0x0B: 'k', 0x15: 'u', 0x17: 'w',
}

// nextKey собирает нажатие из потока байт (UTF-8, CSI/SS3, контрол-клавиши).
func nextKey(ch <-chan byte) (Key, bool) {
	b, ok := <-ch
	if !ok {
		return Key{}, false
	}
	switch {
	case b == 0x1B:
		seq, final := readEsc(ch)
		if len(seq) == 0 {
			return Key{Kind: KeyEscape}, true
		}
		return parseEsc(seq, final), true
	case b == 0x0D || b == 0x0A:
		return Key{Kind: KeyEnter}, true
	case b == 0x7F || b == 0x08:
		return Key{Kind: KeyBackspace}, true
	case b == 0x03:
		return Key{Kind: KeyInterrupt}, true
	case b == 0x04:
		return Key{Kind: KeyEOF}, true
	case b == 0x09:
		return Key{Kind: KeyRune, R: '\t'}, true
	case b < 0x20:
		if r, is := ctrlKeys[b]; is {
			return Key{Kind: KeyCtrl, R: r}, true
		}
		return Key{Kind: KeyUnknown}, true
	case b < 0x80:
		return Key{Kind: KeyRune, R: rune(b)}, true
	}
	// UTF-8: собираем руну из продолжений.
	n := utf8SeqLen(b)
	seq := []byte{b}
	timer := time.NewTimer(200 * time.Millisecond)
	defer timer.Stop()
	for len(seq) < n {
		select {
		case nb, ok := <-ch:
			if !ok {
				return Key{Kind: KeyUnknown}, true
			}
			seq = append(seq, nb)
		case <-timer.C:
			return Key{Kind: KeyUnknown}, true
		}
	}
	r, _ := utf8.DecodeRune(seq)
	if r == utf8.RuneError {
		return Key{Kind: KeyUnknown}, true
	}
	return Key{Kind: KeyRune, R: r}, true
}

// readEsc дочитывает байты после ESC до конца последовательности.
// Возвращает тело (без ESC) и признак, что последовательность завершена.
func readEsc(ch <-chan byte) (seq []byte, complete bool) {
	timer := time.NewTimer(40 * time.Millisecond)
	defer timer.Stop()
	for len(seq) < 32 {
		select {
		case nb, ok := <-ch:
			if !ok {
				return seq, false
			}
			seq = append(seq, nb)
			// CSI/SS3 заканчиваются байтом 0x40..0x7E (после хотя бы одного байта тела).
			if len(seq) >= 2 && nb >= 0x40 && nb <= 0x7E {
				return seq, true
			}
			if len(seq) == 1 && (nb == 'O' || nb == '[' || nb == ']') {
				continue
			}
			if len(seq) == 1 {
				return seq, true // Alt+клавиша и подобные
			}
		case <-timer.C:
			return seq, false
		}
	}
	return seq, false
}

func utf8SeqLen(b byte) int {
	switch {
	case b&0xE0 == 0xC0:
		return 2
	case b&0xF0 == 0xE0:
		return 3
	case b&0xF8 == 0xF0:
		return 4
	}
	return 1
}

func parseEsc(seq []byte, _ bool) Key {
	if len(seq) == 1 {
		// Alt+буква: вернём букву как обычный ввод только для служебных, иначе игнор.
		return Key{Kind: KeyUnknown}
	}
	body := seq[1:]
	if seq[0] == 'O' {
		switch body[0] {
		case 'A':
			return Key{Kind: KeyUp}
		case 'B':
			return Key{Kind: KeyDown}
		case 'C':
			return Key{Kind: KeyRight}
		case 'D':
			return Key{Kind: KeyLeft}
		case 'H':
			return Key{Kind: KeyHome}
		case 'F':
			return Key{Kind: KeyEnd}
		}
		return Key{Kind: KeyUnknown}
	}
	if seq[0] != '[' || len(body) == 0 {
		return Key{Kind: KeyUnknown}
	}
	final := body[len(body)-1]
	params := string(body[:len(body)-1])
	switch final {
	case 'A':
		return Key{Kind: KeyUp}
	case 'B':
		return Key{Kind: KeyDown}
	case 'C':
		return Key{Kind: KeyRight}
	case 'D':
		return Key{Kind: KeyLeft}
	case 'H':
		return Key{Kind: KeyHome}
	case 'F':
		return Key{Kind: KeyEnd}
	case 'Z':
		return Key{Kind: KeyRune, R: '\t'}
	case '~':
		switch strings.Split(params, ";")[0] {
		case "1", "7":
			return Key{Kind: KeyHome}
		case "3":
			return Key{Kind: KeyDelete}
		case "4", "8":
			return Key{Kind: KeyEnd}
		case "5":
			return Key{Kind: KeyUp}
		case "6":
			return Key{Kind: KeyDown}
		}
	}
	return Key{Kind: KeyUnknown}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var b [12]byte
	n := len(b)
	for v > 0 {
		n--
		b[n] = byte('0' + v%10)
		v /= 10
	}
	return string(b[n:])
}
