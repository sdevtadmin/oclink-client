package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"oclink/internal/lineedit"
	"oclink/internal/proto"
	"oclink/internal/shot"

	"golang.org/x/term"
)

// ConsoleOptions — параметры консоли attach.
type ConsoleOptions struct {
	NoEndpoint bool   // не открывать localhost:<порт>
	Port       int    // фиксированный порт эндпоинта; 0 — случайный
	ShotDir    string // куда складывать скриншоты по умолчанию (текущий каталог)
	Local      *Local // сервер 7779 (nil — выключен)
}

// RunConsole — интерактивная работа с компьютером: команды, вывод, скриншоты, файлы.
func RunConsole(ctx context.Context, m *Machine, o ConsoleOptions, log Logger) error {
	if !term.IsTerminal(int(os.Stdin.Fd())) || !term.IsTerminal(int(os.Stdout.Fd())) {
		return runPipe(ctx, m, o, log)
	}
	ed, err := lineedit.New()
	if err != nil {
		return runPipe(ctx, m, o, log)
	}
	defer ed.Close()

	var ep *Endpoint
	if !o.NoEndpoint {
		if ep, err = ListenEndpoint(m, fmt.Sprintf("127.0.0.1:%d", o.Port)); err != nil {
			ed.Println(fmt.Sprintf("[!] эндпоинт не открыт: %v", err))
			ep = nil
		} else {
			defer ep.Close()
		}
	}

	ed.Println(fmt.Sprintf("oclink %s — %s", Version, m.Label()))
	if info := m.Info(); info != nil && info.OS != "" {
		ed.Println(fmt.Sprintf("компьютер: %s, экран %dx%d", info.OS, info.W, info.H))
	}
	if ep != nil {
		ed.Println(fmt.Sprintf("эндпоинт:  %s  (NDJSON: exec/read/shell/…)", ep.Addr()))
	}
	if o.Local != nil {
		ed.Println(fmt.Sprintf("REST/MCP:  http://%s  (%s)", o.Local.Addr(), map[bool]string{true: "этот клиент — главный", false: "главный — другой клиент"}[o.Local.IsMain()]))
	}
	ed.Println("всё, что без ':', уходит в shell компьютера. :help — локальные команды, Ctrl-D — выход")

	c := &console{ctx: ctx, m: m, o: o, ed: ed, ep: ep, log: log}
	if m.Online() {
		c.openShell()
	} else {
		ed.Println("[!] компьютер offline — ждём, пока агент подключится")
	}
	wasOnline := m.Online()
	for {
		var sessCh <-chan struct{}
		if c.sess != nil {
			sessCh = c.sess.Notify()
		}
		select {
		case k, ok := <-ed.Keys():
			if !ok {
				c.close()
				return nil
			}
			if quit := c.key(k); quit {
				c.close()
				return nil
			}
		case <-sessCh:
			data, exited, _ := c.sess.Wait(ctx)
			ed.Print(data)
			if exited {
				_, code, text := c.sess.ExitStatus()
				c.sess = nil
				if text != "closed" {
					ed.Println(fmt.Sprintf("[!] сессия завершена (код %d)", code))
				}
			}
		case <-m.Notify():
			if on := m.Online(); on != wasOnline {
				wasOnline = on
				if on {
					ed.Println("[i] компьютер снова онлайн")
					if c.sess == nil {
						c.openShell()
					}
				} else {
					c.sess = nil
					ed.Println("[!] компьютер недоступен (offline)")
				}
			}
		case <-ctx.Done():
			c.close()
			return nil
		}
	}
}

type console struct {
	ctx     context.Context
	m       *Machine
	o       ConsoleOptions
	ed      *lineedit.Editor
	ep      *Endpoint
	log     Logger
	sess    *Session
	closing bool
}

func (c *console) openShell() {
	s, err := c.m.OpenShell(c.ctx, "")
	if err != nil {
		c.ed.Println("[!] shell: " + err.Error())
		return
	}
	c.sess = s
}

func (c *console) close() {
	if c.closing {
		return
	}
	c.closing = true
	if c.sess != nil {
		c.sess.Close()
	}
}

func (c *console) key(k lineedit.Key) bool {
	switch k.Kind {
	case lineedit.KeyInterrupt:
		if c.ed.Line() != "" {
			c.ed.ResetLine()
		} else if c.sess != nil {
			c.ed.Println("^C")
			c.m.send(c.sess.ID, proto.MInterrupt, nil)
		}
	case lineedit.KeyEOF:
		return c.ed.Line() == ""
	case lineedit.KeyEnter:
		line, _ := c.ed.Handle(k)
		c.ed.Newline()
		return c.line(line)
	default:
		c.ed.Handle(k)
	}
	return false
}

func (c *console) line(line string) bool {
	switch {
	case line == "exit" || line == ":q" || line == ":quit":
		return true
	case strings.HasPrefix(line, ":"):
		c.local(line)
	case c.sess != nil:
		c.sess.WriteString(line + "\n")
	default:
		c.ed.Println("[!] нет сессии: компьютер offline")
	}
	return false
}

const helpText = `локальные команды:
  :shot [-a] [файл]      снимок экрана OpenComputers → PNG (по умолчанию shot-<uid>-<время>.png); -a — прямо в консоль
  :put <локально> <там>  залить файл на компьютер
  :get <там> [локально]  скачать файл с компьютера
  :ls [путь]             листинг (по умолчанию /home)
  :exec <команда>        выполнить разово с захватом вывода (не через сессию)
  :lua <код>             выполнить Lua на компьютере
  :type <текст>          напечатать в игровой терминал (на экран), \n — Enter
  :info | :ping          сведения о компьютере | задержка
  :endpoint              адрес локального эндпоинта
  :reboot | :upgrade     перезагрузить | перечитать агент на компьютере
  exit | :q              выйти`

func (c *console) local(line string) {
	fields := strings.Fields(line)
	cmd := strings.ToLower(fields[0])
	args := fields[1:]
	ctx := c.ctx
	switch cmd {
	case ":help", ":h", ":?":
		for _, l := range strings.Split(helpText, "\n") {
			c.ed.Println(l)
		}
	case ":endpoint":
		if c.ep == nil {
			c.ed.Println("[!] эндпоинт выключен")
		} else {
			c.ed.Println(c.ep.Addr().String())
		}
	case ":ping":
		t := time.Now()
		if _, err := c.m.Ping(ctx); err != nil {
			c.ed.Println("[!] " + err.Error())
		} else {
			c.ed.Println(fmt.Sprintf("%.0f ms", float64(time.Since(t).Microseconds())/1000))
		}
	case ":info":
		info, err := c.m.FetchInfo(ctx)
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		c.ed.Println(fmt.Sprintf("%s  адрес %s  экран %dx%d  память %d/%d КБ  агент %s",
			info.OS, short(info.Addr), info.W, info.H, info.Ram/1024, info.RamT/1024, info.Agent))
		for _, fs := range info.Fs {
			c.ed.Println(fmt.Sprintf("  %-8s %6d КБ свободно из %6d КБ%s", fs.P, fs.F/1024, fs.T/1024, map[bool]string{true: "  (read-only)", false: ""}[fs.R]))
		}
	case ":shot":
		c.cmdShot(args)
	case ":put":
		if len(args) < 2 {
			c.ed.Println(":put <локально> <там>")
			return
		}
		f, err := os.Open(args[0])
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		defer f.Close()
		n, err := c.m.WriteFrom(ctx, args[1], f, false)
		if err != nil {
			c.ed.Println(fmt.Sprintf("[!] %v (записано %d байт)", err, n))
			return
		}
		c.ed.Println(fmt.Sprintf("[i] залито %d байт → %s", n, args[1]))
	case ":get":
		if len(args) < 1 {
			c.ed.Println(":get <там> [локально]")
			return
		}
		local := filepath.Base(args[0])
		if len(args) > 1 {
			local = args[1]
		}
		f, err := os.Create(local)
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		n, err := c.m.ReadTo(ctx, args[0], f, 0)
		f.Close()
		if err != nil {
			c.ed.Println(fmt.Sprintf("[!] %v (получено %d байт)", err, n))
			return
		}
		c.ed.Println(fmt.Sprintf("[i] скачано %d байт → %s", n, local))
	case ":ls":
		path := "/home"
		if len(args) > 0 {
			path = args[0]
		}
		entries, err := c.m.Ls(ctx, path)
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
		var b strings.Builder
		for _, e := range entries {
			if e.Kind == "d" {
				b.WriteString(e.Name + "/  ")
			} else {
				b.WriteString(fmt.Sprintf("%s (%d)  ", e.Name, e.Size))
			}
		}
		c.ed.Println(strings.TrimRight(b.String(), " "))
	case ":exec":
		if len(args) == 0 {
			c.ed.Println(":exec <команда>")
			return
		}
		cmdline := strings.TrimSpace(strings.TrimPrefix(line, ":exec"))
		r, err := c.m.Exec(ctx, cmdline, &ExecOptions{OnOut: func(stream string, data []byte) {
			if stream == "e" {
				data = append([]byte("\x1b[31m"), data...)
				data = append(data, []byte("\x1b[0m")...)
			}
			c.ed.Print(data)
		}})
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		c.ed.Println(fmt.Sprintf("[i] код выхода %d", r.Code))
	case ":lua":
		code := strings.TrimSpace(strings.TrimPrefix(line, ":lua"))
		if code == "" {
			c.ed.Println(":lua <код>")
			return
		}
		vals, err := c.m.Lua(ctx, code)
		if err != nil {
			c.ed.Println("[!] " + err.Error())
			return
		}
		c.ed.Println(strings.Join(rawStrings(vals), "  "))
	case ":type":
		text := strings.TrimPrefix(strings.TrimPrefix(line, ":type"), " ")
		if err := c.m.Type(ctx, strings.ReplaceAll(text, `\n`, "\n")); err != nil {
			c.ed.Println("[!] " + err.Error())
		}
	case ":reboot":
		if err := c.m.Reboot(ctx); err != nil {
			c.ed.Println("[!] " + err.Error())
		} else {
			c.ed.Println("[i] перезагрузка отправлена")
		}
	case ":upgrade":
		if err := c.m.Upgrade(ctx); err != nil {
			c.ed.Println("[!] " + err.Error())
		} else {
			c.ed.Println("[i] агент перечитал файл")
		}
	default:
		c.ed.Println("[!] неизвестная команда, :help")
	}
}

func rawStrings(vals []json.RawMessage) []string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		out = append(out, string(v))
	}
	return out
}

func (c *console) cmdShot(args []string) {
	ansi, outPath := false, ""
	for _, a := range args {
		if a == "-a" {
			ansi = true
		} else {
			outPath = a
		}
	}
	s, err := c.m.Shot(c.ctx)
	if err != nil {
		c.ed.Println("[!] " + err.Error())
		return
	}
	if ansi {
		c.ed.Print([]byte(shot.ANSI(s)))
		return
	}
	png, err := shot.PNG(s)
	if err != nil {
		c.ed.Println("[!] " + err.Error())
		return
	}
	if outPath == "" {
		dir := c.o.ShotDir
		if dir == "" {
			dir, _ = os.Getwd()
		}
		outPath = filepath.Join(dir, fmt.Sprintf("shot-%s-%s.png", c.m.UID, time.Now().Format("20060102-150405")))
	}
	if err := os.WriteFile(outPath, png, 0o644); err != nil {
		c.ed.Println("[!] " + err.Error())
		return
	}
	c.ed.Println("[i] скриншот: " + outPath)
}

func short(s string) string {
	if len(s) > 13 {
		return s[:8]
	}
	return s
}

// runPipe — неинтерактивный режим (stdin/stdout не терминал): строки из stdin идут
// в shell, вывод печатается как есть. Для скриптов: echo ls | oclink attach …
func runPipe(ctx context.Context, m *Machine, o ConsoleOptions, log Logger) error {
	if !o.NoEndpoint {
		if ep, err := ListenEndpoint(m, fmt.Sprintf("127.0.0.1:%d", o.Port)); err == nil {
			defer ep.Close()
			fmt.Fprintf(os.Stderr, "эндпоинт: %s\n", ep.Addr())
		}
	}
	if !m.Online() {
		return errors.New("компьютер offline")
	}
	s, err := m.OpenShell(ctx, "")
	if err != nil {
		return err
	}
	defer s.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			data, exited, err := s.Wait(ctx)
			if len(data) > 0 {
				os.Stdout.Write(data)
			}
			if exited || err != nil {
				return
			}
		}
	}()
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 1<<20)
	first := true
	for in.Scan() {
		line := in.Text()
		if first && strings.HasPrefix(line, "#!") {
			first = false
			continue
		}
		first = false
		if err := s.WriteString(line + "\n"); err != nil {
			return err
		}
	}
	s.CloseInput()
	select {
	case <-done:
	case <-time.After(180 * time.Second):
	}
	return nil
}
