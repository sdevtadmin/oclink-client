// oclink — мост между компьютерами OpenComputers и вами: hub (rm), dl и клиент.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"oclink/internal/client"
	"oclink/internal/hub"
	"oclink/internal/shot"
)

const defaultHub = "wss://rm.sdevt.bond/ws"

type stdLogger struct{}

func (stdLogger) Printf(format string, a ...any) { fmt.Fprintf(os.Stderr, format+"\n", a...) }

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var err error
	switch cmd {
	case "hub":
		err = cmdHub(args)
	case "dl":
		err = cmdDL(args)
	case "ls":
		err = cmdLs(ctx, args)
	case "attach":
		err = cmdAttach(ctx, args)
	case "serve":
		err = cmdServe(ctx, args)
	case "exec":
		err = cmdExec(ctx, args)
	case "shot":
		err = cmdShot(ctx, args)
	case "put":
		err = cmdPut(ctx, args)
	case "get":
		err = cmdGet(ctx, args)
	case "doctor":
		err = cmdDoctor(ctx, args)
	case "token":
		var b [12]byte
		rand.Read(b[:])
		fmt.Println(hex.EncodeToString(b[:]))
	case "version", "-v", "--version":
		fmt.Println("oclink " + client.Version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "неизвестная команда %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "ошибка:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Print(`oclink — управление компьютерами OpenComputers через мост rm.

  oclink hub   --listen 127.0.0.1:7778 --state /var/lib/oclink     сервер rm (на VDS)
  oclink dl    --listen 127.0.0.1:7780 --dir /srv/oclink/dl        раздача файлов (dl)
  oclink ls    [--hub URL] <токен>                                 машины этого токена
  oclink attach [--hub URL] [--port N] [--no-endpoint] [--no-7779] [--api-token T]
               <токен> <uid> [<токен> <uid> ...]                    консоль + localhost:<порт> + 7779
  oclink serve [--hub URL] [--api-token T] <токен> <uid> [...]      то же без консоли
  oclink exec  [--hub URL] [--cwd DIR] [--timeout СЕК] <токен> <uid> -- <команда>
  oclink shot  [--hub URL] [-a] [-o файл.png] <токен> <uid>         снимок экрана
  oclink put   [--hub URL] <токен> <uid> <здесь> <там>
  oclink get   [--hub URL] <токен> <uid> <там> [здесь]
  oclink token                                                       случайный токен

hub по умолчанию ` + defaultHub + ` (или переменная OCLINK_HUB).
uid — 9 цифр, которые агент напечатал при установке на компьютере.
`)
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// newFS создаёт FlagSet с общим флагом --hub.
func newFS(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	hubURL := fs.String("hub", envOr("OCLINK_HUB", defaultHub), "адрес хаба (ws:// или wss://)")
	return fs, hubURL
}

func dial(ctx context.Context, url string) (*client.Link, error) {
	l, err := client.Dial(ctx, url, stdLogger{})
	if err != nil {
		return nil, fmt.Errorf("хаб %s: %w", url, err)
	}
	return l, nil
}

func cmdHub(args []string) error {
	fs := flag.NewFlagSet("hub", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:7778", "адрес")
	state := fs.String("state", "/var/lib/oclink", "каталог состояния")
	wait := fs.Duration("poll-wait", 25*time.Second, "сколько держать long-poll")
	if err := fs.Parse(args); err != nil {
		return err
	}
	h, err := hub.New(hub.Config{Listen: *listen, StateDir: *state, PollWait: *wait})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return h.Run(ctx)
}

func cmdDL(args []string) error {
	fs := flag.NewFlagSet("dl", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:7780", "адрес")
	dir := fs.String("dir", "/srv/oclink/dl", "каталог с файлами")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return hub.RunDL(hub.DLConfig{Listen: *listen, Dir: *dir})
}

type pair struct{ token, uid string }

func parsePairs(args []string) ([]pair, error) {
	if len(args) == 0 || len(args)%2 != 0 {
		return nil, errors.New("нужно указать пары <токен> <uid> (например: oclink attach test 123456789)")
	}
	var out []pair
	for i := 0; i < len(args); i += 2 {
		out = append(out, pair{args[i], args[i+1]})
	}
	return out, nil
}

func cmdLs(ctx context.Context, args []string) error {
	fs, hubURL := newFS("ls")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: oclink ls <токен>")
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	items, err := l.List(ctx, fs.Arg(0))
	if err != nil {
		return err
	}
	if len(items) == 0 {
		fmt.Println("машин с таким токеном ещё не регистрировалось")
		return nil
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Online != items[j].Online {
			return items[i].Online
		}
		return items[i].UID < items[j].UID
	})
	fmt.Printf("%-10s %-8s %-14s %-8s %s\n", "UID", "СТАТУС", "ОС", "ЭКРАН", "БЫЛ В СЕТИ")
	for _, it := range items {
		st, osName, scr := "offline", "-", "-"
		if it.Online {
			st = "online"
		}
		if it.Info != nil {
			if it.Info.OS != "" {
				osName = it.Info.OS
			}
			if it.Info.W > 0 {
				scr = fmt.Sprintf("%dx%d", it.Info.W, it.Info.H)
			}
		}
		fmt.Printf("%-10s %-8s %-14s %-8s %s\n", it.UID, st, osName, scr, ago(it.Seen))
	}
	return nil
}

func ago(unix int64) string {
	if unix == 0 {
		return "-"
	}
	d := time.Since(time.Unix(unix, 0))
	switch {
	case d < time.Minute:
		return "только что"
	case d < time.Hour:
		return fmt.Sprintf("%d мин назад", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d ч назад", int(d.Hours()))
	}
	return fmt.Sprintf("%d дн назад", int(d.Hours()/24))
}

type attachFlags struct {
	port       int
	noEndpoint bool
	noLocal    bool
	localAddr  string
	apiToken   string
	shotDir    string
}

func (a *attachFlags) flags(fs *flag.FlagSet) {
	fs.IntVar(&a.port, "port", 0, "фиксированный порт эндпоинта (0 — случайный)")
	fs.BoolVar(&a.noEndpoint, "no-endpoint", false, "не открывать localhost-эндпоинт")
	fs.BoolVar(&a.noLocal, "no-7779", false, "не участвовать в выборах на 7779")
	fs.StringVar(&a.localAddr, "local", "127.0.0.1:7779", "адрес локального REST/MCP сервера")
	fs.StringVar(&a.apiToken, "api-token", envOr("OCLINK_API_TOKEN", ""), "Bearer-токен для 7779 (пусто — без проверки)")
	fs.StringVar(&a.shotDir, "shot-dir", "", "куда складывать скриншоты")
}

func startLocal(ctx context.Context, l *client.Link, af *attachFlags) *client.Local {
	if af.noLocal {
		return nil
	}
	loc := client.NewLocal(l, af.localAddr, af.apiToken, stdLogger{})
	loc.Start(ctx)
	return loc
}

func cmdAttach(ctx context.Context, args []string) error {
	fs, hubURL := newFS("attach")
	var af attachFlags
	af.flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	pairs, err := parsePairs(fs.Args())
	if err != nil {
		return err
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	loc := startLocal(ctx, l, &af)
	var machines []*client.Machine
	for _, p := range pairs {
		m, err := l.Attach(ctx, p.token, p.uid)
		if err != nil {
			return fmt.Errorf("%s/%s: %w", p.token, p.uid, err)
		}
		machines = append(machines, m)
	}
	if len(machines) == 1 {
		return client.RunConsole(ctx, machines[0], client.ConsoleOptions{NoEndpoint: af.noEndpoint, Port: af.port, ShotDir: af.shotDir, Local: loc}, stdLogger{})
	}
	// Несколько машин: эндпоинты на каждую, без консоли (консоль — отдельным oclink attach на машину).
	for _, m := range machines {
		if af.noEndpoint {
			break
		}
		ep, err := client.ListenEndpoint(m, fmt.Sprintf("127.0.0.1:%d", af.port))
		if err != nil {
			return err
		}
		defer ep.Close()
		fmt.Printf("%s  →  %s\n", m.Label(), ep.Addr())
	}
	if loc != nil {
		fmt.Printf("REST/MCP: http://%s\n", loc.Addr())
	}
	<-ctx.Done()
	return nil
}

func cmdServe(ctx context.Context, args []string) error {
	fs, hubURL := newFS("serve")
	var af attachFlags
	af.flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	pairs, err := parsePairs(fs.Args())
	if err != nil {
		return err
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	loc := startLocal(ctx, l, &af)
	state := map[string]bool{}
	for _, p := range pairs {
		m, err := l.Attach(ctx, p.token, p.uid)
		if err != nil {
			return fmt.Errorf("%s/%s: %w", p.token, p.uid, err)
		}
		state[p.uid] = m.Online()
		fmt.Printf("%s  %s\n", m.Label(), online(state[p.uid]))
	}
	if loc != nil {
		fmt.Printf("REST/MCP: http://%s\n", loc.Addr())
	}
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			for _, m := range l.Machines() {
				if on := m.Online(); on != state[m.UID] {
					state[m.UID] = on
					fmt.Printf("%s  %s\n", m.Label(), online(on))
				}
			}
		}
	}
}

func online(v bool) string { return map[bool]string{true: "online", false: "offline"}[v] }

// commandAfter выделяет командную строку после "--" (или после позиционных аргументов),
// сохраняя исходные токены.
func commandAfter(raw []string, npos int) (rest []string, command string, ok bool) {
	for i, a := range raw {
		if a == "--" && i >= npos {
			return raw[:i], strings.Join(raw[i+1:], " "), len(raw) > i+1
		}
	}
	return raw, "", false
}

func cmdExec(ctx context.Context, args []string) error {
	fs, hubURL := newFS("exec")
	cwd := fs.String("cwd", "", "рабочий каталог")
	timeout := fs.Int("timeout", 0, "лимит, сек (0 — без лимита)")
	stdin := fs.Bool("stdin", false, "прочитать stdin и отдать команде")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if _, command, ok := commandAfter(args, 2); ok {
		if len(rest) < 2 {
			return errors.New("usage: oclink exec <токен> <uid> -- <команда>")
		}
		return runExec(ctx, *hubURL, rest[0], rest[1], command, *cwd, *timeout, *stdin)
	}
	return errors.New("usage: oclink exec <токен> <uid> -- <команда>")
}

func runExec(ctx context.Context, hubURL, token, uid, command, cwd string, timeout int, useStdin bool) error {
	l, err := dial(ctx, hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	m, err := l.Attach(ctx, token, uid)
	if err != nil {
		return err
	}
	o := &client.ExecOptions{Cwd: cwd}
	if timeout > 0 {
		o.Timeout = time.Duration(timeout) * time.Second
	}
	if useStdin {
		o.Stdin, _ = io.ReadAll(os.Stdin)
		o.StdinEOF = true
	}
	r, err := m.Exec(ctx, command, o)
	if err != nil {
		return err
	}
	os.Stdout.Write(r.Stdout)
	os.Stderr.Write(r.Stderr)
	os.Exit(r.Code)
	return nil
}

func cmdShot(ctx context.Context, args []string) error {
	fs, hubURL := newFS("shot")
	ansi := fs.Bool("a", false, "в консоль ANSI-цветами вместо PNG")
	out := fs.String("o", "", "файл PNG (по умолчанию shot-<uid>-<время>.png)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) != 2 {
		return errors.New("usage: oclink shot <токен> <uid>")
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	m, err := l.Attach(ctx, rest[0], rest[1])
	if err != nil {
		return err
	}
	s, err := m.Shot(ctx)
	if err != nil {
		return err
	}
	if *ansi {
		os.Stdout.WriteString(shot.ANSI(s))
		return nil
	}
	png, err := shot.PNG(s)
	if err != nil {
		return err
	}
	name := *out
	if name == "" {
		name = fmt.Sprintf("shot-%s-%s.png", rest[1], time.Now().Format("20060102-150405"))
	}
	if err := os.WriteFile(name, png, 0o644); err != nil {
		return err
	}
	fmt.Println(name)
	return nil
}

func cmdPut(ctx context.Context, args []string) error {
	fs, hubURL := newFS("put")
	appendMode := fs.Bool("append", false, "дописать в конец")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) != 4 {
		return errors.New("usage: oclink put <токен> <uid> <здесь> <там>")
	}
	f, err := os.Open(rest[2])
	if err != nil {
		return err
	}
	defer f.Close()
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	m, err := l.Attach(ctx, rest[0], rest[1])
	if err != nil {
		return err
	}
	n, err := m.WriteFrom(ctx, rest[3], f, *appendMode)
	if err != nil {
		return fmt.Errorf("%w (записано %d)", err, n)
	}
	fmt.Printf("%d байт → %s:%s\n", n, m.Label(), rest[3])
	return nil
}

func cmdGet(ctx context.Context, args []string) error {
	fs, hubURL := newFS("get")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) < 3 || len(rest) > 4 {
		return errors.New("usage: oclink get <токен> <uid> <там> [здесь]")
	}
	local := filepath.Base(rest[2])
	if len(rest) == 4 {
		local = rest[3]
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	m, err := l.Attach(ctx, rest[0], rest[1])
	if err != nil {
		return err
	}
	f, err := os.Create(local)
	if err != nil {
		return err
	}
	n, err := m.ReadTo(ctx, rest[2], f, 0)
	f.Close()
	if err != nil {
		return fmt.Errorf("%w (получено %d)", err, n)
	}
	fmt.Printf("%d байт → %s\n", n, local)
	return nil
}

// cmdDoctor — быстрый осмотр компьютера: связь, shell-статус агента, вывод, экран.
func cmdDoctor(ctx context.Context, args []string) error {
	fs, hubURL := newFS("doctor")
	out := fs.String("o", "", "куда сохранить скриншот (по умолчанию doctor-<uid>.png)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) != 2 {
		return errors.New("usage: oclink doctor <токен> <uid>")
	}
	l, err := dial(ctx, *hubURL)
	if err != nil {
		return err
	}
	defer l.Close()
	m, err := l.Attach(ctx, rest[0], rest[1])
	if err != nil {
		return err
	}
	fmt.Printf("машина:   %s\n", m.Label())
	fmt.Printf("онлайн:   %v\n", m.Online())
	if !m.Online() {
		fmt.Println("машина недоступна (выключена или сломана) — проверка не пройдёт до её включения")
		return nil
	}
	if info, err := m.FetchInfo(ctx); err == nil {
		fmt.Printf("ос:       %s, экран %dx%d, глубина %d\n", info.OS, info.W, info.H, info.Dep)
		fmt.Printf("память:   %d КБ свободно из %d КБ\n", info.Ram/1024, info.RamT/1024)
		for _, d := range info.Fs {
			fmt.Printf("диск:     %-10s %d КБ свободно из %d КБ\n", d.P, d.F/1024, d.T/1024)
		}
	}
	if t := time.Now(); true {
		if _, err := m.Ping(ctx); err == nil {
			fmt.Printf("ping:     %.0f ms\n", float64(time.Since(t).Microseconds())/1000)
		}
	}
	if r, err := m.Exec(ctx, "rc oclink status", nil); err == nil {
		fmt.Println("--- rc oclink status ---")
		os.Stdout.Write(r.Stdout)
		os.Stdout.Write(r.Stderr)
	}
	if s, err := m.Shot(ctx); err == nil {
		name := *out
		if name == "" {
			name = "doctor-" + rest[1] + ".png"
		}
		if png, err := shot.PNG(s); err == nil {
			if err := os.WriteFile(name, png, 0o644); err == nil {
				fmt.Printf("скриншот: %s\n", name)
			}
		}
		fmt.Println("--- экран ---")
		fmt.Println(shot.Text(s))
	}
	return nil
}
