package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"oclink/internal/proto"
)

const (
	chunkRaw    = 8 * 1024 // кусок файла, байт
	maxFileSize = 64 << 20
)

// ExecResult — итог выполненной команды.
type ExecResult struct {
	Code   int
	Stdout []byte
	Stderr []byte
}

// ExecOptions — параметры Exec.
type ExecOptions struct {
	Cwd      string
	Timeout  time.Duration // лимит на стороне агента; 0 — без лимита
	Stdin    []byte        // подать в stdin и закрыть его
	StdinEOF bool          // закрыть stdin даже без данных
	OnOut    func(stream string, data []byte)
}

// Exec выполняет командную строку через shell OpenComputers и ждёт завершения.
func (m *Machine) Exec(ctx context.Context, command string, o *ExecOptions) (*ExecResult, error) {
	if o == nil {
		o = &ExecOptions{}
	}
	a := &proto.A{C: command, D: o.Cwd}
	if o.Timeout > 0 {
		a.TO = o.Timeout.Seconds()
	}
	stdin, eof := o.Stdin, o.StdinEOF
	onStart := func(c *Call) {
		for off := 0; off < len(stdin); off += chunkRaw {
			end := off + chunkRaw
			if end > len(stdin) {
				end = len(stdin)
			}
			if err := m.sendRaw(c.ID, proto.MIn, &proto.A{D: b64(stdin[off:end])}); err != nil {
				return
			}
		}
		// stdin всегда закрываем: иначе команды, читающие ввод (lua, edit, read),
		// висят до таймаута
		_ = eof
		m.sendRaw(c.ID, proto.MIn, &proto.A{E: true})
	}
	wait := 24 * time.Hour
	if o.Timeout > 0 {
		wait = o.Timeout + 2*time.Minute
	}
	c, err := m.Call(ctx, proto.MExec, a, &CallOpts{Timeout: wait, OnOut: o.OnOut, OnStart: onStart})
	if err != nil {
		// После старта (агент упал, таймаут): уже показанный через OnOut вывод остался у вызывающего.
		return nil, err
	}
	var r proto.ResExec
	if err := c.Decode(&r); err != nil {
		return nil, fmt.Errorf("bad exec reply: %w", err)
	}
	return &ExecResult{Code: r.C, Stdout: c.Stdout(), Stderr: c.Stderr()}, nil
}

// Ping проверяет связь с агентом; возвращает uptime компьютера.
func (m *Machine) Ping(ctx context.Context) (float64, error) {
	c, err := m.Call(ctx, proto.MPing, nil, &CallOpts{Timeout: 20 * time.Second})
	if err != nil {
		return 0, err
	}
	var r proto.ResPing
	if err := c.Decode(&r); err != nil {
		return 0, err
	}
	return r.U, nil
}

// FetchInfo запрашивает у агента сведения о компьютере.
func (m *Machine) FetchInfo(ctx context.Context) (*proto.Info, error) {
	c, err := m.Call(ctx, proto.MInfo, nil, &CallOpts{Timeout: 30 * time.Second})
	if err != nil {
		return nil, err
	}
	var r proto.Info
	if err := c.Decode(&r); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.info = &r
	m.mu.Unlock()
	m.kick()
	return &r, nil
}

// Shot делает снимок экрана OpenComputers.
func (m *Machine) Shot(ctx context.Context) (*proto.Shot, error) {
	c, err := m.Call(ctx, proto.MShot, nil, &CallOpts{Timeout: 60 * time.Second})
	if err != nil {
		return nil, err
	}
	var s proto.Shot
	if err := c.Decode(&s); err != nil {
		return nil, fmt.Errorf("bad shot reply: %w", err)
	}
	return &s, nil
}

// Ls возвращает содержимое каталога.
func (m *Machine) Ls(ctx context.Context, path string) ([]proto.Entry, error) {
	c, err := m.Call(ctx, proto.MLs, &proto.A{P: path}, nil)
	if err != nil {
		return nil, err
	}
	var r proto.ResLs
	if err := c.Decode(&r); err != nil {
		return nil, err
	}
	return r.E, nil
}

// Stat возвращает тип ("f" | "d") и размер.
func (m *Machine) Stat(ctx context.Context, path string) (string, int64, error) {
	c, err := m.Call(ctx, proto.MStat, &proto.A{P: path}, nil)
	if err != nil {
		return "", 0, err
	}
	var r proto.ResStat
	if err := c.Decode(&r); err != nil {
		return "", 0, err
	}
	return r.K, r.N, nil
}

// Rm удаляет файл или пустой каталог.
func (m *Machine) Rm(ctx context.Context, path string) error {
	_, err := m.Call(ctx, proto.MRm, &proto.A{P: path}, nil)
	return err
}

// Mv переименовывает/перемещает.
func (m *Machine) Mv(ctx context.Context, from, to string) error {
	_, err := m.Call(ctx, proto.MMv, &proto.A{P: from, B: to}, nil)
	return err
}

// Mkdir создаёт каталог (со всеми родителями).
func (m *Machine) Mkdir(ctx context.Context, path string) error {
	_, err := m.Call(ctx, proto.MMkdir, &proto.A{P: path}, nil)
	return err
}

// ReadTo читает файл на компьютере и пишет его в w. Возвращает размер файла.
func (m *Machine) ReadTo(ctx context.Context, path string, w io.Writer, max int64) (int64, error) {
	if max <= 0 || max > maxFileSize {
		max = maxFileSize
	}
	c, err := m.Call(ctx, proto.MRead, &proto.A{P: path, N: max}, &CallOpts{Timeout: 30 * time.Minute, Chunks: w})
	if err != nil {
		return 0, err
	}
	var r proto.ResBytes
	if err := c.Decode(&r); err != nil {
		return 0, err
	}
	return r.N, nil
}

type memBuffer struct{ b []byte }

func (f *memBuffer) Write(p []byte) (int, error) { f.b = append(f.b, p...); return len(p), nil }

// ReadFile читает файл целиком в память.
func (m *Machine) ReadFile(ctx context.Context, path string) ([]byte, error) {
	var buf memBuffer
	_, err := m.ReadTo(ctx, path, &buf, 0)
	return buf.b, err
}

// WriteFrom пишет данные r в файл на компьютере. Возвращает число записанных байт.
func (m *Machine) WriteFrom(ctx context.Context, path string, r io.Reader, appendMode bool) (int64, error) {
	mode := "w"
	if appendMode {
		mode = "a"
	}
	c, err := m.Call(ctx, proto.MWOpen, &proto.A{P: path, MD: mode}, nil)
	if err != nil {
		return 0, err
	}
	var h proto.ResHandle
	if err := c.Decode(&h); err != nil {
		return 0, err
	}
	buf := make([]byte, chunkRaw)
	total := int64(0)
	var werr error
	for {
		// Набираем кусок целиком, чтобы не слать по байту.
		n, rerr := readFull(r, buf)
		if n > 0 {
			if serr := m.sendRaw("", proto.MWChunk, &proto.A{H: h.H, D: b64(buf[:n])}); serr != nil {
				werr = serr
				break
			}
			total += int64(n)
			if total > maxFileSize {
				werr = fmt.Errorf("file too large (max %d bytes)", int64(maxFileSize))
				break
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			werr = rerr
			break
		}
	}
	closeErr := m.closeWrite(ctx, h.H, total)
	if werr != nil {
		return total, werr
	}
	return total, closeErr
}

// readFull наполняет buf полностью либо до EOF/ошибки.
func readFull(r io.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		k, err := r.Read(buf[n:])
		n += k
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (m *Machine) closeWrite(ctx context.Context, h int, total int64) error {
	cc, cerr := m.Call(ctx, proto.MWClose, &proto.A{H: h}, &CallOpts{Timeout: 10 * time.Minute})
	if cerr != nil {
		return cerr
	}
	var r proto.ResBytes
	if e := cc.Decode(&r); e != nil {
		return e
	}
	if r.N < total {
		return fmt.Errorf("агент записал %d из %d байт", r.N, total)
	}
	return nil
}

// WriteFile пишет байты в файл на компьютере.
func (m *Machine) WriteFile(ctx context.Context, path string, data []byte, appendMode bool) (int64, error) {
	return m.WriteFrom(ctx, path, bytes.NewReader(data), appendMode)
}

// Type вводит текст в клавиатуру игрового терминала (как будто игрок напечатал).
func (m *Machine) Type(ctx context.Context, text string) error {
	_, err := m.Call(ctx, proto.MType, &proto.A{X: text}, nil)
	return err
}

// Lua выполняет Lua-код на компьютере и возвращает значения.
func (m *Machine) Lua(ctx context.Context, code string) ([]json.RawMessage, error) {
	c, err := m.Call(ctx, proto.MLua, &proto.A{S: code}, &CallOpts{Timeout: 10 * time.Minute})
	if err != nil {
		return nil, err
	}
	var r proto.ResLua
	if err := c.Decode(&r); err != nil {
		return nil, err
	}
	return r.V, nil
}

// gone — агент пропал в процессе (ребут/стоп): это не ошибка для Reboot/Stop.
func gone(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrOffline) || errors.Is(err, ErrLinkDown) || errors.Is(err, ErrClosed) {
		return true
	}
	return strings.Contains(err.Error(), "связь с хабом потеряна")
}

// Reboot перезагружает компьютер.
func (m *Machine) Reboot(ctx context.Context) error {
	err := m.simple(ctx, proto.MReboot, 15*time.Second)
	if gone(err) {
		return nil
	}
	return err
}

// Stop останавливает агента (до следующей загрузки компьютера).
func (m *Machine) Stop(ctx context.Context) error {
	err := m.simple(ctx, proto.MStop, 15*time.Second)
	if gone(err) {
		return nil
	}
	return err
}

// Upgrade перечитывает файл агента на компьютере (после замены его на dl).
func (m *Machine) Upgrade(ctx context.Context) error {
	err := m.simple(ctx, proto.MUpgrade, 60*time.Second)
	if gone(err) {
		return nil
	}
	return err
}

func (m *Machine) simple(ctx context.Context, method string, t time.Duration) error {
	_, err := m.Call(ctx, method, nil, &CallOpts{Timeout: t})
	return err
}
