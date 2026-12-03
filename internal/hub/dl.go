package hub

import (
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DLConfig — параметры сервера раздачи (dl).
type DLConfig struct {
	Listen string // например 127.0.0.1:7780
	Dir    string // что раздавать
	Log    Logger
}

// RunDL раздаёт файлы из каталога. Ничего кроме статики не умеет.
func RunDL(cfg DLConfig) error {
	if cfg.Log == nil {
		cfg.Log = log.New(os.Stderr, "", log.LstdFlags)
	}
	root, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	fs := http.FileServerFS(os.DirFS(root))
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Файлы здесь обновляются — кэшировать их ни к чему.
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		if strings.HasSuffix(r.URL.Path, ".lua") {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		}
		fs.ServeHTTP(w, r)
	})
	srv := &http.Server{Addr: cfg.Listen, Handler: h, ReadHeaderTimeout: 15 * time.Second}
	cfg.Log.Printf("dl: serving %s on %s", root, cfg.Listen)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
