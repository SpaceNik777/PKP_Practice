package lifecycle

import (
	"context"
	"errors"
	"net/http"
	"time"

	"example.com/orderflow/internal/httpkit"
)

func Serve(ctx context.Context, h http.Handler, worker func(context.Context)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		httpkit.JSON(w, 200, map[string]string{"status": "alive"})
	})
	mux.Handle("/", h)
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan struct{})
	go func() { defer close(done); worker(ctx) }()
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	var result error
	select {
	case <-ctx.Done():
	case result = <-errs:
	}
	cancel()
	stop, finish := context.WithTimeout(context.Background(), 8*time.Second)
	defer finish()
	if err := srv.Shutdown(stop); err != nil {
		_ = srv.Close()
		result = errors.Join(result, err)
	}
	select {
	case <-done:
	case <-stop.Done():
		result = errors.Join(result, errors.New("worker shutdown timeout"))
	}
	if errors.Is(result, http.ErrServerClosed) {
		return nil
	}
	return result
}
