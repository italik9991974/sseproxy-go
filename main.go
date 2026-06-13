package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "sseproxy: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("sseproxy", flag.ContinueOnError)
	listen := fs.String("listen", ":8080", "address to listen on")
	upstream := fs.String("upstream", "", "upstream SSE endpoint")
	statsPath := fs.String("stats-path", "/stats", "path exposing the JSON snapshot")
	timeout := fs.Duration("timeout", 0, "upstream response timeout, 0 disables")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *upstream == "" {
		return errors.New("--upstream is required")
	}
	if *statsPath == "/" {
		return errors.New("--stats-path must not be the root path")
	}

	rec := NewRecorder()
	proxy := NewProxy(*upstream, rec, *timeout)

	mux := http.NewServeMux()
	mux.Handle("/", proxy)
	mux.HandleFunc(*statsPath, rec.Handler())

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("listening on %s, proxying %s", *listen, *upstream)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}
