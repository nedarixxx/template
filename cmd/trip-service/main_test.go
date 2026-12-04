package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubPoolStopper struct{}

func (s *stubPoolStopper) StopScanner() {}

func (s *stubPoolStopper) WaitWorkers(_ context.Context) {}

func TestPerformShutdown_CancelsBlockedHandlerWithinTimeout(t *testing.T) {
	reqCtx, reqCancel := context.WithCancel(context.Background())
	defer reqCancel()

	handlerStarted := make(chan struct{})
	handlerDone := make(chan struct{})
	var connHeld sync.WaitGroup
	connHeld.Add(1)

	var handlerSawCancel atomic.Bool

	mux := http.NewServeMux()
	mux.HandleFunc("/blocked", func(w http.ResponseWriter, r *http.Request) {
		defer connHeld.Done()
		defer close(handlerDone)
		close(handlerStarted)
		<-r.Context().Done()
		handlerSawCancel.Store(true)
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	server := &http.Server{
		Handler:           mux,
		BaseContext:       func(_ net.Listener) context.Context { return reqCtx },
		ReadHeaderTimeout: time.Second,
	}

	go func() {
		_ = server.Serve(ln)
	}()

	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		resp, reqErr := http.Get("http://" + ln.Addr().String() + "/blocked")
		if reqErr == nil {
			_ = resp.Body.Close()
		}
	}()

	<-handlerStarted

	var dbClosed atomic.Bool
	closeDB := func() {
		connHeld.Wait()
		dbClosed.Store(true)
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	timeout := 250 * time.Millisecond

	start := time.Now()
	_ = performShutdown(timeout, shutdownHooks{
		server:    server,
		reqCancel: reqCancel,
		pool:      &stubPoolStopper{},
		closeDB:   closeDB,
		logger:    logger,
	})
	elapsed := time.Since(start)

	<-handlerDone
	<-clientDone

	if !handlerSawCancel.Load() {
		t.Fatalf("expected blocked handler context to be cancelled on shutdown timeout")
	}
	if !dbClosed.Load() {
		t.Fatalf("expected closeDB to finish after handler released connection")
	}
	if elapsed > timeout+100*time.Millisecond {
		t.Fatalf("expected shutdown within ~%v, took %v", timeout, elapsed)
	}
}

func TestPerformShutdown_BoundsHungCloseDBAndTelemetry(t *testing.T) {
	reqCtx, reqCancel := context.WithCancel(context.Background())
	defer reqCancel()

	server := &http.Server{
		Handler:           http.NewServeMux(),
		BaseContext:       func(_ net.Listener) context.Context { return reqCtx },
		ReadHeaderTimeout: time.Second,
	}

	releaseHang := make(chan struct{})
	defer close(releaseHang)

	closeDB := func() {
		<-releaseHang
	}
	shutdownTel := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	timeout := 200 * time.Millisecond

	start := time.Now()
	_ = performShutdown(timeout, shutdownHooks{
		server:      server,
		reqCancel:   reqCancel,
		pool:        &stubPoolStopper{},
		closeDB:     closeDB,
		shutdownTel: shutdownTel,
		logger:      logger,
	})
	elapsed := time.Since(start)

	if elapsed > timeout+100*time.Millisecond {
		t.Fatalf("expected shutdown to be bounded by %v, took %v", timeout, elapsed)
	}
}
