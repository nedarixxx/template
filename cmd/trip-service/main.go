package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	chi "github.com/go-chi/chi/v5"
	"github.com/joho/godotenv"

	"github.com/nedarixxx/template/api"
	"github.com/nedarixxx/template/internal/config"
	"github.com/nedarixxx/template/internal/container"
	"github.com/nedarixxx/template/internal/http/domainerror"
	appmiddleware "github.com/nedarixxx/template/internal/http/middleware"
	"github.com/nedarixxx/template/internal/infra/telemetry"
)

func parseLogLevel(lvl string) slog.Level {
	switch strings.ToLower(lvl) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatalf("server terminated with error: %v", err)
	}
}

type positionsStopper interface {
	StopScanner()
	WaitWorkers(ctx context.Context)
}

func computeDrainTimeout(total time.Duration) time.Duration {
	if total <= 0 {
		return 0
	}
	reserve := total / 3
	if reserve > 500*time.Millisecond {
		reserve = 500 * time.Millisecond
	}
	drain := total - reserve
	if drain <= 0 {
		return total
	}
	return drain
}

func waitBounded(ctx context.Context, fn func()) bool {
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

func performShutdown(
	timeout time.Duration,
	server *http.Server,
	reqCancel context.CancelFunc,
	pool positionsStopper,
	closeDB func(),
	shutdownTel func(context.Context) error,
	logger *slog.Logger,
) error {
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), timeout)
	defer shutdownCancel()

	drainCtx, drainCancel := context.WithTimeout(shutdownCtx, computeDrainTimeout(timeout))
	defer drainCancel()

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		serverErr error
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		err := server.Shutdown(drainCtx)
		if err != nil {
			reqCancel()
			_ = server.Close()
		}
		mu.Lock()
		serverErr = err
		mu.Unlock()
	}()

	if pool != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pool.StopScanner()
			pool.WaitWorkers(drainCtx)
		}()
	}

	wg.Wait()

	if closeDB != nil && !waitBounded(shutdownCtx, closeDB) && logger != nil {
		logger.Warn("db pool close timed out during shutdown")
	}

	if shutdownTel != nil && !waitBounded(shutdownCtx, func() { _ = shutdownTel(shutdownCtx) }) && logger != nil {
		logger.Warn("telemetry shutdown timed out during shutdown")
	}

	return serverErr
}

func run() error {
	_ = godotenv.Load()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// 1. Инициализация структурированного логгера
	logLevel := parseLogLevel(cfg.LogLevel)
	logger := telemetry.NewLogger(os.Stdout, logLevel, "trip-service")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 2. Инициализация
	tel, shutdownTel, err := telemetry.Init(ctx, "trip-service")
	if err != nil {
		logger.Error("failed to init telemetry", slog.Any("error", err))
	}

	// 3. контейнер
	c, err := container.New(ctx, cfg, tel, logger)
	if err != nil {
		if shutdownTel != nil {
			_ = waitBounded(ctx, func() {
				shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
				defer shutdownCancel()
				_ = shutdownTel(shutdownCtx)
			})
		}
		return fmt.Errorf("init container: %w", err)
	}

	if c.PositionsPool != nil {
		c.PositionsPool.Start(ctx)
	}

	// 4. Роутер и цепочка middleware
	r := chi.NewRouter()
	r.Use(appmiddleware.Recover(logger))
	r.Use(appmiddleware.Tracing("trip-service"))
	r.Use(appmiddleware.Logging(logger))
	if tel != nil {
		r.Use(appmiddleware.Metrics(tel.HTTPActiveRequests, tel.HTTPRequestDuration))
	}

	api.HandlerWithOptions(c.Server, api.ChiServerOptions{
		BaseRouter: r,
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			domainerror.Write(w, r, domainerror.ErrInvalidRequest)
		},
	})

	reqCtx, reqCancel := context.WithCancel(context.Background())
	defer reqCancel()

	// 5. HTTP сервер
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           r,
		BaseContext:       func(_ net.Listener) context.Context { return reqCtx },
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var poolStopper positionsStopper
	if c.PositionsPool != nil {
		poolStopper = c.PositionsPool
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	serverExited := make(chan struct{})
	shutdownErr := make(chan error, 1)
	go func() {
		select {
		case <-sigCtx.Done():
			logger.Info("shutting down server...")
			shutdownErr <- performShutdown(
				cfg.ShutdownTimeout,
				server,
				reqCancel,
				poolStopper,
				c.Close,
				shutdownTel,
				logger,
			)
		case <-serverExited:
			shutdownErr <- nil
		}
	}()

	logger.Info("server is listening", slog.String("addr", cfg.HTTPAddr))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		close(serverExited)
		if sdErr := <-shutdownErr; sdErr != nil {
			logger.Error("error during shutdown", slog.Any("error", sdErr))
		}
		_ = performShutdown(cfg.ShutdownTimeout, server, reqCancel, poolStopper, c.Close, shutdownTel, logger)
		return fmt.Errorf("http server failed: %w", err)
	}

	if err := <-shutdownErr; err != nil {
		logger.Error("error during shutdown", slog.Any("error", err))
	}

	logger.Info("server stopped successfully")
	return nil
}
