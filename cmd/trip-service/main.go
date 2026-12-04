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
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	grpchealthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/nedarixxx/template/api"
	"github.com/nedarixxx/template/internal/config"
	"github.com/nedarixxx/template/internal/container"
	tripv1 "github.com/nedarixxx/template/internal/generated/trip/v1"
	grpcinterceptor "github.com/nedarixxx/template/internal/grpc/interceptor"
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

type consumerStopper interface {
	Stop(ctx context.Context)
}

type grpcStopper interface {
	GracefulStop()
	Stop()
}

type shutdownHooks struct {
	server      *http.Server
	reqCancel   context.CancelFunc
	grpcServer  grpcStopper
	closeHub    func()
	pool        positionsStopper
	consumer    consumerStopper
	closeDB     func()
	shutdownTel func(context.Context) error
	logger      *slog.Logger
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

func performShutdown(timeout time.Duration, h shutdownHooks) error {
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), timeout)
	defer shutdownCancel()

	drainCtx, drainCancel := context.WithTimeout(shutdownCtx, computeDrainTimeout(timeout))
	defer drainCancel()

	if h.closeHub != nil {
		h.closeHub()
	}

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		serverErr error
	)

	if h.server != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := h.server.Shutdown(drainCtx)
			if err != nil {
				if h.reqCancel != nil {
					h.reqCancel()
				}
				_ = h.server.Close()
			}
			mu.Lock()
			serverErr = err
			mu.Unlock()
		}()
	}

	if h.grpcServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !waitBounded(drainCtx, h.grpcServer.GracefulStop) {
				h.grpcServer.Stop()
			}
		}()
	}

	if h.pool != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.pool.StopScanner()
			h.pool.WaitWorkers(drainCtx)
		}()
	}

	if h.consumer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.consumer.Stop(drainCtx)
		}()
	}

	wg.Wait()

	if h.closeDB != nil && !waitBounded(shutdownCtx, h.closeDB) && h.logger != nil {
		h.logger.Warn("db pool close timed out during shutdown")
	}

	if h.shutdownTel != nil && !waitBounded(shutdownCtx, func() { _ = h.shutdownTel(shutdownCtx) }) && h.logger != nil {
		h.logger.Warn("telemetry shutdown timed out during shutdown")
	}

	return serverErr
}

func buildGRPCServer(c *container.Container, tel *telemetry.Telemetry, logger *slog.Logger) *grpc.Server {
	var (
		grpcActive   metric.Int64UpDownCounter
		grpcDuration metric.Float64Histogram
	)
	if tel != nil {
		grpcActive = tel.GRPCActiveRequests
		grpcDuration = tel.GRPCRequestDuration
	}

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			grpcinterceptor.RecoverUnary(logger),
			grpcinterceptor.TracingUnary("trip-service"),
			grpcinterceptor.LoggingUnary(logger),
			grpcinterceptor.MetricsUnary(grpcActive, grpcDuration),
		),
		grpc.ChainStreamInterceptor(
			grpcinterceptor.RecoverStream(logger),
			grpcinterceptor.TracingStream("trip-service"),
			grpcinterceptor.LoggingStream(logger),
			grpcinterceptor.MetricsStream(grpcActive, grpcDuration),
		),
	)

	tripv1.RegisterTripServiceServer(grpcServer, c.GRPCServer)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpchealthv1.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus("tripgo.trip.v1.TripService", grpchealthv1.HealthCheckResponse_SERVING)
	grpchealthv1.RegisterHealthServer(grpcServer, healthSrv)

	reflection.Register(grpcServer)
	return grpcServer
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
	if c.CommandsConsumer != nil {
		c.CommandsConsumer.Start(ctx)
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

	// 5. HTTP и gRPC серверы
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           r,
		BaseContext:       func(_ net.Listener) context.Context { return reqCtx },
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	grpcServer := buildGRPCServer(c, tel, logger)
	grpcLis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		_ = performShutdown(cfg.ShutdownTimeout, shutdownHooks{
			pool:        c.PositionsPool,
			consumer:    c.CommandsConsumer,
			closeDB:     c.Close,
			shutdownTel: shutdownTel,
			logger:      logger,
		})
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}

	var poolStopper positionsStopper
	if c.PositionsPool != nil {
		poolStopper = c.PositionsPool
	}
	var consumerStop consumerStopper
	if c.CommandsConsumer != nil {
		consumerStop = c.CommandsConsumer
	}
	var closeHub func()
	if c.PositionHub != nil {
		closeHub = c.PositionHub.CloseAll
	}

	hooks := shutdownHooks{
		server:      server,
		reqCancel:   reqCancel,
		grpcServer:  grpcServer,
		closeHub:    closeHub,
		pool:        poolStopper,
		consumer:    consumerStop,
		closeDB:     c.Close,
		shutdownTel: shutdownTel,
		logger:      logger,
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	serverExited := make(chan struct{})
	shutdownErr := make(chan error, 1)
	go func() {
		select {
		case <-sigCtx.Done():
			logger.Info("shutting down server...")
			shutdownErr <- performShutdown(cfg.ShutdownTimeout, hooks)
		case <-serverExited:
			shutdownErr <- nil
		}
	}()

	grpcServeErr := make(chan error, 1)
	go func() {
		logger.Info("grpc server is listening", slog.String("addr", cfg.GRPCAddr))
		if gErr := grpcServer.Serve(grpcLis); gErr != nil && !errors.Is(gErr, grpc.ErrServerStopped) {
			grpcServeErr <- gErr
			return
		}
		grpcServeErr <- nil
	}()

	logger.Info("server is listening", slog.String("addr", cfg.HTTPAddr))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		close(serverExited)
		if sdErr := <-shutdownErr; sdErr != nil {
			logger.Error("error during shutdown", slog.Any("error", sdErr))
		}
		_ = performShutdown(cfg.ShutdownTimeout, hooks)
		return fmt.Errorf("http server failed: %w", err)
	}

	if err := <-shutdownErr; err != nil {
		logger.Error("error during shutdown", slog.Any("error", err))
	}
	if err := <-grpcServeErr; err != nil {
		return fmt.Errorf("grpc server failed: %w", err)
	}

	logger.Info("server stopped successfully")
	return nil
}
