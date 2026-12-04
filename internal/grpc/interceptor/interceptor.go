package interceptor

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type mdCarrier metadata.MD

func (m mdCarrier) Get(key string) string {
	vals := metadata.MD(m).Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (m mdCarrier) Set(key, val string) {
	metadata.MD(m).Set(key, val)
}

func (m mdCarrier) Keys() []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func splitMethod(fullMethod string) (string, string) {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	parts := strings.SplitN(trimmed, "/", 2)
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return "", trimmed
}

func isServerErrorCode(code codes.Code) bool {
	return code == codes.Internal || code == codes.Unknown || code == codes.Unavailable || code == codes.DataLoss
}

func RecoverUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			if rec := recover(); rec != nil {
				if logger != nil {
					logger.ErrorContext(ctx, "grpc panic recovered",
						slog.String("method", info.FullMethod),
						slog.Any("error", rec),
						slog.String("stack", string(debug.Stack())),
					)
				}
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}

func RecoverStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) (err error) {
		defer func() {
			if rec := recover(); rec != nil {
				if logger != nil {
					logger.ErrorContext(ss.Context(), "grpc stream panic recovered",
						slog.String("method", info.FullMethod),
						slog.Any("error", rec),
						slog.String("stack", string(debug.Stack())),
					)
				}
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(srv, ss)
	}
}

func TracingUnary(serviceName string) grpc.UnaryServerInterceptor {
	tracer := otel.GetTracerProvider().Tracer(serviceName)

	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		extractedCtx := otel.GetTextMapPropagator().Extract(ctx, mdCarrier(md))

		svc, method := splitMethod(info.FullMethod)
		spanCtx, span := tracer.Start(extractedCtx, strings.TrimPrefix(info.FullMethod, "/"),
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", svc),
				attribute.String("rpc.method", method),
			),
		)
		defer span.End()

		resp, err := handler(spanCtx, req)
		code := status.Code(err)
		span.SetAttributes(attribute.String("rpc.grpc.status_code", code.String()))
		if isServerErrorCode(code) && err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, err.Error())
		}
		return resp, err
	}
}

type tracedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *tracedServerStream) Context() context.Context {
	return s.ctx
}

func TracingStream(serviceName string) grpc.StreamServerInterceptor {
	tracer := otel.GetTracerProvider().Tracer(serviceName)

	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx := ss.Context()
		md, _ := metadata.FromIncomingContext(ctx)
		extractedCtx := otel.GetTextMapPropagator().Extract(ctx, mdCarrier(md))

		svc, method := splitMethod(info.FullMethod)
		spanCtx, span := tracer.Start(extractedCtx, strings.TrimPrefix(info.FullMethod, "/"),
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", svc),
				attribute.String("rpc.method", method),
			),
		)
		defer span.End()

		err := handler(srv, &tracedServerStream{ServerStream: ss, ctx: spanCtx})
		code := status.Code(err)
		span.SetAttributes(attribute.String("rpc.grpc.status_code", code.String()))
		if isServerErrorCode(code) && err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, err.Error())
		}
		return err
	}
}

func LoggingUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logCall(ctx, logger, info.FullMethod, time.Since(start), err)
		return resp, err
	}
}

func LoggingStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		start := time.Now()
		err := handler(srv, ss)
		logCall(ss.Context(), logger, info.FullMethod, time.Since(start), err)
		return err
	}
}

func logCall(ctx context.Context, logger *slog.Logger, fullMethod string, duration time.Duration, err error) {
	if logger == nil {
		return
	}
	code := status.Code(err)
	level := slog.LevelInfo
	if isServerErrorCode(code) {
		level = slog.LevelError
	}
	logger.Log(ctx, level, "grpc request handled",
		slog.String("method", fullMethod),
		slog.String("code", code.String()),
		slog.Int64("duration_ms", duration.Milliseconds()),
	)
}

func MetricsUnary(activeRequests metric.Int64UpDownCounter, requestDuration metric.Float64Histogram) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		baseAttrs := []attribute.KeyValue{
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", info.FullMethod),
		}
		if activeRequests != nil {
			activeRequests.Add(ctx, 1, metric.WithAttributes(baseAttrs...))
			defer activeRequests.Add(ctx, -1, metric.WithAttributes(baseAttrs...))
		}

		start := time.Now()
		resp, err := handler(ctx, req)
		recordMetrics(ctx, requestDuration, info.FullMethod, time.Since(start), err)
		return resp, err
	}
}

func MetricsStream(activeRequests metric.Int64UpDownCounter, requestDuration metric.Float64Histogram) grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx := ss.Context()
		baseAttrs := []attribute.KeyValue{
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", info.FullMethod),
		}
		if activeRequests != nil {
			activeRequests.Add(ctx, 1, metric.WithAttributes(baseAttrs...))
			defer activeRequests.Add(ctx, -1, metric.WithAttributes(baseAttrs...))
		}

		start := time.Now()
		err := handler(srv, ss)
		recordMetrics(ctx, requestDuration, info.FullMethod, time.Since(start), err)
		return err
	}
}

func recordMetrics(ctx context.Context, hist metric.Float64Histogram, fullMethod string, duration time.Duration, err error) {
	if hist == nil {
		return
	}
	code := status.Code(err)
	hist.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.method", fullMethod),
		attribute.String("rpc.grpc.status_code", code.String()),
	))
}
