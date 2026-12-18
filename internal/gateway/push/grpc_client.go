package push

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/nedarixxx/template/internal/generated/push/v1"
)

type GRPCOption func(*GRPCClient)

func WithGRPCLogger(logger *slog.Logger) GRPCOption {
	return func(c *GRPCClient) {
		c.logger = logger
	}
}

func WithGRPCRequestsCounter(counter metric.Int64Counter) GRPCOption {
	return func(c *GRPCClient) {
		c.requestsCounter = counter
	}
}

func WithGRPCDurationHistogram(hist metric.Float64Histogram) GRPCOption {
	return func(c *GRPCClient) {
		c.durationHistogram = hist
	}
}

type GRPCClient struct {
	conn              *grpc.ClientConn
	client            pushv1.PushServiceClient
	timeout           time.Duration
	tracer            trace.Tracer
	logger            *slog.Logger
	requestsCounter   metric.Int64Counter
	durationHistogram metric.Float64Histogram
}

func NewGRPCClient(target string, timeout time.Duration, opts ...GRPCOption) (*GRPCClient, error) {
	if timeout <= 0 {
		timeout = time.Second
	}

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}

	c := &GRPCClient{
		conn:    conn,
		client:  pushv1.NewPushServiceClient(conn),
		timeout: timeout,
		tracer:  otel.GetTracerProvider().Tracer("push-gateway-grpc"),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

func NewGRPCClientWithConn(conn *grpc.ClientConn, timeout time.Duration, opts ...GRPCOption) *GRPCClient {
	if timeout <= 0 {
		timeout = time.Second
	}
	c := &GRPCClient{
		conn:    conn,
		client:  pushv1.NewPushServiceClient(conn),
		timeout: timeout,
		tracer:  otel.GetTracerProvider().Tracer("push-gateway-grpc"),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *GRPCClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *GRPCClient) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, span := c.tracer.Start(ctx, "gRPC tripgo.push.v1.PushService/SendPush",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", "tripgo.push.v1.PushService"),
			attribute.String("rpc.method", "SendPush"),
		),
	)
	defer span.End()

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	md := metadata.MD{}
	otel.GetTextMapPropagator().Inject(callCtx, mdCarrier(md))
	callCtx = metadata.NewOutgoingContext(callCtx, md)

	req := &pushv1.SendPushRequest{
		RequestId:   uuid.New().String(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	}

	start := time.Now()
	_, err := c.client.SendPush(callCtx, req)
	durationSec := time.Since(start).Seconds()
	grpcCode := codes.OK
	if err != nil {
		grpcCode = status.Code(err)
	}

	span.SetAttributes(attribute.String("rpc.grpc.status_code", grpcCode.String()))

	if c.durationHistogram != nil {
		c.durationHistogram.Record(ctx, durationSec, metric.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", "tripgo.push.v1.PushService"),
			attribute.String("rpc.method", "SendPush"),
			attribute.String("rpc.grpc.status_code", grpcCode.String()),
		))
	}

	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())

		if c.requestsCounter != nil {
			c.requestsCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("result", "error"),
				attribute.String("grpc_code", grpcCode.String()),
			))
		}
		if c.logger != nil {
			c.logger.ErrorContext(ctx, "push grpc request failed",
				slog.String("trip_id", tripID.String()),
				slog.String("driver_id", driverID.String()),
				slog.String("grpc_code", grpcCode.String()),
				slog.Any("error", err),
			)
		}
		return fmt.Errorf("push grpc error (%s): %w", grpcCode.String(), err)
	}

	if c.requestsCounter != nil {
		c.requestsCounter.Add(ctx, 1, metric.WithAttributes(
			attribute.String("result", "success"),
			attribute.String("grpc_code", codes.OK.String()),
		))
	}

	return nil
}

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
