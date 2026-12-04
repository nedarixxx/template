package interceptor_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/nedarixxx/template/internal/grpc/interceptor"
)

const testGetTripMethod = "/tripgo.trip.v1.TripService/GetTrip"

func TestRecoverUnary(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))

	ic := interceptor.RecoverUnary(logger)
	_, err := ic(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: testGetTripMethod},
		func(context.Context, any) (any, error) {
			panic("boom")
		},
	)

	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal on panic, got %s", status.Code(err))
	}
	if !strings.Contains(buf.String(), "grpc panic recovered") {
		t.Fatalf("expected panic log, got %s", buf.String())
	}
}

func TestTracingUnary_ExtractsW3CTraceContext(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	parentCtx, parentSpan := tp.Tracer("caller").Start(context.Background(), "outgoing")
	wantTraceID := parentSpan.SpanContext().TraceID()
	parentSpan.End()

	md := metadata.MD{}
	otel.GetTextMapPropagator().Inject(parentCtx, propagation.HeaderCarrier(md))
	inCtx := metadata.NewIncomingContext(context.Background(), md)

	var gotTraceID trace.TraceID
	ic := interceptor.TracingUnary("trip-service")
	_, err := ic(
		inCtx,
		nil,
		&grpc.UnaryServerInfo{FullMethod: testGetTripMethod},
		func(ctx context.Context, _ any) (any, error) {
			gotTraceID = trace.SpanFromContext(ctx).SpanContext().TraceID()
			return "ok", nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if gotTraceID != wantTraceID {
		t.Fatalf("expected propagated trace_id %s, got %s", wantTraceID, gotTraceID)
	}
}

func TestMetricsUnary_RecordsDurationAndActive(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	meter := mp.Meter("test")
	active, _ := meter.Int64UpDownCounter("grpc.server.active_requests")
	dur, _ := meter.Float64Histogram("grpc.server.request.duration")

	ic := interceptor.MetricsUnary(active, dur)
	_, err := ic(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: testGetTripMethod},
		func(context.Context, any) (any, error) {
			return "ok", nil
		},
	)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}

	var sawDuration bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "grpc.server.request.duration" {
				sawDuration = true
			}
		}
	}
	if !sawDuration {
		t.Fatalf("expected grpc.server.request.duration metric")
	}
}
