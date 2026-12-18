package telemetry

import (
	"context"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Telemetry struct {
	meter metric.Meter

	TripsCreatedCounter   metric.Int64Counter
	TripsCompletedCounter metric.Int64Counter

	HTTPRequestDuration metric.Float64Histogram
	HTTPActiveRequests  metric.Int64UpDownCounter

	GRPCRequestDuration metric.Float64Histogram
	GRPCActiveRequests  metric.Int64UpDownCounter

	PositionsSavedCounter     metric.Int64Counter
	StaleChecksCounter        metric.Int64Counter
	StaleTripsRowsReadCounter metric.Int64Counter
	PositionRequestsCounter   metric.Int64Counter
	PositionRequestsDuration  metric.Float64Histogram
	PushRequestsCounter       metric.Int64Counter
	RPCClientDuration         metric.Float64Histogram

	EventsPublishedCounter   metric.Int64Counter
	MessagingPublishDuration metric.Float64Histogram
	CommandsConsumedCounter  metric.Int64Counter
	CommandsDLQCounter       metric.Int64Counter
}

func Init(ctx context.Context, serviceName string) (*Telemetry, func(context.Context) error, error) {
	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
		),
	)
	if err != nil {
		return nil, nil, err
	}

	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:22318"
	}

	protocol := strings.ToLower(os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL"))
	isInsecure := !strings.HasPrefix(endpoint, "https://")
	cleanEndpoint := strings.TrimPrefix(endpoint, "http://")
	cleanEndpoint = strings.TrimPrefix(cleanEndpoint, "https://")

	var (
		traceExporter  sdktrace.SpanExporter
		metricExporter sdkmetric.Exporter
	)

	if protocol == "grpc" {
		grpcOpts := []otlptracegrpc.Option{
			otlptracegrpc.WithEndpoint(cleanEndpoint),
		}
		if isInsecure {
			grpcOpts = append(grpcOpts,
				otlptracegrpc.WithInsecure(),
				otlptracegrpc.WithDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
			)
		}
		traceExporter, err = otlptracegrpc.New(ctx, grpcOpts...)
		if err != nil {
			return nil, nil, err
		}

		mGrpcOpts := []otlpmetricgrpc.Option{
			otlpmetricgrpc.WithEndpoint(cleanEndpoint),
		}
		if isInsecure {
			mGrpcOpts = append(mGrpcOpts, otlpmetricgrpc.WithInsecure())
		}
		metricExporter, err = otlpmetricgrpc.New(ctx, mGrpcOpts...)
		if err != nil {
			return nil, nil, err
		}
	} else {
		httpOpts := []otlptracehttp.Option{
			otlptracehttp.WithEndpoint(cleanEndpoint),
		}
		if isInsecure {
			httpOpts = append(httpOpts, otlptracehttp.WithInsecure())
		}
		traceExporter, err = otlptracehttp.New(ctx, httpOpts...)
		if err != nil {
			return nil, nil, err
		}

		mHttpOpts := []otlpmetrichttp.Option{
			otlpmetrichttp.WithEndpoint(cleanEndpoint),
		}
		if isInsecure {
			mHttpOpts = append(mHttpOpts, otlpmetrichttp.WithInsecure())
		}
		metricExporter, err = otlpmetrichttp.New(ctx, mHttpOpts...)
		if err != nil {
			return nil, nil, err
		}
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter, sdkmetric.WithInterval(1*time.Second))),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	meter := mp.Meter(serviceName)

	tripsCreated, _ := meter.Int64Counter("tripgo.trips.created",
		metric.WithDescription("Total number of trips created"),
		metric.WithUnit("{trips}"),
	)

	tripsCompleted, _ := meter.Int64Counter("tripgo.trips.completed",
		metric.WithDescription("Total number of trips completed"),
		metric.WithUnit("{trips}"),
	)

	httpDuration, _ := meter.Float64Histogram("http.server.request.duration",
		metric.WithDescription("Duration of HTTP requests in seconds"),
		metric.WithUnit("s"),
	)

	activeRequests, _ := meter.Int64UpDownCounter("http.server.active_requests",
		metric.WithDescription("Number of active HTTP requests"),
		metric.WithUnit("{requests}"),
	)

	positionsSaved, _ := meter.Int64Counter("tripgo.positions.saved",
		metric.WithDescription("Total number of positions saved"),
		metric.WithUnit("{positions}"),
	)

	staleChecks, _ := meter.Int64Counter("tripgo.stale_checks",
		metric.WithDescription("Result of stale trip checks"),
		metric.WithUnit("{checks}"),
	)

	rowsRead, _ := meter.Int64Counter("tripgo.stale_trips.rows_read",
		metric.WithDescription("Total number of stale trip rows read"),
		metric.WithUnit("{rows}"),
	)

	posRequests, _ := meter.Int64Counter("tripgo.position_requests",
		metric.WithDescription("Result of position requests"),
		metric.WithUnit("{requests}"),
	)

	posReqDuration, _ := meter.Float64Histogram("tripgo.position_requests.duration",
		metric.WithDescription("Duration of position requests in seconds"),
		metric.WithUnit("s"),
	)

	grpcDuration, _ := meter.Float64Histogram("grpc.server.request.duration",
		metric.WithDescription("Duration of gRPC requests in seconds"),
		metric.WithUnit("s"),
	)

	grpcActive, _ := meter.Int64UpDownCounter("grpc.server.active_requests",
		metric.WithDescription("Number of active gRPC requests"),
		metric.WithUnit("{requests}"),
	)

	pushRequests, _ := meter.Int64Counter("tripgo.push.requests",
		metric.WithDescription("Push gRPC gateway requests by status code"),
		metric.WithUnit("{requests}"),
	)

	rpcClientDuration, _ := meter.Float64Histogram("rpc.client.duration",
		metric.WithDescription("Duration of outgoing gRPC calls in seconds"),
		metric.WithUnit("s"),
	)

	eventsPublished, _ := meter.Int64Counter("tripgo.events.published",
		metric.WithDescription("Total number of published domain events"),
		metric.WithUnit("{events}"),
	)

	messagingPublishDuration, _ := meter.Float64Histogram("messaging.publish.duration",
		metric.WithDescription("Duration of message publishing to Kafka in seconds"),
		metric.WithUnit("s"),
	)

	commandsConsumed, _ := meter.Int64Counter("tripgo.commands.consumed",
		metric.WithDescription("Total number of consumed trip commands"),
		metric.WithUnit("{commands}"),
	)

	commandsDLQ, _ := meter.Int64Counter("tripgo.commands.dlq",
		metric.WithDescription("Total number of commands sent to DLQ"),
		metric.WithUnit("{messages}"),
	)

	shutdown := func(shutdownCtx context.Context) error {
		_ = tp.Shutdown(shutdownCtx)
		_ = mp.Shutdown(shutdownCtx)
		return nil
	}

	return &Telemetry{
		meter:                     meter,
		TripsCreatedCounter:       tripsCreated,
		TripsCompletedCounter:     tripsCompleted,
		HTTPRequestDuration:       httpDuration,
		HTTPActiveRequests:        activeRequests,
		GRPCRequestDuration:       grpcDuration,
		GRPCActiveRequests:        grpcActive,
		PositionsSavedCounter:     positionsSaved,
		StaleChecksCounter:        staleChecks,
		StaleTripsRowsReadCounter: rowsRead,
		PositionRequestsCounter:   posRequests,
		PositionRequestsDuration:  posReqDuration,
		PushRequestsCounter:       pushRequests,
		RPCClientDuration:         rpcClientDuration,
		EventsPublishedCounter:    eventsPublished,
		MessagingPublishDuration:  messagingPublishDuration,
		CommandsConsumedCounter:   commandsConsumed,
		CommandsDLQCounter:        commandsDLQ,
	}, shutdown, nil
}

func RegisterPositionPoolGauges(meter metric.Meter, queueSize, workersActive func() int64) (metric.Registration, error) {
	if meter == nil {
		return nil, nil
	}

	qGauge, err := meter.Int64ObservableGauge("tripgo.position_requests.queue.size",
		metric.WithDescription("Current number of tasks in the queue"),
		metric.WithUnit("{tasks}"),
	)
	if err != nil {
		return nil, err
	}

	wGauge, err := meter.Int64ObservableGauge("tripgo.position_requests.workers.active",
		metric.WithDescription("Current number of active workers"),
		metric.WithUnit("{workers}"),
	)
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if queueSize != nil {
			o.ObserveInt64(qGauge, queueSize())
		}
		if workersActive != nil {
			o.ObserveInt64(wGauge, workersActive())
		}
		return nil
	}, qGauge, wGauge)
}

func (t *Telemetry) RegisterPositionPoolMetrics(queueSize, workersActive func() int64) error {
	if t == nil || t.meter == nil {
		return nil
	}
	_, err := RegisterPositionPoolGauges(t.meter, queueSize, workersActive)
	return err
}

func RegisterConsumerLagGauge(meter metric.Meter, topic string, lagFn func() map[int32]int64) (metric.Registration, error) {
	if meter == nil {
		return nil, nil
	}

	lagGauge, err := meter.Int64ObservableGauge("tripgo.commands.consumer.lag",
		metric.WithDescription("Current consumer lag per partition"),
		metric.WithUnit("{messages}"),
	)
	if err != nil {
		return nil, err
	}

	return meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		if lagFn == nil {
			return nil
		}
		partitions := lagFn()
		if len(partitions) == 0 {
			o.ObserveInt64(lagGauge, 0, metric.WithAttributes(attribute.String("topic", topic)))
			return nil
		}
		for partition, lag := range partitions {
			o.ObserveInt64(lagGauge, lag, metric.WithAttributes(
				attribute.String("topic", topic),
				attribute.String("partition", strconv.FormatInt(int64(partition), 10)),
			))
		}
		return nil
	}, lagGauge)
}

func (t *Telemetry) RegisterConsumerLagMetrics(topic string, lagFn func() map[int32]int64) error {
	if t == nil || t.meter == nil {
		return nil
	}
	_, err := RegisterConsumerLagGauge(t.meter, topic, lagFn)
	return err
}
