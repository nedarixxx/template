package kafka_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/nedarixxx/template/internal/infra/kafka"
	"github.com/nedarixxx/template/internal/model"
)

type stubWriter struct {
	records []*kgo.Record
	err     error
}

func (s *stubWriter) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	s.records = append(s.records, rs...)
	results := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		results = append(results, kgo.ProduceResult{Record: r, Err: s.err})
	}
	return results
}

func TestTripEventProducer_PublishTripCompleted(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	counter, _ := mp.Meter("test").Int64Counter("tripgo.events.published")

	writer := &stubWriter{}
	prod := kafka.NewTripEventProducerWithWriter(
		writer,
		"trip.events.v1",
		kafka.WithEventsPublishedCounter(counter),
	)

	now := time.Now().UTC().Truncate(time.Second)
	finished := now.Add(12 * time.Minute)
	trip := model.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1450,
		Status:     model.StatusCompleted,
		StartedAt:  now,
		FinishedAt: &finished,
	}

	parentCtx, parentSpan := tp.Tracer("test").Start(context.Background(), "http")
	wantTraceID := parentSpan.SpanContext().TraceID().String()
	defer parentSpan.End()

	if err := prod.PublishTripCompleted(parentCtx, trip); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(writer.records) != 1 {
		t.Fatalf("expected 1 produced record, got %d", len(writer.records))
	}
	rec := writer.records[0]

	if rec.Topic != "trip.events.v1" {
		t.Fatalf("expected topic trip.events.v1, got %s", rec.Topic)
	}
	if string(rec.Key) != trip.ID.String() {
		t.Fatalf("expected key %s, got %s", trip.ID.String(), string(rec.Key))
	}

	var event kafka.TripCompletedEvent
	if err := json.Unmarshal(rec.Value, &event); err != nil {
		t.Fatalf("failed to unmarshal event body: %v", err)
	}

	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}

	if headers["event_type"] != "trip.completed" || event.EventType != "trip.completed" {
		t.Fatalf("unexpected event_type header/body: %s / %s", headers["event_type"], event.EventType)
	}
	if headers["event_id"] == "" || headers["event_id"] != event.EventID {
		t.Fatalf("event_id header/body mismatch: %q vs %q", headers["event_id"], event.EventID)
	}
	if headers["content-type"] != "application/json" {
		t.Fatalf("expected content-type application/json, got %q", headers["content-type"])
	}
	if !strings.Contains(headers["traceparent"], wantTraceID) {
		t.Fatalf("expected traceparent containing trace_id %s, got %q", wantTraceID, headers["traceparent"])
	}
	if event.Price != 1450 || event.TripID != trip.ID.String() {
		t.Fatalf("unexpected event body fields: %+v", event)
	}
}

type blockingWriter struct {
	release chan struct{}
}

func (b *blockingWriter) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	<-b.release
	results := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		results = append(results, kgo.ProduceResult{Record: r})
	}
	return results
}

func TestTripEventProducer_TimeoutBoundsHungBrokerAndRecordsDuration(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()

	counter, _ := mp.Meter("test").Int64Counter("tripgo.events.published")
	durationHist, _ := mp.Meter("test").Float64Histogram("messaging.publish.duration")

	release := make(chan struct{})
	defer close(release)

	prod := kafka.NewTripEventProducerWithWriter(
		&blockingWriter{release: release},
		"trip.events.v1",
		kafka.WithEventsPublishedCounter(counter),
		kafka.WithPublishDurationHistogram(durationHist),
		kafka.WithPublishTimeout(80*time.Millisecond),
	)

	start := time.Now()
	err := prod.PublishTripCompleted(context.Background(), model.Trip{ID: uuid.New(), StartedAt: time.Now().UTC()})
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("expected publish to time out promptly around 80ms, took %v", elapsed)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}

	var sawDuration bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "messaging.publish.duration" {
				continue
			}
			hist := m.Data.(metricdata.Histogram[float64])
			for _, dp := range hist.DataPoints {
				for _, attr := range dp.Attributes.ToSlice() {
					if string(attr.Key) == "messaging.destination.name" && attr.Value.AsString() == "trip.events.v1" && dp.Count == 1 {
						sawDuration = true
					}
				}
			}
		}
	}
	if !sawDuration {
		t.Fatalf("expected messaging.publish.duration recorded for trip.events.v1")
	}
}

func TestTripEventProducer_PublishErrorRecordedInMetricAndLog(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	counter, _ := mp.Meter("test").Int64Counter("tripgo.events.published")

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	writer := &stubWriter{err: errors.New("broker down")}
	prod := kafka.NewTripEventProducerWithWriter(
		writer,
		"trip.events.v1",
		kafka.WithEventsPublishedCounter(counter),
		kafka.WithProducerLogger(logger),
	)

	err := prod.PublishTripCompleted(context.Background(), model.Trip{ID: uuid.New(), StartedAt: time.Now().UTC()})
	if err == nil {
		t.Fatalf("expected publish error")
	}
	if !strings.Contains(logBuf.String(), "failed to publish trip completed event") {
		t.Fatalf("expected error log, got %s", logBuf.String())
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}

	var sawError bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.events.published" {
				continue
			}
			sum := m.Data.(metricdata.Sum[int64])
			for _, dp := range sum.DataPoints {
				for _, attr := range dp.Attributes.ToSlice() {
					if string(attr.Key) == "result" && attr.Value.AsString() == "error" && dp.Value == 1 {
						sawError = true
					}
				}
			}
		}
	}
	if !sawError {
		t.Fatalf("expected tripgo.events.published{result=error} == 1")
	}
}
