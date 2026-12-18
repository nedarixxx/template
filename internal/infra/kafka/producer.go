package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/nedarixxx/template/internal/model"
)

const (
	EventTypeTripCompleted = "trip.completed"
	defaultPublishTimeout  = 2 * time.Second
)

type RecordWriter interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

type TripCompletedEvent struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	TripID     string `json:"trip_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	Price      int64  `json:"price"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	OccurredAt string `json:"occurred_at"`
}

type ProducerOption func(*TripEventProducer)

func WithProducerLogger(logger *slog.Logger) ProducerOption {
	return func(p *TripEventProducer) {
		p.logger = logger
	}
}

func WithEventsPublishedCounter(c metric.Int64Counter) ProducerOption {
	return func(p *TripEventProducer) {
		p.eventsPublished = c
	}
}

func WithPublishDurationHistogram(h metric.Float64Histogram) ProducerOption {
	return func(p *TripEventProducer) {
		p.publishDuration = h
	}
}

func WithPublishTimeout(d time.Duration) ProducerOption {
	return func(p *TripEventProducer) {
		if d > 0 {
			p.publishTimeout = d
		}
	}
}

type TripEventProducer struct {
	client          RecordWriter
	ownClient       *kgo.Client
	topic           string
	tracer          trace.Tracer
	logger          *slog.Logger
	eventsPublished metric.Int64Counter
	publishDuration metric.Float64Histogram
	publishTimeout  time.Duration
}

func NewTripEventProducer(brokers []string, topic string, opts ...ProducerOption) (*TripEventProducer, error) {
	p := NewTripEventProducerWithWriter(nil, topic, opts...)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.RecordDeliveryTimeout(p.publishTimeout),
		kgo.ProduceRequestTimeout(p.publishTimeout),
		kgo.RequestTimeoutOverhead(p.publishTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	p.client = cl
	p.ownClient = cl
	return p, nil
}

func NewTripEventProducerWithWriter(writer RecordWriter, topic string, opts ...ProducerOption) *TripEventProducer {
	p := &TripEventProducer{
		client:         writer,
		topic:          topic,
		tracer:         otel.GetTracerProvider().Tracer("kafka-producer"),
		publishTimeout: defaultPublishTimeout,
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

func (p *TripEventProducer) Close() {
	if p.ownClient != nil {
		p.ownClient.Close()
	}
}

func BuildTripCompletedRecord(ctx context.Context, topic string, trip model.Trip) (*kgo.Record, error) {
	eventID := uuid.New().String()
	occurredAt := time.Now().UTC()
	finishedAt := occurredAt
	if trip.FinishedAt != nil && !trip.FinishedAt.IsZero() {
		finishedAt = trip.FinishedAt.UTC()
	}

	payloadStruct := TripCompletedEvent{
		EventID:    eventID,
		EventType:  EventTypeTripCompleted,
		TripID:     trip.ID.String(),
		UserID:     trip.UserID.String(),
		DriverID:   trip.DriverID.String(),
		Price:      trip.Price,
		StartedAt:  trip.StartedAt.UTC().Format(time.RFC3339),
		FinishedAt: finishedAt.Format(time.RFC3339),
		OccurredAt: occurredAt.Format(time.RFC3339),
	}

	body, err := json.Marshal(payloadStruct)
	if err != nil {
		return nil, fmt.Errorf("marshal trip completed event: %w", err)
	}

	headers := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(EventTypeTripCompleted)},
		{Key: "event_id", Value: []byte(eventID)},
		{Key: "content-type", Value: []byte("application/json")},
	}
	otel.GetTextMapPropagator().Inject(ctx, RecordHeaderCarrier{Headers: &headers})

	return &kgo.Record{
		Topic:   topic,
		Key:     []byte(trip.ID.String()),
		Value:   body,
		Headers: headers,
	}, nil
}

func produceBounded(ctx context.Context, writer RecordWriter, rec *kgo.Record) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- writer.ProduceSync(ctx, rec).FirstErr()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *TripEventProducer) PublishTripCompleted(ctx context.Context, trip model.Trip) error {
	spanCtx, span := p.tracer.Start(ctx, "publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", p.topic)),
	)
	defer span.End()

	rec, err := BuildTripCompletedRecord(spanCtx, p.topic, trip)
	if err != nil {
		p.recordPublishError(spanCtx, span, trip.ID, err)
		return err
	}

	pubCtx, cancel := context.WithTimeout(spanCtx, p.publishTimeout)
	defer cancel()

	start := time.Now()
	err = produceBounded(pubCtx, p.client, rec)
	durationSec := time.Since(start).Seconds()

	if p.publishDuration != nil {
		result := "success"
		if err != nil {
			result = "error"
		}
		p.publishDuration.Record(spanCtx, durationSec, metric.WithAttributes(
			attribute.String("messaging.destination.name", p.topic),
			attribute.String("topic", p.topic),
			attribute.String("result", result),
		))
	}

	if err != nil {
		p.recordPublishError(spanCtx, span, trip.ID, err)
		return err
	}

	if p.eventsPublished != nil {
		p.eventsPublished.Add(spanCtx, 1, metric.WithAttributes(
			attribute.String("event_type", EventTypeTripCompleted),
			attribute.String("result", "success"),
		))
	}

	return nil
}

func (p *TripEventProducer) recordPublishError(ctx context.Context, span trace.Span, tripID uuid.UUID, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	if p.eventsPublished != nil {
		p.eventsPublished.Add(ctx, 1, metric.WithAttributes(
			attribute.String("event_type", EventTypeTripCompleted),
			attribute.String("result", "error"),
		))
	}
	if p.logger != nil {
		p.logger.ErrorContext(ctx, "failed to publish trip completed event",
			slog.String("trip_id", tripID.String()),
			slog.Any("error", err),
		)
	}
}
