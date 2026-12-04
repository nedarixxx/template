package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const defaultDLQTimeout = 5 * time.Second

type DLQOption func(*DLQProducer)

func WithDLQLogger(logger *slog.Logger) DLQOption {
	return func(d *DLQProducer) {
		d.logger = logger
	}
}

func WithDLQCounter(c metric.Int64Counter) DLQOption {
	return func(d *DLQProducer) {
		d.dlqCounter = c
	}
}

type DLQProducer struct {
	writer     RecordWriter
	dlqTopic   string
	logger     *slog.Logger
	dlqCounter metric.Int64Counter
	timeout    time.Duration
}

func NewDLQProducer(writer RecordWriter, dlqTopic string, opts ...DLQOption) *DLQProducer {
	d := &DLQProducer{
		writer:   writer,
		dlqTopic: dlqTopic,
		timeout:  defaultDLQTimeout,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

func BuildDLQRecord(ctx context.Context, dlqTopic string, orig *kgo.Record, reason string, procErr error, now time.Time) *kgo.Record {
	errMsg := ""
	if procErr != nil {
		errMsg = procErr.Error()
	}

	headers := make([]kgo.RecordHeader, 0, len(orig.Headers)+6)
	for _, h := range orig.Headers {
		if !strings.HasPrefix(h.Key, "dlq.") {
			headers = append(headers, h)
		}
	}

	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(errMsg)},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(orig.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(orig.Partition), 10))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(orig.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(now.UTC().Format(time.RFC3339))},
	)

	otel.GetTextMapPropagator().Inject(ctx, RecordHeaderCarrier{Headers: &headers})

	return &kgo.Record{
		Topic:   dlqTopic,
		Key:     orig.Key,
		Value:   orig.Value,
		Headers: headers,
	}
}

func (d *DLQProducer) SendToDLQ(ctx context.Context, orig *kgo.Record, reason string, procErr error) error {
	if reason == "" {
		reason = "processing_error"
	}
	dlqRec := BuildDLQRecord(ctx, d.dlqTopic, orig, reason, procErr, time.Now().UTC())

	pubCtx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()

	if err := d.writer.ProduceSync(pubCtx, dlqRec).FirstErr(); err != nil {
		if d.logger != nil {
			d.logger.ErrorContext(ctx, "failed to send message to DLQ",
				slog.String("dlq_topic", d.dlqTopic),
				slog.String("original_topic", orig.Topic),
				slog.Int("partition", int(orig.Partition)),
				slog.Int64("offset", orig.Offset),
				slog.Any("error", err),
			)
		}
		return fmt.Errorf("produce dlq record: %w", err)
	}

	if d.dlqCounter != nil {
		d.dlqCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
	}

	if d.logger != nil {
		d.logger.ErrorContext(ctx, "message sent to DLQ",
			slog.String("dlq_topic", d.dlqTopic),
			slog.String("reason", reason),
			slog.String("original_topic", orig.Topic),
			slog.Int("partition", int(orig.Partition)),
			slog.Int64("offset", orig.Offset),
			slog.Any("error", procErr),
		)
	}

	return nil
}
