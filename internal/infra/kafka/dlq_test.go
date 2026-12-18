package kafka_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/nedarixxx/template/internal/infra/kafka"
)

const testCommandsTopic = "trip.commands.v1"

func TestDLQProducer_SendToDLQ_SetsAllRequiredHeaders(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	counter, _ := mp.Meter("test").Int64Counter("tripgo.commands.dlq")

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	writer := &stubWriter{}
	dlq := kafka.NewDLQProducer(
		writer,
		"trip.commands.v1.dlq",
		kafka.WithDLQLogger(logger),
		kafka.WithDLQCounter(counter),
	)

	orig := &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 2,
		Offset:    42,
		Key:       []byte("driver-1"),
		Value:     []byte("{bad-json"),
	}

	if err := dlq.SendToDLQ(context.Background(), orig, "invalid_json", errors.New("unexpected character")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(writer.records) != 1 {
		t.Fatalf("expected 1 DLQ record, got %d", len(writer.records))
	}
	rec := writer.records[0]

	if rec.Topic != "trip.commands.v1.dlq" {
		t.Fatalf("expected dlq topic, got %s", rec.Topic)
	}
	if string(rec.Value) != "{bad-json" || string(rec.Key) != "driver-1" {
		t.Fatalf("expected original payload and key preserved")
	}

	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}

	expected := map[string]string{
		"dlq.reason":             "invalid_json",
		"dlq.error":              "unexpected character",
		"dlq.original_topic":     testCommandsTopic,
		"dlq.original_partition": "2",
		"dlq.original_offset":    "42",
	}
	for k, want := range expected {
		if headers[k] != want {
			t.Fatalf("header %s: expected %q, got %q", k, want, headers[k])
		}
	}
	if headers["dlq.occurred_at"] == "" {
		t.Fatalf("expected dlq.occurred_at header to be populated")
	}

	if !strings.Contains(logBuf.String(), "message sent to DLQ") {
		t.Fatalf("expected error log on DLQ send, got %s", logBuf.String())
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}
	var sawDLQ bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "tripgo.commands.dlq" {
				sawDLQ = true
			}
		}
	}
	if !sawDLQ {
		t.Fatalf("expected tripgo.commands.dlq metric")
	}
}

type ctxCheckingWriter struct {
	sawCtxErr error
	records   []*kgo.Record
}

func (w *ctxCheckingWriter) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	w.sawCtxErr = ctx.Err()
	w.records = append(w.records, rs...)
	res := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		res = append(res, kgo.ProduceResult{Record: r})
	}
	return res
}

func TestDLQProducer_SucceedsWithExpiredCallerContextAndRecordsDuration(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = mp.Shutdown(context.Background()) }()
	durationHist, _ := mp.Meter("test").Float64Histogram("messaging.publish.duration")

	writer := &ctxCheckingWriter{}
	dlq := kafka.NewDLQProducer(
		writer,
		"trip.commands.v1.dlq",
		kafka.WithDLQPublishDuration(durationHist),
	)

	expiredCtx, cancel := context.WithCancel(context.Background())
	cancel()

	orig := &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    17,
		Value:     []byte("timed-out-msg"),
	}

	if err := dlq.SendToDLQ(expiredCtx, orig, "processing_error", context.DeadlineExceeded); err != nil {
		t.Fatalf("expected DLQ send to succeed despite expired caller context, got %v", err)
	}
	if writer.sawCtxErr != nil {
		t.Fatalf("expected fresh non-expired context for DLQ produce, got %v", writer.sawCtxErr)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}
	var sawDuration bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "messaging.publish.duration" {
				sawDuration = true
			}
		}
	}
	if !sawDuration {
		t.Fatalf("expected messaging.publish.duration metric for DLQ topic")
	}
}
