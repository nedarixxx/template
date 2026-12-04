package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type ProcessResult int

const (
	ResultSuccess ProcessResult = iota
	ResultDuplicate
	ResultFailed
)

type MessageHandler func(ctx context.Context, payload []byte) (result ProcessResult, reason string, err error)

const (
	defaultPartitionConcurrency = 8
	defaultProcessTimeout       = 30 * time.Second
	defaultCommitTimeout        = 3 * time.Second
	fetchRetryDelay             = 500 * time.Millisecond
)

type ConsumerConfig struct {
	Brokers              []string
	Topic                string
	DLQTopic             string
	Group                string
	PartitionConcurrency int
}

type ConsumerOption func(*Consumer)

func WithConsumerLogger(logger *slog.Logger) ConsumerOption {
	return func(c *Consumer) {
		c.logger = logger
	}
}

func WithCommandsConsumedCounter(counter metric.Int64Counter) ConsumerOption {
	return func(c *Consumer) {
		c.consumedCounter = counter
	}
}

func WithDLQMetrics(counter metric.Int64Counter) ConsumerOption {
	return func(c *Consumer) {
		c.dlqCounter = counter
	}
}

type Consumer struct {
	client          *kgo.Client
	dlq             *DLQProducer
	handler         MessageHandler
	logger          *slog.Logger
	tracer          trace.Tracer
	consumedCounter metric.Int64Counter
	dlqCounter      metric.Int64Counter
	sem             chan struct{}
	processTimeout  time.Duration

	cancel context.CancelFunc
	doneCh chan struct{}

	lagMu sync.RWMutex
	lag   map[int32]int64
}

func NewConsumer(cfg ConsumerConfig, handler MessageHandler, opts ...ConsumerOption) (*Consumer, error) {
	concurrency := cfg.PartitionConcurrency
	if concurrency <= 0 {
		concurrency = defaultPartitionConcurrency
	}

	c := &Consumer{
		handler:        handler,
		tracer:         otel.GetTracerProvider().Tracer("kafka-consumer"),
		sem:            make(chan struct{}, concurrency),
		processTimeout: defaultProcessTimeout,
		doneCh:         make(chan struct{}),
		lag:            make(map[int32]int64),
	}

	for _, opt := range opts {
		opt(c)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	c.client = cl
	c.dlq = NewDLQProducer(
		cl,
		cfg.DLQTopic,
		WithDLQLogger(c.logger),
		WithDLQCounter(c.dlqCounter),
	)

	return c, nil
}

func (c *Consumer) Start(parentCtx context.Context) {
	ctx, cancel := context.WithCancel(parentCtx)
	c.cancel = cancel
	go c.run(ctx)
}

func (c *Consumer) Stop(ctx context.Context) {
	if c.cancel != nil {
		c.cancel()
	}

	select {
	case <-c.doneCh:
	case <-ctx.Done():
	}

	if c.client != nil {
		c.client.Close()
	}
}

func (c *Consumer) LagByPartition() map[int32]int64 {
	c.lagMu.RLock()
	defer c.lagMu.RUnlock()

	cp := make(map[int32]int64, len(c.lag))
	for p, v := range c.lag {
		cp[p] = v
	}
	return cp
}

func (c *Consumer) setPartitionLag(partition int32, lag int64) {
	if lag < 0 {
		lag = 0
	}
	c.lagMu.Lock()
	c.lag[partition] = lag
	c.lagMu.Unlock()
}

func (c *Consumer) run(ctx context.Context) {
	defer close(c.doneCh)

	for {
		if ctx.Err() != nil {
			return
		}

		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}

		hasFetchErr := false
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			hasFetchErr = true
			if c.logger != nil {
				c.logger.Error("kafka fetch error",
					slog.String("topic", topic),
					slog.Int("partition", int(partition)),
					slog.Any("error", err),
				)
			}
		})

		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if p.Err != nil || len(p.Records) == 0 {
				if p.Err == nil {
					c.setPartitionLag(p.Partition, 0)
				}
				return
			}

			select {
			case c.sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			wg.Add(1)
			go func(part kgo.FetchTopicPartition) {
				defer wg.Done()
				defer func() { <-c.sem }()
				c.processPartition(ctx, part)
			}(p)
		})
		wg.Wait()

		if hasFetchErr && len(fetches.Records()) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(fetchRetryDelay):
			}
		}
	}
}

func (c *Consumer) processPartition(ctx context.Context, part kgo.FetchTopicPartition) {
	for _, rec := range part.Records {
		if ctx.Err() != nil {
			return
		}
		c.processRecord(rec, part.HighWatermark)
	}
}

func (c *Consumer) processRecord(rec *kgo.Record, highWatermark int64) {
	msgCtx, cancel := context.WithTimeout(context.Background(), c.processTimeout)
	defer cancel()

	extractedCtx := otel.GetTextMapPropagator().Extract(msgCtx, RecordHeaderCarrier{Headers: &rec.Headers})
	spanCtx, span := c.tracer.Start(extractedCtx, "consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int64("messaging.kafka.destination.partition", int64(rec.Partition)),
			attribute.Int64("messaging.kafka.message.offset", rec.Offset),
		),
	)
	defer span.End()

	res, reason, procErr := c.handler(spanCtx, rec.Value)
	switch res {
	case ResultSuccess:
		c.commitAndRecord(spanCtx, rec, highWatermark, "success")
	case ResultDuplicate:
		c.commitAndRecord(spanCtx, rec, highWatermark, "duplicate")
	default:
		span.RecordError(procErr)
		span.SetStatus(codes.Error, reason)
		if dlqErr := c.dlq.SendToDLQ(spanCtx, rec, reason, procErr); dlqErr == nil {
			c.commitAndRecord(spanCtx, rec, highWatermark, "dlq")
		}
	}
}

func (c *Consumer) commitAndRecord(ctx context.Context, rec *kgo.Record, highWatermark int64, metricResult string) {
	commitCtx, cancel := context.WithTimeout(context.Background(), defaultCommitTimeout)
	defer cancel()

	if err := c.client.CommitRecords(commitCtx, rec); err != nil {
		if c.logger != nil {
			c.logger.ErrorContext(ctx, "failed to commit kafka offset",
				slog.String("topic", rec.Topic),
				slog.Int("partition", int(rec.Partition)),
				slog.Int64("offset", rec.Offset),
				slog.Any("error", err),
			)
		}
		return
	}

	c.setPartitionLag(rec.Partition, highWatermark-(rec.Offset+1))

	if c.consumedCounter != nil {
		c.consumedCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("result", metricResult)))
	}
}
