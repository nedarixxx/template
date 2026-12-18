package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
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
	defaultLagPollInterval      = 1 * time.Second
	defaultDLQRetryDelay        = 500 * time.Millisecond
	fetchRetryDelay             = 500 * time.Millisecond
	listOffsetsTimeout          = 1 * time.Second
)

type consumerClient interface {
	RecordWriter
	PollFetches(ctx context.Context) kgo.Fetches
	PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32
	ResumeFetchPartitions(topicPartitions map[string][]int32)
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	CommittedOffsets() map[string]map[int32]kgo.EpochOffset
	RequestSharded(ctx context.Context, req kmsg.Request) []kgo.ResponseShard
	LeaveGroupContext(ctx context.Context) error
	Close()
}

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

func WithDLQPublishDurationHistogram(h metric.Float64Histogram) ConsumerOption {
	return func(c *Consumer) {
		c.dlqPublishDuration = h
	}
}

func WithProcessTimeout(d time.Duration) ConsumerOption {
	return func(c *Consumer) {
		if d > 0 {
			c.processTimeout = d
		}
	}
}

func WithDLQRetryDelay(d time.Duration) ConsumerOption {
	return func(c *Consumer) {
		if d > 0 {
			c.dlqRetryDelay = d
		}
	}
}

func WithLagPollInterval(d time.Duration) ConsumerOption {
	return func(c *Consumer) {
		if d > 0 {
			c.lagPollInterval = d
		}
	}
}

type partitionBatch struct {
	records       []*kgo.Record
	highWatermark int64
}

type partitionWorker struct {
	topic     string
	partition int32
	mu        sync.Mutex
	pending   []partitionBatch
	notifyCh  chan struct{}
	cancel    context.CancelFunc
	doneCh    chan struct{}
}

func (w *partitionWorker) enqueue(batch partitionBatch) {
	w.mu.Lock()
	w.pending = append(w.pending, batch)
	w.mu.Unlock()

	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

func (w *partitionWorker) dequeue() (partitionBatch, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.pending) == 0 {
		return partitionBatch{}, false
	}
	batch := w.pending[0]
	w.pending[0] = partitionBatch{}
	w.pending = w.pending[1:]
	return batch, true
}

func (w *partitionWorker) hasPending() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.pending) > 0
}

type Consumer struct {
	client             consumerClient
	dlq                *DLQProducer
	handler            MessageHandler
	topic              string
	logger             *slog.Logger
	tracer             trace.Tracer
	consumedCounter    metric.Int64Counter
	dlqCounter         metric.Int64Counter
	dlqPublishDuration metric.Float64Histogram
	sem                chan struct{}
	processTimeout     time.Duration
	dlqRetryDelay      time.Duration
	lagPollInterval    time.Duration

	cancel    context.CancelFunc
	runDoneCh chan struct{}
	lagDoneCh chan struct{}
	started   bool

	workersMu sync.Mutex
	workers   map[string]map[int32]*partitionWorker

	lagMu           sync.RWMutex
	assigned        map[int32]struct{}
	committedOffset map[int32]int64
	logStartOffset  map[int32]int64
	highWatermark   map[int32]int64
	lag             map[int32]int64
}

func NewConsumer(cfg ConsumerConfig, handler MessageHandler, opts ...ConsumerOption) (*Consumer, error) {
	c := newConsumerBase(cfg, handler, opts...)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProduceRequestTimeout(defaultDLQTimeout),
		kgo.RecordDeliveryTimeout(defaultDLQTimeout),
		kgo.RequestTimeoutOverhead(defaultDLQTimeout),
		kgo.OnPartitionsAssigned(c.onPartitionsAssigned),
		kgo.OnPartitionsRevoked(c.onPartitionsRevoked),
		kgo.OnPartitionsLost(c.onPartitionsLost),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	c.attachClient(cl, cfg.DLQTopic)
	return c, nil
}

func newConsumerWithClient(cfg ConsumerConfig, cl consumerClient, handler MessageHandler, opts ...ConsumerOption) *Consumer {
	c := newConsumerBase(cfg, handler, opts...)
	c.attachClient(cl, cfg.DLQTopic)
	return c
}

func newConsumerBase(cfg ConsumerConfig, handler MessageHandler, opts ...ConsumerOption) *Consumer {
	concurrency := cfg.PartitionConcurrency
	if concurrency <= 0 {
		concurrency = defaultPartitionConcurrency
	}

	c := &Consumer{
		handler:         handler,
		topic:           cfg.Topic,
		tracer:          otel.GetTracerProvider().Tracer("kafka-consumer"),
		sem:             make(chan struct{}, concurrency),
		processTimeout:  defaultProcessTimeout,
		dlqRetryDelay:   defaultDLQRetryDelay,
		lagPollInterval: defaultLagPollInterval,
		runDoneCh:       make(chan struct{}),
		lagDoneCh:       make(chan struct{}),
		workers:         make(map[string]map[int32]*partitionWorker),
		assigned:        make(map[int32]struct{}),
		committedOffset: make(map[int32]int64),
		logStartOffset:  make(map[int32]int64),
		highWatermark:   make(map[int32]int64),
		lag:             make(map[int32]int64),
	}

	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (c *Consumer) attachClient(cl consumerClient, dlqTopic string) {
	c.client = cl
	c.dlq = NewDLQProducer(
		cl,
		dlqTopic,
		WithDLQLogger(c.logger),
		WithDLQCounter(c.dlqCounter),
		WithDLQPublishDuration(c.dlqPublishDuration),
	)
}

func (c *Consumer) Start(parentCtx context.Context) {
	ctx, cancel := context.WithCancel(parentCtx)
	c.cancel = cancel
	c.started = true
	go c.run(ctx)
	go c.runLagPoller(ctx)
}

func (c *Consumer) Stop(ctx context.Context) {
	if c.cancel != nil {
		c.cancel()
	}

	if c.started {
		workerWaitCtx, workerWaitCancel := deriveHalfTimeout(ctx)
		defer workerWaitCancel()

		select {
		case <-c.runDoneCh:
		case <-workerWaitCtx.Done():
		}

		select {
		case <-c.lagDoneCh:
		case <-workerWaitCtx.Done():
		}

		c.stopAllWorkers(workerWaitCtx)
	}

	if c.client != nil {
		leaveCtx, leaveCancel := deriveLeaveTimeout(ctx)
		defer leaveCancel()

		leaveDone := make(chan struct{})
		go func() {
			_ = c.client.LeaveGroupContext(leaveCtx)
			close(leaveDone)
		}()
		select {
		case <-leaveDone:
		case <-leaveCtx.Done():
		}

		closeDone := make(chan struct{})
		go func() {
			c.client.Close()
			close(closeDone)
		}()
		select {
		case <-closeDone:
		case <-ctx.Done():
		}
	}
}

func deriveLeaveTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.WithDeadline(ctx, deadline)
	}
	reserve := remaining / 4
	if reserve > 500*time.Millisecond {
		reserve = 500 * time.Millisecond
	}
	return context.WithTimeout(ctx, remaining-reserve)
}

func deriveHalfTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.WithDeadline(ctx, deadline)
	}
	reserve := remaining / 3
	if reserve > 2*time.Second {
		reserve = 2 * time.Second
	}
	return context.WithTimeout(ctx, remaining-reserve)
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

func (c *Consumer) onPartitionsAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	if c.client != nil && len(assigned) > 0 {
		c.client.ResumeFetchPartitions(assigned)
	}

	partitions := assigned[c.topic]
	if len(partitions) == 0 {
		return
	}
	committed := c.client.CommittedOffsets()
	topicCommitted := committed[c.topic]

	c.lagMu.Lock()
	for _, p := range partitions {
		c.assigned[p] = struct{}{}
		if eo, ok := topicCommitted[p]; ok && eo.Offset >= 0 {
			c.committedOffset[p] = eo.Offset
		}
		if _, exists := c.lag[p]; !exists {
			c.lag[p] = 0
		}
	}
	c.lagMu.Unlock()
}

func (c *Consumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.stopRevokedPartitions(ctx, revoked)
}

func (c *Consumer) onPartitionsLost(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.stopRevokedPartitions(ctx, lost)
}

func (c *Consumer) stopRevokedPartitions(ctx context.Context, revoked map[string][]int32) {
	toStop := make([]*partitionWorker, 0)
	c.workersMu.Lock()
	for topic, parts := range revoked {
		topicWorkers := c.workers[topic]
		for _, p := range parts {
			if w, ok := topicWorkers[p]; ok {
				toStop = append(toStop, w)
				delete(topicWorkers, p)
			}
		}
		if len(topicWorkers) == 0 {
			delete(c.workers, topic)
		}
	}
	c.workersMu.Unlock()

	for _, w := range toStop {
		w.cancel()
	}
	for _, w := range toStop {
		select {
		case <-w.doneCh:
		case <-ctx.Done():
		}
	}

	if c.client != nil && len(revoked) > 0 {
		c.client.ResumeFetchPartitions(revoked)
	}

	if parts := revoked[c.topic]; len(parts) > 0 {
		c.lagMu.Lock()
		for _, p := range parts {
			delete(c.assigned, p)
			delete(c.committedOffset, p)
			delete(c.logStartOffset, p)
			delete(c.highWatermark, p)
			delete(c.lag, p)
		}
		c.lagMu.Unlock()
	}
}

func (c *Consumer) recordFetchedBatch(partition int32, firstOffset, highWatermark int64) {
	c.lagMu.Lock()
	c.assigned[partition] = struct{}{}
	if highWatermark > c.highWatermark[partition] {
		c.highWatermark[partition] = highWatermark
	}
	if _, ok := c.committedOffset[partition]; !ok {
		c.committedOffset[partition] = firstOffset
	}
	c.recomputeLagLocked(partition)
	c.lagMu.Unlock()
}

func (c *Consumer) recordCommittedOffset(partition int32, nextOffset, highWatermark int64) {
	c.lagMu.Lock()
	if highWatermark > c.highWatermark[partition] {
		c.highWatermark[partition] = highWatermark
	}
	if nextOffset > c.committedOffset[partition] {
		c.committedOffset[partition] = nextOffset
	}
	c.recomputeLagLocked(partition)
	c.lagMu.Unlock()
}

func (c *Consumer) recomputeLagLocked(partition int32) {
	hw := c.highWatermark[partition]
	pos, hasPos := c.committedOffset[partition]
	start, hasStart := c.logStartOffset[partition]
	if !hasPos {
		if !hasStart {
			c.lag[partition] = 0
			return
		}
		pos = start
	} else if hasStart && start > pos {
		pos = start
	}

	lag := hw - pos
	if lag < 0 {
		lag = 0
	}
	c.lag[partition] = lag
}

func (c *Consumer) runLagPoller(ctx context.Context) {
	defer close(c.lagDoneCh)

	ticker := time.NewTicker(c.lagPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.refreshLag(ctx)
		}
	}
}

func (c *Consumer) listPartitionOffsets(ctx context.Context, parts []int32, timestamp int64) map[int32]int64 {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	reqTopic := kmsg.NewListOffsetsRequestTopic()
	reqTopic.Topic = c.topic
	for _, p := range parts {
		reqPart := kmsg.NewListOffsetsRequestTopicPartition()
		reqPart.Partition = p
		reqPart.Timestamp = timestamp
		reqTopic.Partitions = append(reqTopic.Partitions, reqPart)
	}
	req.Topics = append(req.Topics, reqTopic)

	reqCtx, cancel := context.WithTimeout(ctx, listOffsetsTimeout)
	defer cancel()

	shards := c.client.RequestSharded(reqCtx, req)
	offsets := make(map[int32]int64, len(parts))
	for _, shard := range shards {
		if shard.Err != nil {
			continue
		}
		resp, ok := shard.Resp.(*kmsg.ListOffsetsResponse)
		if !ok {
			continue
		}
		for _, t := range resp.Topics {
			if t.Topic != c.topic {
				continue
			}
			for _, p := range t.Partitions {
				if p.ErrorCode != 0 || p.Offset < 0 {
					continue
				}
				offsets[p.Partition] = p.Offset
			}
		}
	}
	return offsets
}

func (c *Consumer) refreshLag(ctx context.Context) {
	if c.client == nil || c.topic == "" {
		return
	}

	c.lagMu.RLock()
	parts := make([]int32, 0, len(c.assigned))
	for p := range c.assigned {
		parts = append(parts, p)
	}
	c.lagMu.RUnlock()

	if len(parts) == 0 {
		return
	}

	endOffsets := c.listPartitionOffsets(ctx, parts, -1)
	startOffsets := c.listPartitionOffsets(ctx, parts, -2)
	committed := c.client.CommittedOffsets()
	topicCommitted := committed[c.topic]

	c.lagMu.Lock()
	for _, p := range parts {
		if _, stillAssigned := c.assigned[p]; !stillAssigned {
			continue
		}
		if hw, ok := endOffsets[p]; ok {
			c.highWatermark[p] = hw
		}
		if start, ok := startOffsets[p]; ok {
			c.logStartOffset[p] = start
		}
		if eo, ok := topicCommitted[p]; ok && eo.Offset >= 0 {
			if curPos, hasPos := c.committedOffset[p]; !hasPos || eo.Offset > curPos {
				c.committedOffset[p] = eo.Offset
			}
		}
		c.recomputeLagLocked(p)
	}
	c.lagMu.Unlock()
}

func (c *Consumer) getOrStartWorker(parentCtx context.Context, topic string, partition int32) *partitionWorker {
	c.workersMu.Lock()
	defer c.workersMu.Unlock()

	if topicWorkers, ok := c.workers[topic]; ok {
		if w, exists := topicWorkers[partition]; exists {
			return w
		}
	} else {
		c.workers[topic] = make(map[int32]*partitionWorker)
	}

	wCtx, wCancel := context.WithCancel(parentCtx)
	w := &partitionWorker{
		topic:     topic,
		partition: partition,
		notifyCh:  make(chan struct{}, 1),
		cancel:    wCancel,
		doneCh:    make(chan struct{}),
	}
	c.workers[topic][partition] = w
	go c.runPartitionWorker(wCtx, w)
	return w
}

func (c *Consumer) stopAllWorkers(ctx context.Context) {
	c.workersMu.Lock()
	workers := make([]*partitionWorker, 0)
	for topic, topicWorkers := range c.workers {
		for _, w := range topicWorkers {
			workers = append(workers, w)
		}
		delete(c.workers, topic)
	}
	c.workersMu.Unlock()

	for _, w := range workers {
		w.cancel()
	}
	for _, w := range workers {
		select {
		case <-w.doneCh:
		case <-ctx.Done():
			return
		}
	}
}

func (c *Consumer) run(ctx context.Context) {
	defer close(c.runDoneCh)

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

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if p.Err != nil || len(p.Records) == 0 {
				return
			}

			c.recordFetchedBatch(p.Partition, p.Records[0].Offset, p.HighWatermark)
			c.client.PauseFetchPartitions(map[string][]int32{p.Topic: {p.Partition}})

			w := c.getOrStartWorker(ctx, p.Topic, p.Partition)
			w.enqueue(partitionBatch{records: p.Records, highWatermark: p.HighWatermark})
		})

		if hasFetchErr && len(fetches.Records()) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(fetchRetryDelay):
			}
		}
	}
}

func (c *Consumer) runPartitionWorker(ctx context.Context, w *partitionWorker) {
	defer close(w.doneCh)

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.notifyCh:
			for {
				if ctx.Err() != nil {
					return
				}
				batch, ok := w.dequeue()
				if !ok {
					break
				}

				select {
				case c.sem <- struct{}{}:
				case <-ctx.Done():
					return
				}

				completed := c.processPartition(ctx, batch)
				<-c.sem

				if !completed || ctx.Err() != nil {
					return
				}
			}

			if ctx.Err() == nil && !w.hasPending() {
				c.client.ResumeFetchPartitions(map[string][]int32{w.topic: {w.partition}})
			}
		}
	}
}

func (c *Consumer) processPartition(ctx context.Context, batch partitionBatch) bool {
	for _, rec := range batch.records {
		if ctx.Err() != nil {
			return false
		}
		if !c.processRecord(ctx, rec, batch.highWatermark) {
			return false
		}
	}
	return true
}

func (c *Consumer) processRecord(workerCtx context.Context, rec *kgo.Record, highWatermark int64) bool {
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
		return c.commitWithRetry(workerCtx, spanCtx, rec, highWatermark, "success")
	case ResultDuplicate:
		return c.commitWithRetry(workerCtx, spanCtx, rec, highWatermark, "duplicate")
	default:
		span.RecordError(procErr)
		span.SetStatus(codes.Error, reason)
		return c.sendToDLQAndCommit(workerCtx, spanCtx, rec, highWatermark, reason, procErr)
	}
}

func (c *Consumer) sendToDLQAndCommit(
	workerCtx context.Context,
	spanCtx context.Context,
	rec *kgo.Record,
	highWatermark int64,
	reason string,
	procErr error,
) bool {
	for {
		if err := c.dlq.SendToDLQ(spanCtx, rec, reason, procErr); err == nil {
			return c.commitWithRetry(workerCtx, spanCtx, rec, highWatermark, "dlq")
		}
		if !c.waitRetry(workerCtx) {
			return false
		}
	}
}

func (c *Consumer) commitWithRetry(
	workerCtx context.Context,
	spanCtx context.Context,
	rec *kgo.Record,
	highWatermark int64,
	metricResult string,
) bool {
	for {
		if c.commitAndRecord(spanCtx, rec, highWatermark, metricResult) {
			return true
		}
		if !c.waitRetry(workerCtx) {
			return false
		}
	}
}

func (c *Consumer) waitRetry(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(c.dlqRetryDelay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Consumer) commitAndRecord(ctx context.Context, rec *kgo.Record, highWatermark int64, metricResult string) bool {
	logCtx := context.WithoutCancel(ctx)
	commitCtx, cancel := context.WithTimeout(logCtx, defaultCommitTimeout)
	defer cancel()

	if err := c.client.CommitRecords(commitCtx, rec); err != nil {
		if c.logger != nil {
			c.logger.ErrorContext(logCtx, "failed to commit kafka offset",
				slog.String("topic", rec.Topic),
				slog.Int("partition", int(rec.Partition)),
				slog.Int64("offset", rec.Offset),
				slog.Any("error", err),
			)
		}
		return false
	}

	c.recordCommittedOffset(rec.Partition, rec.Offset+1, highWatermark)

	if c.consumedCounter != nil {
		c.consumedCounter.Add(logCtx, 1, metric.WithAttributes(attribute.String("result", metricResult)))
	}
	return true
}
