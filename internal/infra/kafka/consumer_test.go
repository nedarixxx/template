package kafka

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	testCommandsTopic = "trip.commands.v1"
	testDLQTopic      = "trip.commands.v1.dlq"
	testConsumerGroup = "trip-service"
)

type fakeConsumerClient struct {
	mu            sync.Mutex
	fetchesCh     chan kgo.Fetches
	paused        map[int32]bool
	committed     map[int32][]int64
	dlqRecords    []*kgo.Record
	dlqFailCount  int32
	dlqAttempts   atomic.Int32
	dlqLastCtxErr error
	leaveBlock    chan struct{}
	closeBlock    chan struct{}
	startOffsets  map[int32]int64
	endOffsets    map[int32]int64
	onCommit      func(partition int32, offset int64)
}

func newFakeConsumerClient() *fakeConsumerClient {
	return &fakeConsumerClient{
		fetchesCh:    make(chan kgo.Fetches, 16),
		paused:       make(map[int32]bool),
		committed:    make(map[int32][]int64),
		startOffsets: make(map[int32]int64),
		endOffsets:   make(map[int32]int64),
	}
}

func (f *fakeConsumerClient) PollFetches(ctx context.Context) kgo.Fetches {
	select {
	case <-ctx.Done():
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Partitions: []kgo.FetchPartition{{Err: ctx.Err()}}}}}}
	case fetches := <-f.fetchesCh:
		return fetches
	}
}

func (f *fakeConsumerClient) PauseFetchPartitions(topicPartitions map[string][]int32) map[string][]int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, parts := range topicPartitions {
		for _, p := range parts {
			f.paused[p] = true
		}
	}
	return topicPartitions
}

func (f *fakeConsumerClient) ResumeFetchPartitions(topicPartitions map[string][]int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, parts := range topicPartitions {
		for _, p := range parts {
			delete(f.paused, p)
		}
	}
}

func (f *fakeConsumerClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	cb := f.onCommit
	for _, r := range rs {
		f.committed[r.Partition] = append(f.committed[r.Partition], r.Offset)
	}
	f.mu.Unlock()

	if cb != nil {
		for _, r := range rs {
			cb(r.Partition, r.Offset)
		}
	}
	return nil
}

func (f *fakeConsumerClient) CommittedOffsets() map[string]map[int32]kgo.EpochOffset {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[int32]kgo.EpochOffset{}
	for p, offs := range f.committed {
		if len(offs) > 0 {
			out[p] = kgo.EpochOffset{Offset: offs[len(offs)-1] + 1}
		}
	}
	return map[string]map[int32]kgo.EpochOffset{testCommandsTopic: out}
}

func (f *fakeConsumerClient) RequestSharded(_ context.Context, req kmsg.Request) []kgo.ResponseShard {
	loReq, ok := req.(*kmsg.ListOffsetsRequest)
	if !ok {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	resp := kmsg.NewPtrListOffsetsResponse()
	for _, t := range loReq.Topics {
		rt := kmsg.NewListOffsetsResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewListOffsetsResponseTopicPartition()
			rp.Partition = p.Partition
			if p.Timestamp == -2 {
				rp.Offset = f.startOffsets[p.Partition]
			} else {
				rp.Offset = f.endOffsets[p.Partition]
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return []kgo.ResponseShard{{Resp: resp}}
}

func (f *fakeConsumerClient) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	attempt := f.dlqAttempts.Add(1)
	f.mu.Lock()
	f.dlqLastCtxErr = ctx.Err()
	shouldFail := attempt <= f.dlqFailCount
	if !shouldFail {
		f.dlqRecords = append(f.dlqRecords, rs...)
	}
	f.mu.Unlock()

	results := make(kgo.ProduceResults, 0, len(rs))
	for _, r := range rs {
		var err error
		if shouldFail {
			err = errors.New("dlq broker failure")
		}
		results = append(results, kgo.ProduceResult{Record: r, Err: err})
	}
	return results
}

func (f *fakeConsumerClient) LeaveGroupContext(ctx context.Context) error {
	if f.leaveBlock != nil {
		select {
		case <-f.leaveBlock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (f *fakeConsumerClient) Close() {
	if f.closeBlock != nil {
		<-f.closeBlock
	}
}

func makeFetch(partition int32, highWatermark int64, recs ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{
		Topics: []kgo.FetchTopic{{
			Topic: testCommandsTopic,
			Partitions: []kgo.FetchPartition{{
				Partition:     partition,
				HighWatermark: highWatermark,
				Records:       recs,
			}},
		}},
	}}
}

func TestConsumer_IndependentPartitions(t *testing.T) {
	cl := newFakeConsumerClient()
	p0Started := make(chan struct{})
	p0Release := make(chan struct{})
	p0AllCommitted := make(chan struct{})
	p1Committed := make(chan struct{})

	cl.onCommit = func(partition int32, offset int64) {
		if partition == 1 && offset == 0 {
			close(p1Committed)
		}
		if partition == 0 && offset == 2 {
			close(p0AllCommitted)
		}
	}

	handler := func(_ context.Context, payload []byte) (ProcessResult, string, error) {
		if string(payload) == "slow-p0-0" {
			close(p0Started)
			<-p0Release
		}
		return ResultSuccess, "", nil
	}

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		handler,
		WithLagPollInterval(5*time.Second),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		c.Stop(stopCtx)
	}()

	cl.fetchesCh <- makeFetch(0, 1, &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    0,
		Value:     []byte("slow-p0-0"),
	})

	<-p0Started

	cl.fetchesCh <- makeFetch(0, 2, &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    1,
		Value:     []byte("p0-1"),
	})
	cl.fetchesCh <- makeFetch(0, 3, &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    2,
		Value:     []byte("p0-2"),
	})

	cl.fetchesCh <- makeFetch(1, 1, &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 1,
		Offset:    0,
		Value:     []byte("fast-p1"),
	})

	select {
	case <-p1Committed:
	case <-time.After(time.Second):
		close(p0Release)
		t.Fatalf("partition 1 was blocked by slow partition 0")
	}

	close(p0Release)
	select {
	case <-p0AllCommitted:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for partition 0 records to commit in order")
	}

	cl.mu.Lock()
	defer cl.mu.Unlock()
	if len(cl.committed[0]) != 3 || cl.committed[0][0] != 0 || cl.committed[0][1] != 1 || cl.committed[0][2] != 2 {
		t.Fatalf("expected partition 0 commits in strict order [0 1 2], got %v", cl.committed[0])
	}
}

func TestConsumer_DLQFailureBlocksFollowingOffsetsUntilDelivered(t *testing.T) {
	cl := newFakeConsumerClient()
	cl.dlqFailCount = 2

	offset18Processed := atomic.Bool{}
	offset18Committed := make(chan struct{})

	cl.onCommit = func(_ int32, offset int64) {
		if offset == 18 {
			close(offset18Committed)
		}
	}

	handler := func(_ context.Context, payload []byte) (ProcessResult, string, error) {
		if string(payload) == "bad-17" {
			return ResultFailed, "invalid_json", errors.New("bad json")
		}
		if cl.dlqAttempts.Load() < 3 {
			t.Errorf("offset 18 processed before offset 17 was delivered to DLQ")
		}
		offset18Processed.Store(true)
		return ResultSuccess, "", nil
	}

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		handler,
		WithDLQRetryDelay(20*time.Millisecond),
		WithLagPollInterval(5*time.Second),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		c.Stop(stopCtx)
	}()

	cl.fetchesCh <- makeFetch(0, 19,
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 17, Value: []byte("bad-17")},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 18, Value: []byte("ok-18")},
	)

	select {
	case <-offset18Committed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for recovery and commit of offset 18")
	}

	if !offset18Processed.Load() {
		t.Fatalf("expected offset 18 to be processed after offset 17 reached DLQ")
	}

	cl.mu.Lock()
	defer cl.mu.Unlock()
	if len(cl.dlqRecords) != 1 || string(cl.dlqRecords[0].Value) != "bad-17" {
		t.Fatalf("expected offset 17 in DLQ, got %+v", cl.dlqRecords)
	}
	if len(cl.committed[0]) != 2 || cl.committed[0][0] != 17 || cl.committed[0][1] != 18 {
		t.Fatalf("expected commits in strict order [17, 18], got %v", cl.committed[0])
	}
}

func TestConsumer_ExpiredHandlerTimeoutStillSendsToDLQ(t *testing.T) {
	cl := newFakeConsumerClient()
	committed := make(chan struct{})
	cl.onCommit = func(_ int32, _ int64) {
		close(committed)
	}

	handler := func(ctx context.Context, _ []byte) (ProcessResult, string, error) {
		<-ctx.Done()
		return ResultFailed, "processing_error", ctx.Err()
	}

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		handler,
		WithProcessTimeout(40*time.Millisecond),
		WithDLQRetryDelay(20*time.Millisecond),
		WithLagPollInterval(5*time.Second),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		c.Stop(stopCtx)
	}()

	cl.fetchesCh <- makeFetch(0, 1, &kgo.Record{
		Topic:     testCommandsTopic,
		Partition: 0,
		Offset:    0,
		Value:     []byte("slow-timeout"),
	})

	select {
	case <-committed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for DLQ delivery after handler timeout")
	}

	cl.mu.Lock()
	defer cl.mu.Unlock()
	if cl.dlqLastCtxErr != nil {
		t.Fatalf("expected DLQ produce to receive fresh non-expired context, got %v", cl.dlqLastCtxErr)
	}
	if len(cl.dlqRecords) != 1 {
		t.Fatalf("expected 1 DLQ record, got %d", len(cl.dlqRecords))
	}
}

func waitForLag(t *testing.T, c *Consumer, partition int32, want int64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if c.LagByPartition()[partition] == want {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected partition %d lag=%d, got %d", partition, want, c.LagByPartition()[partition])
}

func TestConsumer_LiveLagUpdatedDuringBlockedProcessing(t *testing.T) {
	cl := newFakeConsumerClient()
	cl.endOffsets[0] = 14

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	batch1Committed := make(chan struct{})
	batch2Committed := make(chan struct{})

	cl.onCommit = func(_ int32, offset int64) {
		switch offset {
		case 13:
			close(batch1Committed)
		case 15:
			close(batch2Committed)
		}
	}

	var once sync.Once
	handler := func(_ context.Context, _ []byte) (ProcessResult, string, error) {
		once.Do(func() {
			close(firstStarted)
			<-releaseFirst
		})
		return ResultSuccess, "", nil
	}

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		handler,
		WithLagPollInterval(30*time.Millisecond),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		c.Stop(stopCtx)
	}()

	cl.fetchesCh <- makeFetch(0, 14,
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 10, Value: []byte("m0")},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 11, Value: []byte("m1")},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 12, Value: []byte("m2")},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 13, Value: []byte("m3")},
	)

	<-firstStarted

	if lag := c.LagByPartition()[0]; lag != 4 {
		close(releaseFirst)
		t.Fatalf("expected lag=4 while blocked on first of 4 uncommitted records, got %d", lag)
	}

	cl.mu.Lock()
	cl.endOffsets[0] = 16
	cl.mu.Unlock()

	waitForLag(t, c, 0, 6)

	close(releaseFirst)
	select {
	case <-batch1Committed:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for batch 1 commits")
	}

	waitForLag(t, c, 0, 2)

	cl.fetchesCh <- makeFetch(0, 16,
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 14, Value: []byte("m4")},
		&kgo.Record{Topic: testCommandsTopic, Partition: 0, Offset: 15, Value: []byte("m5")},
	)

	select {
	case <-batch2Committed:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for batch 2 commits")
	}

	waitForLag(t, c, 0, 0)
}

func TestConsumer_EmptyPartitionWithRetentionOffsetHasZeroLag(t *testing.T) {
	cl := newFakeConsumerClient()
	cl.startOffsets[0] = 3
	cl.endOffsets[0] = 3
	cl.startOffsets[1] = 6
	cl.endOffsets[1] = 6

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		func(context.Context, []byte) (ProcessResult, string, error) {
			return ResultSuccess, "", nil
		},
		WithLagPollInterval(20*time.Millisecond),
	)

	c.onPartitionsAssigned(context.Background(), nil, map[string][]int32{
		testCommandsTopic: {0, 1},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		c.Stop(stopCtx)
	}()

	time.Sleep(60 * time.Millisecond)

	lag := c.LagByPartition()
	if lag[0] != 0 || lag[1] != 0 {
		t.Fatalf("expected lag=0 on empty partitions with logStartOffset==highWatermark, got %v", lag)
	}
}

func TestConsumer_StopBoundedWhenLeaveAndCloseHang(t *testing.T) {
	cl := newFakeConsumerClient()
	cl.leaveBlock = make(chan struct{})
	cl.closeBlock = make(chan struct{})
	defer close(cl.leaveBlock)
	defer close(cl.closeBlock)

	c := newConsumerWithClient(
		ConsumerConfig{
			Topic:    testCommandsTopic,
			DLQTopic: testDLQTopic,
			Group:    testConsumerGroup,
		},
		cl,
		func(context.Context, []byte) (ProcessResult, string, error) {
			return ResultSuccess, "", nil
		},
		WithLagPollInterval(5*time.Second),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)

	timeout := 150 * time.Millisecond
	stopCtx, stopCancel := context.WithTimeout(context.Background(), timeout)
	defer stopCancel()

	start := time.Now()
	c.Stop(stopCtx)
	elapsed := time.Since(start)

	if elapsed > timeout+150*time.Millisecond {
		t.Fatalf("expected Stop to respect timeout %v even when LeaveGroup/Close hang, took %v", timeout, elapsed)
	}
}
