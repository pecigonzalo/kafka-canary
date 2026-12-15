package services

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
)

type fakeConsumer struct {
	mu        sync.Mutex
	fetch     func(context.Context) (*client.Message, error)
	commitErr error
	commits   []*client.Message
	closed    bool
}

func (f *fakeConsumer) Fetch(ctx context.Context) (*client.Message, error) {
	return f.fetch(ctx)
}

func (f *fakeConsumer) Commit(_ context.Context, msgs ...*client.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.commits = append(f.commits, msgs...)
	return f.commitErr
}

func (f *fakeConsumer) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.closed = true
	return nil
}

func (f *fakeConsumer) commitCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.commits)
}

func (f *fakeConsumer) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.closed
}

func newTestConsumerService(t *testing.T, consumer *fakeConsumer, config canary.Config, logger *zerolog.Logger) *consumerService {
	t.Helper()

	service := NewConsumerService(consumer, config, logger)
	return service.(*consumerService)
}

func fetchOnceThenBlock(
	first func() (*client.Message, error),
	fetchCalls *atomic.Int32,
	done chan struct{},
) func(context.Context) (*client.Message, error) {
	return func(ctx context.Context) (*client.Message, error) {
		if fetchCalls.Add(1) == 1 {
			return first()
		}
		<-ctx.Done()
		close(done)
		return nil, ctx.Err()
	}
}

func TestConsumerServiceConsumeSuccess(t *testing.T) {
	useFreshRegistry(t)
	message := &client.Message{
		Topic:     "topic-1",
		Partition: 3,
		Offset:    42,
		Value: []byte(CanaryMessage{
			ProducerID: "producer-1",
			MessageID:  7,
			Timestamp:  time.Now().Add(-10 * time.Millisecond).UnixMilli(),
		}.JSON()),
	}
	var fetchCalls atomic.Int32
	done := make(chan struct{})
	consumer := &fakeConsumer{}
	consumer.fetch = fetchOnceThenBlock(func() (*client.Message, error) {
		return message, nil
	}, &fetchCalls, done)
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{
		Topic:                  "topic-1",
		ConsumerGroupID:        "group-1",
		EndToEndLatencyBuckets: []float64{1, 10, 100},
	}, &logger)

	service.Consume(context.Background())
	require.Eventually(t, func() bool {
		return fetchCalls.Load() >= 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, 1, consumer.commitCount())
	assert.Equal(t, float64(1), testutil.ToFloat64(recordsConsumed.WithLabelValues("3")))
	assert.Equal(t, 1, testutil.CollectAndCount(recordsEndToEndLatency))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumerFailed))

	service.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop")
	}
	assert.True(t, consumer.isClosed())
}

func TestConsumerServiceConsumeNonDisconnectionError(t *testing.T) {
	useFreshRegistry(t)
	var fetchCalls atomic.Int32
	done := make(chan struct{})
	consumer := &fakeConsumer{}
	consumer.fetch = fetchOnceThenBlock(func() (*client.Message, error) {
		return nil, errors.New("fetch failed")
	}, &fetchCalls, done)
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	service.Consume(context.Background())
	require.Eventually(t, func() bool {
		return fetchCalls.Load() >= 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, float64(1), testutil.ToFloat64(recordsConsumerFailed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumed))

	service.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop")
	}
}

func TestConsumerServiceConsumeDisconnectionError(t *testing.T) {
	useFreshRegistry(t)
	var fetchCalls atomic.Int32
	done := make(chan struct{})
	consumer := &fakeConsumer{}
	consumer.fetch = fetchOnceThenBlock(func() (*client.Message, error) {
		return nil, io.EOF
	}, &fetchCalls, done)
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	service.Consume(context.Background())
	require.Eventually(t, func() bool {
		return fetchCalls.Load() >= 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumerFailed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumed))

	service.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop")
	}
}

func TestConsumerServiceConsumeCommitError(t *testing.T) {
	useFreshRegistry(t)
	message := &client.Message{
		Topic:     "topic-1",
		Partition: 1,
		Offset:    5,
		Value: []byte(CanaryMessage{
			ProducerID: "producer-1",
			MessageID:  1,
			Timestamp:  time.Now().UnixMilli(),
		}.JSON()),
	}
	var fetchCalls atomic.Int32
	done := make(chan struct{})
	consumer := &fakeConsumer{commitErr: errors.New("commit failed")}
	consumer.fetch = fetchOnceThenBlock(func() (*client.Message, error) {
		return message, nil
	}, &fetchCalls, done)
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	service.Consume(context.Background())
	require.Eventually(t, func() bool {
		return fetchCalls.Load() >= 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, 1, consumer.commitCount())
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumerFailed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsEndToEndLatency))

	service.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop")
	}
}

func TestConsumerServiceConsumeParseError(t *testing.T) {
	useFreshRegistry(t)
	message := &client.Message{
		Topic:     "topic-1",
		Partition: 4,
		Offset:    8,
		Value:     []byte("not-json"),
	}
	var fetchCalls atomic.Int32
	done := make(chan struct{})
	consumer := &fakeConsumer{}
	consumer.fetch = fetchOnceThenBlock(func() (*client.Message, error) {
		return message, nil
	}, &fetchCalls, done)
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	service.Consume(context.Background())
	require.Eventually(t, func() bool {
		return fetchCalls.Load() >= 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, 1, consumer.commitCount())
	assert.Equal(t, float64(1), testutil.ToFloat64(recordsConsumed.WithLabelValues("4")))
	assert.Equal(t, float64(1), testutil.ToFloat64(recordsConsumerFailed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsEndToEndLatency))

	service.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop")
	}
}

func TestConsumerServiceContextCancellationDisconnectionError(t *testing.T) {
	useFreshRegistry(t)
	started := make(chan struct{})
	fetchReturned := make(chan struct{})
	var fetchCalls atomic.Int32
	consumer := &fakeConsumer{}
	consumer.fetch = func(ctx context.Context) (*client.Message, error) {
		if fetchCalls.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			close(fetchReturned)
		}
		return nil, io.EOF
	}
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	ctx, cancel := context.WithCancel(context.Background())
	service.Consume(ctx)
	<-started
	cancel()
	select {
	case <-fetchReturned:
	case <-time.After(time.Second):
		t.Fatal("fetch did not return after context cancellation")
	}

	require.Never(t, func() bool {
		return fetchCalls.Load() > 1
	}, 50*time.Millisecond, 5*time.Millisecond)
	assert.Equal(t, int32(1), fetchCalls.Load())
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumerFailed))

	service.Close()
	assert.True(t, consumer.isClosed())
}

func TestConsumerServiceContextCancellation(t *testing.T) {
	useFreshRegistry(t)
	started := make(chan struct{})
	fetchDone := make(chan struct{})
	consumer := &fakeConsumer{}
	consumer.fetch = func(ctx context.Context) (*client.Message, error) {
		close(started)
		<-ctx.Done()
		close(fetchDone)
		return nil, ctx.Err()
	}
	logger := zerolog.Nop()
	service := newTestConsumerService(t, consumer, canary.Config{}, &logger)

	ctx, cancel := context.WithCancel(context.Background())
	service.Consume(ctx)
	<-started
	cancel()
	select {
	case <-fetchDone:
	case <-time.After(time.Second):
		t.Fatal("consumer loop did not stop after context cancellation")
	}

	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsConsumerFailed))
	assert.Equal(t, 0, testutil.CollectAndCount(recordsEndToEndLatency))

	service.Close()
	assert.True(t, consumer.isClosed())
}
