package services

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
)

type fakeProducer struct {
	mu                   sync.Mutex
	messages             []client.Message
	writeErrForPartition map[int]error
	closed               bool
}

func (f *fakeProducer) Write(_ context.Context, msgs ...client.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.messages = append(f.messages, msgs...)
	if len(msgs) > 0 {
		if err, ok := f.writeErrForPartition[msgs[0].Partition]; ok {
			return err
		}
	}
	return nil
}

func (f *fakeProducer) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.closed = true
	return nil
}

func (f *fakeProducer) snapshot() []client.Message {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]client.Message(nil), f.messages...)
}

func (f *fakeProducer) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.closed
}

func useFreshRegistry(t *testing.T) {
	t.Helper()

	registry := prometheus.NewRegistry()
	previousRegisterer := prometheus.DefaultRegisterer
	previousGatherer := prometheus.DefaultGatherer
	prometheus.DefaultRegisterer = registry
	prometheus.DefaultGatherer = registry
	t.Cleanup(func() {
		prometheus.DefaultRegisterer = previousRegisterer
		prometheus.DefaultGatherer = previousGatherer
	})
}

func TestProducerServiceSendSuccess(t *testing.T) {
	useFreshRegistry(t)
	producer := &fakeProducer{}
	logger := zerolog.Nop()
	service := NewProducerService(producer, canary.Config{
		ClientID:               "producer-1",
		Topic:                  "topic-1",
		ProducerLatencyBuckets: []float64{1, 10, 100},
	}, &logger)

	partitions := []int{2, 5, 9}
	require.NoError(t, service.Send(context.Background(), partitions))

	require.Eventually(t, func() bool {
		return len(producer.snapshot()) == len(partitions)
	}, time.Second, time.Millisecond)

	messages := producer.snapshot()
	seenPartitions := map[int]bool{}
	seenIDs := map[int]bool{}
	for _, msg := range messages {
		seenPartitions[msg.Partition] = true
		canaryMessage, err := NewCanaryMessage(msg.Value)
		require.NoError(t, err)
		assert.Equal(t, "producer-1", canaryMessage.ProducerID)
		assert.Positive(t, canaryMessage.Timestamp)
		seenIDs[canaryMessage.MessageID] = true
	}

	assert.Equal(t, map[int]bool{2: true, 5: true, 9: true}, seenPartitions)
	assert.Equal(t, map[int]bool{1: true, 2: true, 3: true}, seenIDs)
	assert.Equal(t, 0, testutil.CollectAndCount(recordsProducedFailed))
	assert.Equal(t, len(partitions), testutil.CollectAndCount(recordsProducedLatency))
	for _, partition := range partitions {
		label := strconv.Itoa(partition)
		assert.Equal(t, float64(1), testutil.ToFloat64(recordsProduced.WithLabelValues(label)))
	}

	service.Close()
	assert.True(t, producer.isClosed())
}

func TestProducerServiceSendFailure(t *testing.T) {
	useFreshRegistry(t)
	producer := &fakeProducer{
		writeErrForPartition: map[int]error{1: errors.New("write failed")},
	}
	logger := zerolog.Nop()
	service := NewProducerService(producer, canary.Config{
		ClientID:               "producer-1",
		Topic:                  "topic-1",
		ProducerLatencyBuckets: []float64{1, 10, 100},
	}, &logger)

	require.Error(t, service.Send(context.Background(), []int{0, 1}))

	require.Eventually(t, func() bool {
		return len(producer.snapshot()) == 2
	}, time.Second, time.Millisecond)

	assert.Equal(t, float64(1), testutil.ToFloat64(recordsProduced.WithLabelValues("0")))
	assert.Equal(t, float64(1), testutil.ToFloat64(recordsProduced.WithLabelValues("1")))
	assert.Equal(t, 1, testutil.CollectAndCount(recordsProducedFailed))
	assert.Equal(t, float64(1), testutil.ToFloat64(recordsProducedFailed.WithLabelValues("1")))
	assert.Equal(t, 1, testutil.CollectAndCount(recordsProducedLatency))
}
