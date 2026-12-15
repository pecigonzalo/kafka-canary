package workers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/services"
)

type closeRecorder struct {
	mu    sync.Mutex
	order []string
}

func (r *closeRecorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.order = append(r.order, name)
}

func (r *closeRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.order...)
}

type fakeTopicService struct {
	mu             sync.Mutex
	reconcileErr   error
	assignments    []int
	reconcileCalls int
	recorder       *closeRecorder
}

func (f *fakeTopicService) Reconcile(context.Context) (services.TopicReconcileResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.reconcileCalls++
	if f.reconcileErr != nil {
		return services.TopicReconcileResult{}, f.reconcileErr
	}
	return services.TopicReconcileResult{
		Assignments: append([]int(nil), f.assignments...),
	}, nil
}

func (f *fakeTopicService) Close() {
	f.recorder.record("topic")
}

func (f *fakeTopicService) reconcileCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.reconcileCalls
}

func (f *fakeTopicService) setReconcileError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.reconcileErr = err
}

type fakeProducerService struct {
	mu       sync.Mutex
	sends    [][]int
	recorder *closeRecorder
}

func (f *fakeProducerService) Send(_ context.Context, assignments []int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.sends = append(f.sends, append([]int(nil), assignments...))
	return nil
}

func (f *fakeProducerService) Close() {
	f.recorder.record("producer")
}

func (f *fakeProducerService) sendCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.sends)
}

func (f *fakeProducerService) lastSend() []int {
	f.mu.Lock()
	defer f.mu.Unlock()

	if len(f.sends) == 0 {
		return nil
	}
	return append([]int(nil), f.sends[len(f.sends)-1]...)
}

type fakeConsumerService struct {
	mu           sync.Mutex
	consumeCalls int
	recorder     *closeRecorder
}

func (f *fakeConsumerService) Consume(context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.consumeCalls++
}

func (f *fakeConsumerService) Close() {
	f.recorder.record("consumer")
}

func (f *fakeConsumerService) consumeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.consumeCalls
}

func TestCanaryManagerStartError(t *testing.T) {
	recorder := &closeRecorder{}
	topicService := &fakeTopicService{reconcileErr: errors.New("broker unavailable")}
	producerService := &fakeProducerService{recorder: recorder}
	consumerService := &fakeConsumerService{recorder: recorder}
	logger := zerolog.Nop()
	manager := NewCanaryManager(canary.Config{
		ReconcileInterval: time.Millisecond,
	}, topicService, producerService, consumerService, &logger)

	err := manager.Start(context.Background())

	require.ErrorIs(t, err, topicService.reconcileErr)
	assert.Equal(t, 0, consumerService.consumeCount())
	assert.Equal(t, 0, producerService.sendCount())
	assert.Empty(t, recorder.snapshot())
}

func TestCanaryManagerHealth(t *testing.T) {
	recorder := &closeRecorder{}
	topicService := &fakeTopicService{recorder: recorder}
	producerService := &fakeProducerService{recorder: recorder}
	consumerService := &fakeConsumerService{recorder: recorder}
	logger := zerolog.Nop()
	manager := NewCanaryManager(canary.Config{
		ReconcileInterval:   5 * time.Millisecond,
		StatusCheckInterval: 30 * time.Millisecond,
	}, topicService, producerService, consumerService, &logger)

	assert.True(t, manager.Healthy())
	require.NoError(t, manager.Start(context.Background()))
	assert.True(t, manager.Healthy())

	topicService.setReconcileError(errors.New("kafka unavailable"))
	require.Eventually(t, func() bool {
		return !manager.Healthy()
	}, time.Second, time.Millisecond)

	topicService.setReconcileError(nil)
	require.Eventually(t, func() bool {
		return manager.Healthy()
	}, time.Second, time.Millisecond)

	manager.Stop()
}

func TestCanaryManagerReconcilesAndStops(t *testing.T) {
	recorder := &closeRecorder{}
	topicService := &fakeTopicService{
		assignments: []int{0, 2},
		recorder:    recorder,
	}
	producerService := &fakeProducerService{recorder: recorder}
	consumerService := &fakeConsumerService{recorder: recorder}
	logger := zerolog.Nop()
	manager := NewCanaryManager(canary.Config{
		ReconcileInterval: 10 * time.Millisecond,
	}, topicService, producerService, consumerService, &logger)

	require.NoError(t, manager.Start(context.Background()))
	assert.Equal(t, 1, consumerService.consumeCount())

	require.Eventually(t, func() bool {
		return producerService.sendCount() >= 1
	}, time.Second, time.Millisecond)
	assert.Equal(t, []int{0, 2}, producerService.lastSend())

	manager.Stop()

	assert.Equal(t, []string{"producer", "consumer", "topic"}, recorder.snapshot())
	callsAfterStop := topicService.reconcileCount()
	require.Never(t, func() bool {
		return topicService.reconcileCount() != callsAfterStop
	}, 50*time.Millisecond, 5*time.Millisecond)
}
