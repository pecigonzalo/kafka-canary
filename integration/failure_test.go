package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
	"github.com/pecigonzalo/kafka-canary/internal/services"
	"github.com/pecigonzalo/kafka-canary/internal/workers"
)

func TestIntegrationBrokerFailureRecovery(t *testing.T) {
	cluster := startKafka(t)
	useFreshMetrics(t)
	topic := uniqueTopic()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	require.NoError(t, admin.CreateTopic(
		context.Background(),
		topic,
		[]client.PartitionAssignment{{ID: 0, Replicas: []int{0}}},
		nil,
	))
	waitForTopic(t, admin, topic)

	config := canary.Config{
		Topic:                  topic,
		ClientID:               "producer-failure-it",
		ConsumerGroupID:        "group-failure-it",
		ReconcileInterval:      500 * time.Millisecond,
		StatusCheckInterval:    1 * time.Second,
		ProducerLatencyBuckets: []float64{1, 10, 100, 1000},
		EndToEndLatencyBuckets: []float64{1, 10, 100, 1000},
	}
	logger := zerolog.Nop()
	topicService := services.NewTopicService(admin, config, &logger)
	producer, err := client.NewProducerClient(cluster.connectorConfig(), topic)
	require.NoError(t, err)
	consumer, err := client.NewConsumerClient(cluster.connectorConfig(), topic, config.ConsumerGroupID)
	require.NoError(t, err)
	producerService := services.NewProducerService(producer, config, &logger)
	consumerService := services.NewConsumerService(consumer, config, &logger)
	manager := workers.NewCanaryManager(config, topicService, producerService, consumerService, &logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, manager.Start(ctx))
	t.Cleanup(manager.Stop)
	assert.True(t, manager.Healthy())

	cluster.stopBroker(t, 0)
	require.Eventually(t, func() bool {
		return !manager.Healthy()
	}, 10*time.Second, 100*time.Millisecond)

	sendCtx, sendCancel := context.WithTimeout(ctx, 2*time.Second)
	require.Error(t, producerService.Send(sendCtx, []int{0}))
	sendCancel()
	producerLabels := map[string]string{"partition": "0", "clientid": config.ClientID}
	failed, ok := counterValue("kafka_canary_records_produced_failed_total", producerLabels)
	require.True(t, ok)
	assert.GreaterOrEqual(t, failed, float64(1))

	cluster.startBroker(t, 0)
	require.Eventually(t, func() bool {
		return manager.Healthy()
	}, 15*time.Second, 100*time.Millisecond)

	require.Eventually(t, func() bool {
		value, ok := counterValue("kafka_canary_records_produced_total", producerLabels)
		return ok && value >= 1
	}, 15*time.Second, 250*time.Millisecond)

	consumerLabels := map[string]string{"partition": "0", "consumergroup": config.ConsumerGroupID}
	require.Eventually(t, func() bool {
		sendCtx, sendCancel := context.WithTimeout(ctx, 2*time.Second)
		_ = producerService.Send(sendCtx, []int{0})
		sendCancel()
		value, ok := counterValue("kafka_canary_records_consumed_total", consumerLabels)
		return ok && value >= 1
	}, 20*time.Second, 250*time.Millisecond)

}
