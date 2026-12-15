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
)

func TestIntegrationProduceConsumeMetrics(t *testing.T) {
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
		ClientID:               "producer-it",
		ConsumerGroupID:        "group-it",
		ProducerLatencyBuckets: []float64{1, 10, 100, 1000},
		EndToEndLatencyBuckets: []float64{1, 10, 100, 1000},
	}
	logger := zerolog.Nop()
	producer, err := client.NewProducerClient(cluster.connectorConfig(), topic)
	require.NoError(t, err)
	consumer, err := client.NewConsumerClient(cluster.connectorConfig(), topic, config.ConsumerGroupID)
	require.NoError(t, err)
	producerService := services.NewProducerService(producer, config, &logger)
	consumerService := services.NewConsumerService(consumer, config, &logger)
	t.Cleanup(func() {
		consumerService.Close()
		producerService.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	consumerService.Consume(ctx)

	producerLabels := map[string]string{"partition": "0", "clientid": config.ClientID}
	consumerLabels := map[string]string{"partition": "0", "consumergroup": config.ConsumerGroupID}

	require.Eventually(t, func() bool {
		if value, ok := counterValue("kafka_canary_records_consumed_total", consumerLabels); ok && value >= 1 {
			return true
		}
		_ = producerService.Send(ctx, []int{0})
		return false
	}, 20*time.Second, 250*time.Millisecond)

	producedTotal, ok := counterValue("kafka_canary_records_produced_total", producerLabels)
	require.True(t, ok)
	assert.GreaterOrEqual(t, producedTotal, float64(1))

	producedLatency, ok := histogramCount("kafka_canary_records_produced_latency", producerLabels)
	require.True(t, ok)
	assert.GreaterOrEqual(t, producedLatency, uint64(1))
	consumedLatency, ok := histogramCount("kafka_canary_records_consumed_latency", consumerLabels)
	require.True(t, ok)
	assert.GreaterOrEqual(t, consumedLatency, uint64(1))

	_, failed := counterValue("kafka_canary_records_produced_failed_total", producerLabels)
	assert.False(t, failed)
	_, consumerErrors := counterValue(
		"kafka_canary_records_consumer_error_total",
		map[string]string{"consumergroup": config.ConsumerGroupID},
	)
	assert.False(t, consumerErrors)
}
