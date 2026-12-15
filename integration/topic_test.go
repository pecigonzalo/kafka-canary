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

func TestIntegrationTopicLifecycle(t *testing.T) {
	cluster := startKafka(t)
	useFreshMetrics(t)
	topic := uniqueTopic()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	logger := zerolog.Nop()
	topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)

	_, err = topicService.Reconcile(context.Background())
	require.NoError(t, err)
	waitForTopic(t, admin, topic)

	result, err := topicService.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []int{0}, result.Assignments)

	configs := describeTopicConfig(t, cluster, topic)
	assert.Equal(t, "delete", configs["cleanup.policy"])
	assert.Equal(t, "1", configs["min.insync.replicas"])
}

func TestIntegrationTopicConfigReconciliation(t *testing.T) {
	cluster := startKafka(t)
	useFreshMetrics(t)
	topic := uniqueTopic()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	require.NoError(t, admin.CreateTopic(
		context.Background(),
		topic,
		[]client.PartitionAssignment{{ID: 0, Replicas: []int{1}}},
		map[string]string{"cleanup.policy": "compact"},
	))
	waitForTopic(t, admin, topic)
	require.Equal(t, "compact", describeTopicConfig(t, cluster, topic)["cleanup.policy"])

	logger := zerolog.Nop()
	topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
	_, err = topicService.Reconcile(context.Background())
	require.NoError(t, err)

	configs := describeTopicConfig(t, cluster, topic)
	assert.Equal(t, "delete", configs["cleanup.policy"])
	assert.Equal(t, "1", configs["min.insync.replicas"])
}

func TestIntegrationTopicPartitionReconciliation(t *testing.T) {
	cluster := startKafkaCluster(t, 3)
	useFreshMetrics(t)
	topic := uniqueTopic()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	require.NoError(t, admin.CreateTopic(
		context.Background(),
		topic,
		[]client.PartitionAssignment{{ID: 0, Replicas: []int{1, 2, 3}}},
		nil,
	))
	waitForTopic(t, admin, topic)

	logger := zerolog.Nop()
	topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
	result, err := topicService.Reconcile(context.Background())
	require.NoError(t, err)
	assert.True(t, result.RefreshProducerMetadata)

	require.Eventually(t, func() bool {
		checkAdmin, err := client.NewBrokerAdmin(cluster.connectorConfig())
		if err != nil {
			return false
		}
		topicInfo, err := checkAdmin.GetTopic(context.Background(), topic)
		return err == nil && len(topicInfo.Partitions) == 3
	}, 10*time.Second, 100*time.Millisecond)

	freshAdmin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	useFreshMetrics(t)
	freshTopicService := services.NewTopicService(freshAdmin, canary.Config{Topic: topic}, &logger)
	result, err = freshTopicService.Reconcile(context.Background())
	require.NoError(t, err)
	assert.False(t, result.RefreshProducerMetadata)
	assert.Equal(t, []int{0, 1, 2}, result.Assignments)
	assert.Len(t, result.Leaders, 3)

	configs := describeTopicConfig(t, cluster, topic)
	assert.Equal(t, "delete", configs["cleanup.policy"])
	assert.Equal(t, "2", configs["min.insync.replicas"])
}
