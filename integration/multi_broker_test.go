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

func TestIntegrationMultiBrokerTopicLifecycle(t *testing.T) {
	cluster := startKafkaCluster(t, 3)
	logger := zerolog.Nop()

	t.Run("creates topic across brokers", func(t *testing.T) {
		useFreshMetrics(t)
		admin := newAdmin(t, cluster)
		topic := uniqueTopic()
		topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
		_, err := topicService.Reconcile(context.Background())
		require.NoError(t, err)
		waitForTopicPartitions(t, cluster, topic, 3)

		freshAdmin := newAdmin(t, cluster)
		topicInfo, err := freshAdmin.GetTopic(context.Background(), topic)
		require.NoError(t, err)
		require.Len(t, topicInfo.Partitions, 3)
		for _, partition := range topicInfo.Partitions {
			assert.ElementsMatch(t, []int{0, 1, 2}, partition.Replicas)
		}

		useFreshMetrics(t)
		freshTopicService := services.NewTopicService(freshAdmin, canary.Config{Topic: topic}, &logger)
		result, err := freshTopicService.Reconcile(context.Background())
		require.NoError(t, err)
		assert.Equal(t, []int{0, 1, 2}, result.Assignments)
		assert.Len(t, result.Leaders, 3)
	})

	t.Run("reconciles partitions", func(t *testing.T) {
		useFreshMetrics(t)
		admin := newAdmin(t, cluster)
		topic := uniqueTopic()
		createTopic(t, cluster, admin, topic, []client.PartitionAssignment{{ID: 0, Replicas: []int{0, 1, 2}}}, nil)

		topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
		result, err := topicService.Reconcile(context.Background())
		require.NoError(t, err)
		assert.True(t, result.RefreshProducerMetadata)

		waitForTopicPartitions(t, cluster, topic, 3)

		freshAdmin := newAdmin(t, cluster)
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
	})
}

func TestIntegrationSecureKafkaConnections(t *testing.T) {
	cluster := startSecureKafka(t)

	tests := []struct {
		name      string
		mechanism client.SASLMechanism
	}{
		{name: "plain", mechanism: client.SASLMechanismPlain},
		{name: "scram-sha-256", mechanism: client.SASLMechanismScramSHA256},
		{name: "scram-sha-512", mechanism: client.SASLMechanismScramSHA512},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			admin, err := client.NewBrokerAdmin(cluster.connectorConfig(
				tt.mechanism,
				secureAdminUser,
				secureAdminPassword,
			))
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			brokers, err := admin.GetBrokers(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, brokers)
		})
	}
}
