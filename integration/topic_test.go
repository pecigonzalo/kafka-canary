package integration_test

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
	"github.com/pecigonzalo/kafka-canary/internal/services"
)

func TestIntegrationTopicLifecycle(t *testing.T) {
	cluster := startKafka(t)
	logger := zerolog.Nop()

	t.Run("creates missing topic and reconciles config", func(t *testing.T) {
		useFreshMetrics(t)
		admin := newAdmin(t, cluster)
		topic := uniqueTopic()
		topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)

		_, err := topicService.Reconcile(context.Background())
		require.NoError(t, err)
		waitForTopicPartitions(t, cluster, topic, 1)

		result, err := topicService.Reconcile(context.Background())
		require.NoError(t, err)
		assert.Equal(t, []int{0}, result.Assignments)

		configs := describeTopicConfig(t, cluster, topic)
		assert.Equal(t, "delete", configs["cleanup.policy"])
		assert.Equal(t, "1", configs["min.insync.replicas"])
	})

	t.Run("reconciles existing topic config", func(t *testing.T) {
		useFreshMetrics(t)
		admin := newAdmin(t, cluster)
		topic := uniqueTopic()
		createTopic(
			t, cluster, admin, topic,
			[]client.PartitionAssignment{{ID: 0, Replicas: []int{0}}},
			map[string]string{"cleanup.policy": "compact"},
		)
		require.Equal(t, "compact", describeTopicConfig(t, cluster, topic)["cleanup.policy"])

		topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
		_, err := topicService.Reconcile(context.Background())
		require.NoError(t, err)

		configs := describeTopicConfig(t, cluster, topic)
		assert.Equal(t, "delete", configs["cleanup.policy"])
		assert.Equal(t, "1", configs["min.insync.replicas"])
	})
}
