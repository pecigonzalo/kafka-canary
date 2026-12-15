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
	useFreshMetrics(t)
	topic := uniqueTopic()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)

	logger := zerolog.Nop()
	topicService := services.NewTopicService(admin, canary.Config{Topic: topic}, &logger)
	_, err = topicService.Reconcile(context.Background())
	require.NoError(t, err)
	waitForTopic(t, admin, topic)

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
	topicInfo, err := freshAdmin.GetTopic(context.Background(), topic)
	require.NoError(t, err)
	require.Len(t, topicInfo.Partitions, 3)
	for _, partition := range topicInfo.Partitions {
		assert.ElementsMatch(t, []int{1, 2, 3}, partition.Replicas)
	}

	useFreshMetrics(t)
	freshTopicService := services.NewTopicService(freshAdmin, canary.Config{Topic: topic}, &logger)
	result, err := freshTopicService.Reconcile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []int{0, 1, 2}, result.Assignments)
	assert.Len(t, result.Leaders, 3)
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
