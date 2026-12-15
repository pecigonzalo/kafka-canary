package integration_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

func TestIntegrationKafkaHarness(t *testing.T) {
	cluster := startKafka(t)

	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	brokers, err := admin.GetBrokers(context.Background())
	require.NoError(t, err)
	require.NotEmpty(t, brokers)
}
