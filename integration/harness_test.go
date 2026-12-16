package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	dc "github.com/ory/dockertest/v3/docker"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

const kafkaImageTag = "3.9.1"

type kafkaCluster struct {
	brokers     []string
	networkName string
	pool        *dockertest.Pool
	containers  []*dockertest.Resource
}

func (k *kafkaCluster) connectorConfig() client.ConnectorConfig {
	return client.ConnectorConfig{
		ClientID:    "kafka-canary-integration",
		BrokerAddrs: append([]string(nil), k.brokers...),
	}
}

func (k *kafkaCluster) stopBroker(t *testing.T, index int) {
	t.Helper()
	require.NoError(t, k.pool.Client.StopContainer(k.containers[index].Container.ID, 10))
}

func (k *kafkaCluster) startBroker(t *testing.T, index int) {
	t.Helper()
	require.NoError(t, k.pool.Client.StartContainer(k.containers[index].Container.ID, nil))
	k.waitForBroker(t, index)
}

func (k *kafkaCluster) waitForBroker(t *testing.T, index int) {
	t.Helper()
	address := k.brokers[index]
	k.pool.MaxWait = 90 * time.Second
	require.NoError(t, k.pool.Retry(func() error {
		conn, err := kafka.Dial("tcp", address)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		_, err = conn.ApiVersions()
		return err
	}))
}

func freeTCPPort(t *testing.T) int {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()

	return listener.Addr().(*net.TCPAddr).Port
}

type dockerConfig struct {
	CurrentContext string `json:"currentContext"`
}

type dockerContextMeta struct {
	Endpoints map[string]struct {
		Host string `json:"Host"`
	} `json:"Endpoints"`
}

func dockerEndpoint() string {
	if endpoint := os.Getenv("DOCKER_HOST"); endpoint != "" {
		return endpoint
	}

	configDir := os.Getenv("DOCKER_CONFIG")
	if configDir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		configDir = filepath.Join(home, ".docker")
	}

	configData, err := os.ReadFile(filepath.Join(configDir, "config.json"))
	if err != nil {
		return ""
	}
	var config dockerConfig
	if err := json.Unmarshal(configData, &config); err != nil {
		return ""
	}
	if config.CurrentContext == "" || config.CurrentContext == "default" {
		return ""
	}

	sum := sha256.Sum256([]byte(config.CurrentContext))
	metaPath := filepath.Join(configDir, "contexts", "meta", fmt.Sprintf("%x", sum), "meta.json")
	metaData, err := os.ReadFile(metaPath)
	if err != nil {
		return ""
	}
	var meta dockerContextMeta
	if err := json.Unmarshal(metaData, &meta); err != nil {
		return ""
	}

	return meta.Endpoints["docker"].Host
}

func useFreshMetrics(t *testing.T) {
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

func uniqueTopic() string {
	return fmt.Sprintf("kafka-canary-test-%d", time.Now().UnixNano())
}

func waitForTopicPartitions(t *testing.T, cluster *kafkaCluster, topic string, want int) {
	t.Helper()
	for _, address := range cluster.brokers {
		require.Eventually(t, func() bool {
			conn, err := kafka.Dial("tcp", address)
			if err != nil {
				return false
			}
			defer func() { _ = conn.Close() }()
			partitions, err := conn.ReadPartitions(topic)
			return err == nil && len(partitions) == want
		}, 10*time.Second, 100*time.Millisecond)
	}
}

func newAdmin(t *testing.T, cluster *kafkaCluster) *client.BrokerAdmin {
	t.Helper()
	admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
	require.NoError(t, err)
	return admin
}

func createTopic(
	t *testing.T,
	cluster *kafkaCluster,
	admin client.Admin,
	topic string,
	assignments []client.PartitionAssignment,
	configs map[string]string,
) {
	t.Helper()
	require.NoError(t, admin.CreateTopic(context.Background(), topic, assignments, configs))
	waitForTopicPartitions(t, cluster, topic, len(assignments))
}

func describeTopicConfig(t *testing.T, cluster *kafkaCluster, topic string) map[string]string {
	t.Helper()

	connector, err := client.NewConnector(cluster.connectorConfig())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := connector.KafkaClient.DescribeConfigs(ctx, &kafka.DescribeConfigsRequest{
		Resources: []kafka.DescribeConfigRequestResource{{
			ResourceType: kafka.ResourceTypeTopic,
			ResourceName: topic,
		}},
	})
	require.NoError(t, err)
	require.NotEmpty(t, resp.Resources)
	require.NoError(t, resp.Resources[0].Error)

	configs := make(map[string]string, len(resp.Resources[0].ConfigEntries))
	for _, entry := range resp.Resources[0].ConfigEntries {
		configs[entry.ConfigName] = entry.ConfigValue
	}
	return configs
}

func findMetric(name string, labels map[string]string) (*dto.Metric, bool) {
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return nil, false
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			matches := true
			for _, label := range metric.GetLabel() {
				if want, ok := labels[label.GetName()]; ok && want != label.GetValue() {
					matches = false
					break
				}
			}
			if matches {
				return metric, true
			}
		}
	}
	return nil, false
}

func counterValue(name string, labels map[string]string) (float64, bool) {
	metric, ok := findMetric(name, labels)
	if !ok || metric.Counter == nil {
		return 0, false
	}
	return metric.Counter.GetValue(), true
}

func histogramCount(name string, labels map[string]string) (uint64, bool) {
	metric, ok := findMetric(name, labels)
	if !ok || metric.Histogram == nil {
		return 0, false
	}
	return metric.Histogram.GetSampleCount(), true
}

func startKafka(t *testing.T) *kafkaCluster {
	t.Helper()
	return startKafkaCluster(t, 1)
}

func startKafkaCluster(t *testing.T, brokerCount int) *kafkaCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	pool, err := dockertest.NewPool(dockerEndpoint())
	require.NoError(t, err)
	require.NoError(t, pool.Client.Ping())
	pool.MaxWait = 90 * time.Second

	networkName := fmt.Sprintf("kafka-canary-test-%d", time.Now().UnixNano())
	network, err := pool.CreateNetwork(networkName)
	require.NoError(t, err)

	const (
		controllerPort = 29093
		internalPort   = 19092
	)
	voters := make([]string, brokerCount)
	for i := 0; i < brokerCount; i++ {
		voters[i] = fmt.Sprintf("%d@kafka-%d:%d", i, i, controllerPort)
	}

	cluster := &kafkaCluster{
		brokers:     make([]string, brokerCount),
		networkName: networkName,
		pool:        pool,
	}
	minISR := max(1, brokerCount-1)
	containers := make([]*dockertest.Resource, 0, brokerCount)
	t.Cleanup(func() {
		for _, container := range containers {
			if err := pool.Purge(container); err != nil {
				t.Logf("failed to purge Kafka container: %v", err)
			}
		}
		if err := pool.RemoveNetwork(network); err != nil {
			t.Logf("failed to remove Docker network: %v", err)
		}
	})

	for i := 0; i < brokerCount; i++ {
		hostPort := freeTCPPort(t)
		port := strconv.Itoa(hostPort)
		cluster.brokers[i] = "127.0.0.1:" + port
		container, err := pool.RunWithOptions(&dockertest.RunOptions{
			Hostname:     fmt.Sprintf("kafka-%d", i),
			NetworkID:    network.Network.ID,
			Repository:   "docker.io/apache/kafka",
			Tag:          kafkaImageTag,
			ExposedPorts: []string{port + "/tcp"},
			Env: []string{
				fmt.Sprintf("KAFKA_NODE_ID=%d", i),
				"KAFKA_PROCESS_ROLES=broker,controller",
				"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
				"KAFKA_CONTROLLER_QUORUM_VOTERS=" + strings.Join(voters, ","),
				fmt.Sprintf("KAFKA_LISTENERS=CONTROLLER://:%d,PLAINTEXT_HOST://:%s,PLAINTEXT://:%d", controllerPort, port, internalPort),
				fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT_HOST://localhost:%s,PLAINTEXT://kafka-%d:%d", port, i, internalPort),
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT",
				"KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
				"CLUSTER_ID=4L6g3nShT-eMCtK--X86sw",
				fmt.Sprintf("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=%d", brokerCount),
				fmt.Sprintf("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=%d", brokerCount),
				fmt.Sprintf("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=%d", minISR),
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
				"KAFKA_LOG_DIRS=/tmp/kraft-combined-logs",
			},
			PortBindings: map[dc.Port][]dc.PortBinding{
				dc.Port(port + "/tcp"): {{HostIP: "127.0.0.1", HostPort: port}},
			},
		})
		require.NoError(t, err)
		containers = append(containers, container)
	}
	cluster.containers = containers

	for _, address := range cluster.brokers {
		require.NoError(t, pool.Retry(func() error {
			conn, err := kafka.Dial("tcp", address)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close() }()
			_, err = conn.ApiVersions()
			return err
		}))
	}
	require.NoError(t, pool.Retry(func() error {
		admin, err := client.NewBrokerAdmin(cluster.connectorConfig())
		if err != nil {
			return err
		}
		brokers, err := admin.GetBrokers(context.Background())
		if err != nil {
			return err
		}
		if len(brokers) != brokerCount {
			return fmt.Errorf("expected %d brokers, got %d", brokerCount, len(brokers))
		}
		return nil
	}))

	return cluster
}
