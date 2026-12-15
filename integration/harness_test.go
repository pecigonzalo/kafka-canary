package integration_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	dc "github.com/ory/dockertest/v3/docker"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

const kafkaImageTag = "3.9.1"

type kafkaCluster struct {
	brokers []string
}

func (k *kafkaCluster) connectorConfig() client.ConnectorConfig {
	return client.ConnectorConfig{
		ClientID:    "kafka-canary-integration",
		BrokerAddrs: append([]string(nil), k.brokers...),
	}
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

func startKafka(t *testing.T) *kafkaCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	pool, err := dockertest.NewPool(dockerEndpoint())
	require.NoError(t, err)
	require.NoError(t, pool.Client.Ping())
	pool.MaxWait = 60 * time.Second

	hostPort := freeTCPPort(t)
	port := strconv.Itoa(hostPort)
	resource, err := pool.RunWithOptions(&dockertest.RunOptions{
		Hostname:     "kafka-0",
		Repository:   "docker.io/apache/kafka",
		Tag:          kafkaImageTag,
		ExposedPorts: []string{port + "/tcp"},
		Env: []string{
			"KAFKA_NODE_ID=1",
			"KAFKA_PROCESS_ROLES=broker,controller",
			"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093",
			fmt.Sprintf("KAFKA_LISTENERS=CONTROLLER://:29093,PLAINTEXT_HOST://:%s,PLAINTEXT://:19092", port),
			fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT_HOST://localhost:%s,PLAINTEXT://localhost:19092", port),
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
			"CLUSTER_ID=4L6g3nShT-eMCtK--X86sw",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
			"KAFKA_LOG_DIRS=/tmp/kraft-combined-logs",
		},
		PortBindings: map[dc.Port][]dc.PortBinding{
			dc.Port(port + "/tcp"): {{HostIP: "127.0.0.1", HostPort: port}},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := pool.Purge(resource); err != nil {
			t.Logf("failed to purge Kafka container: %v", err)
		}
	})

	cluster := &kafkaCluster{
		brokers: []string{"127.0.0.1:" + port},
	}
	require.NoError(t, pool.Retry(func() error {
		conn, err := kafka.Dial("tcp", cluster.brokers[0])
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		_, err = conn.ApiVersions()
		return err
	}))

	return cluster
}
