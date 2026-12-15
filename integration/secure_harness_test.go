package integration_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ory/dockertest/v3"
	dc "github.com/ory/dockertest/v3/docker"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

const (
	secureAdminUser     = "admin"
	secureAdminPassword = "test-admin-password"
	secureContainerDir  = "/tmp/secure"
	secureContainerUID  = 1000
)

type secureKafkaCluster struct {
	address string
	caPath  string
}

func (s *secureKafkaCluster) connectorConfig(
	mechanism client.SASLMechanism,
	username string,
	password string,
) client.ConnectorConfig {
	return client.ConnectorConfig{
		ClientID:    "kafka-canary-secure-test",
		BrokerAddrs: []string{s.address},
		TLS: client.TLSConfig{
			Enabled:    true,
			CACertPath: s.caPath,
			ServerName: "localhost",
		},
		SASL: client.SASLConfig{
			Enabled:   true,
			Mechanism: mechanism,
			Username:  username,
			Password:  password,
		},
	}
}

func selfSignedCertificate(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 126))
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kafka-canary integration"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func secureKafkaFiles(t *testing.T, hostPort string) (*bytes.Reader, []byte) {
	t.Helper()

	certPEM, keyPEM := selfSignedCertificate(t)
	properties := strings.Join([]string{
		"process.roles=broker,controller",
		"node.id=1",
		"controller.quorum.voters=1@127.0.0.1:29093",
		"controller.listener.names=CONTROLLER",
		fmt.Sprintf("listeners=CONTROLLER://127.0.0.1:29093,SASL_SSL://:%s", hostPort),
		fmt.Sprintf("advertised.listeners=SASL_SSL://localhost:%s", hostPort),
		"listener.security.protocol.map=CONTROLLER:PLAINTEXT,SASL_SSL:SASL_SSL",
		"inter.broker.listener.name=SASL_SSL",
		"sasl.mechanism.inter.broker.protocol=PLAIN",
		"sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512",
		fmt.Sprintf(`listener.name.sasl_ssl.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="%s" password="%s" user_%s="%s";`,
			secureAdminUser, secureAdminPassword, secureAdminUser, secureAdminPassword),
		"listener.name.sasl_ssl.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;",
		"listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;",
		"ssl.keystore.type=PEM",
		"ssl.keystore.location=" + secureContainerDir + "/server.pem",
		"ssl.truststore.type=PEM",
		"ssl.truststore.location=" + secureContainerDir + "/cert.pem",
		"ssl.endpoint.identification.algorithm=",
		"log.dirs=/tmp/kraft-secure-logs",
		"offsets.topic.replication.factor=1",
		"transaction.state.log.replication.factor=1",
		"transaction.state.log.min.isr=1",
		"group.initial.rebalance.delay.ms=0",
		"",
	}, "\n")
	scram := fmt.Sprintf(
		"--add-scram 'SCRAM-SHA-256=[name=%[1]s,password=%[2]s]' --add-scram 'SCRAM-SHA-512=[name=%[1]s,password=%[2]s]'",
		secureAdminUser, secureAdminPassword,
	)
	script := fmt.Sprintf(`#!/bin/sh
set -e
/opt/kafka/bin/kafka-storage.sh format --ignore-formatted \
  --cluster-id 4L6g3nShT-eMCtK--X86sw \
  --config %[1]s/server.properties \
  %[2]s
exec /opt/kafka/bin/kafka-server-start.sh %[1]s/server.properties
`, secureContainerDir, scram)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	writeFile := func(name string, mode int64, data []byte) {
		t.Helper()
		require.NoError(t, tw.WriteHeader(&tar.Header{
			Name:     name,
			Mode:     mode,
			Size:     int64(len(data)),
			Uid:      secureContainerUID,
			Gid:      secureContainerUID,
			Typeflag: tar.TypeReg,
		}))
		_, err := tw.Write(data)
		require.NoError(t, err)
	}
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:     "secure/",
		Mode:     0o755,
		Uid:      secureContainerUID,
		Gid:      secureContainerUID,
		Typeflag: tar.TypeDir,
	}))
	writeFile("secure/start.sh", 0o700, []byte(script))
	writeFile("secure/server.properties", 0o600, []byte(properties))
	writeFile("secure/server.pem", 0o600, append(append([]byte{}, keyPEM...), certPEM...))
	writeFile("secure/cert.pem", 0o644, certPEM)
	require.NoError(t, tw.Close())

	return bytes.NewReader(buf.Bytes()), certPEM
}

func startSecureKafka(t *testing.T) *secureKafkaCluster {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	pool, err := dockertest.NewPool(dockerEndpoint())
	require.NoError(t, err)
	require.NoError(t, pool.Client.Ping())
	pool.MaxWait = 90 * time.Second

	hostPort := freeTCPPort(t)
	port := fmt.Sprint(hostPort)
	archive, certPEM := secureKafkaFiles(t, port)
	name := fmt.Sprintf("kafka-canary-secure-%d", time.Now().UnixNano())

	container, err := pool.Client.CreateContainer(dc.CreateContainerOptions{
		Name: name,
		Config: &dc.Config{
			Image:        "docker.io/apache/kafka:" + kafkaImageTag,
			Entrypoint:   []string{"/bin/sh", secureContainerDir + "/start.sh"},
			ExposedPorts: map[dc.Port]struct{}{dc.Port(port + "/tcp"): {}},
		},
		HostConfig: &dc.HostConfig{
			PortBindings: map[dc.Port][]dc.PortBinding{
				dc.Port(port + "/tcp"): {{HostIP: "127.0.0.1", HostPort: port}},
			},
		},
	})
	require.NoError(t, err)
	resource := &dockertest.Resource{Container: container}
	t.Cleanup(func() {
		if err := pool.Purge(resource); err != nil {
			t.Logf("failed to purge secure Kafka container: %v", err)
		}
	})
	require.NoError(t, pool.Client.UploadToContainer(container.ID, dc.UploadToContainerOptions{
		InputStream: archive,
		Path:        "/tmp",
	}))
	require.NoError(t, pool.Client.StartContainer(container.ID, nil))

	caPath := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(caPath, certPEM, 0o600))
	cluster := &secureKafkaCluster{
		address: "127.0.0.1:" + port,
		caPath:  caPath,
	}
	require.NoError(t, pool.Retry(func() error {
		admin, err := client.NewBrokerAdmin(cluster.connectorConfig(
			client.SASLMechanismPlain,
			secureAdminUser,
			secureAdminPassword,
		))
		if err != nil {
			return err
		}
		brokers, err := admin.GetBrokers(context.Background())
		if err != nil {
			return err
		}
		if len(brokers) == 0 {
			return fmt.Errorf("secure kafka returned no brokers")
		}
		return nil
	}))

	return cluster
}
