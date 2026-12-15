package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeTestCertificate(t *testing.T, dir string) (certPath, keyPath, caPath string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	caPath = filepath.Join(dir, "ca.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	require.NoError(t, os.WriteFile(certPath, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0o600))
	require.NoError(t, os.WriteFile(caPath, certPEM, 0o600))

	return certPath, keyPath, caPath
}

func TestNewConnectorSASLMechanisms(t *testing.T) {
	tests := []struct {
		name       string
		mechanism  SASLMechanism
		wantName   string
		configure  func(*testing.T)
		expectFail bool
	}{
		{name: "plain", mechanism: SASLMechanismPlain, wantName: "PLAIN"},
		{name: "scram-sha-256", mechanism: SASLMechanismScramSHA256, wantName: "SCRAM-SHA-256"},
		{name: "scram-sha-512", mechanism: SASLMechanismScramSHA512, wantName: "SCRAM-SHA-512"},
		{
			name:      "aws-msk-iam",
			mechanism: SASLMechanismAWSMSKIAM,
			wantName:  "AWS_MSK_IAM",
			configure: func(t *testing.T) {
				t.Setenv("AWS_REGION", "us-east-1")
				t.Setenv("AWS_ACCESS_KEY_ID", "test")
				t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
				t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			},
		},
		{name: "invalid", mechanism: "invalid", expectFail: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.configure != nil {
				tt.configure(t)
			}
			connector, err := NewConnector(ConnectorConfig{
				BrokerAddrs: []string{"broker:9092"},
				SASL: SASLConfig{
					Enabled:   true,
					Mechanism: tt.mechanism,
					Username:  "user",
					Password:  "pass",
				},
			})
			if tt.expectFail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			transport, ok := connector.KafkaClient.Transport.(*kafka.Transport)
			require.True(t, ok)
			require.NotNil(t, transport.SASL)
			assert.Equal(t, tt.wantName, transport.SASL.Name())
		})
	}
}

func TestNewConnectorAWSMSKIAMRequiresRegion(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "missing-config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "missing-credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	_, err := NewConnector(ConnectorConfig{
		BrokerAddrs: []string{"broker:9092"},
		SASL: SASLConfig{
			Enabled:   true,
			Mechanism: SASLMechanismAWSMSKIAM,
		},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AWS region is required")
}

func TestSASLNameToMechanism(t *testing.T) {
	tests := []struct {
		input   string
		want    SASLMechanism
		wantErr bool
	}{
		{input: "PLAIN", want: SASLMechanismPlain},
		{input: "scram_sha_256", want: SASLMechanismScramSHA256},
		{input: "SCRAM-SHA-512", want: SASLMechanismScramSHA512},
		{input: "AWS_MSK_IAM", want: SASLMechanismAWSMSKIAM},
		{input: "invalid", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, err := SASLNameToMechanism(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewConnectorTLS(t *testing.T) {
	certPath, keyPath, caPath := writeTestCertificate(t, t.TempDir())

	connector, err := NewConnector(ConnectorConfig{
		BrokerAddrs: []string{"broker:9092"},
		TLS: TLSConfig{
			Enabled:    true,
			CertPath:   certPath,
			KeyPath:    keyPath,
			CACertPath: caPath,
			ServerName: "localhost",
		},
	})
	require.NoError(t, err)
	require.NotNil(t, connector.Dialer.TLS)
	assert.Len(t, connector.Dialer.TLS.Certificates, 1)
	assert.NotNil(t, connector.Dialer.TLS.RootCAs)
	assert.Equal(t, "localhost", connector.Dialer.TLS.ServerName)
}

func TestNewConnectorTLSErrors(t *testing.T) {
	dir := t.TempDir()
	invalidCA := filepath.Join(dir, "invalid-ca.pem")
	require.NoError(t, os.WriteFile(invalidCA, []byte("not a certificate"), 0o600))

	tests := []struct {
		name   string
		config TLSConfig
	}{
		{
			name: "missing certificate",
			config: TLSConfig{
				Enabled:  true,
				CertPath: filepath.Join(dir, "missing-cert.pem"),
				KeyPath:  filepath.Join(dir, "missing-key.pem"),
			},
		},
		{
			name: "invalid CA",
			config: TLSConfig{
				Enabled:    true,
				CACertPath: invalidCA,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewConnector(ConnectorConfig{
				BrokerAddrs: []string{"broker:9092"},
				TLS:         tt.config,
			})
			require.Error(t, err)
		})
	}
}
