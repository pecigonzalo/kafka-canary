package main

import (
	"os"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
)

func resetViper(t *testing.T) {
	t.Helper()
	viper.Reset()
	t.Cleanup(viper.Reset)
}

func TestParseConfigFileNotFound(t *testing.T) {
	resetViper(t)
	t.Chdir(t.TempDir())

	require.NoError(t, parseConfigFile())
}

func TestParseConfigFileInvalid(t *testing.T) {
	resetViper(t)
	dir := t.TempDir()
	t.Chdir(dir)
	require.NoError(t, os.WriteFile("config.yaml", []byte("level: [invalid"), 0o600))

	require.Error(t, parseConfigFile())
}

func TestConfigPrecedence(t *testing.T) {
	resetViper(t)
	dir := t.TempDir()
	t.Chdir(dir)
	configFile := `level: warn
output: console
canary:
  topic: file-topic
  reconcile-interval: 15s
kafka:
  broker-addrs:
    - file-broker:9092
`
	require.NoError(t, os.WriteFile("config.yaml", []byte(configFile), 0o600))
	t.Setenv("KAFKA_CANARY_LEVEL", "debug")
	t.Setenv("KAFKA_CANARY_CANARY_TOPIC", "env-topic")
	t.Setenv("KAFKA_CANARY_KAFKA_BROKER_ADDRS", "env-broker:9092")

	previousArgs := os.Args
	t.Cleanup(func() { os.Args = previousArgs })
	os.Args = []string{
		"kafka-canary",
		"--brokers", "flag-broker:9092",
		"--canary.client-id", "flag-client",
	}

	require.NoError(t, parseConfigFile())
	parseEnvVariables()
	flags := setupFlags()
	versionFlag := flags.BoolP("version", "v", false, "get version number")
	parseFlags(flags, versionFlag)

	config, err := unmarshalConfig()
	require.NoError(t, err)
	assert.Equal(t, "debug", config.Level)
	assert.Equal(t, "console", config.Output)
	assert.Equal(t, "env-topic", config.Canary.Topic)
	assert.Equal(t, 15*time.Second, config.Canary.ReconcileInterval)
	assert.Equal(t, []string{"flag-broker:9092"}, config.Kafka.BrokerAddrs)
	assert.Equal(t, "flag-client", config.Canary.ClientID)
	assert.Equal(t, 30*time.Second, config.ShutdownTimeout)
	assert.Equal(t, 9898, config.API.Port)
	require.NoError(t, config.Validate())
}

func validConfig() Config {
	return Config{
		ShutdownTimeout: 30 * time.Second,
		Canary: canary.Config{
			ReconcileInterval:   5 * time.Second,
			StatusCheckInterval: 30 * time.Second,
		},
		Kafka: client.ConnectorConfig{
			BrokerAddrs: []string{"broker:9092"},
		},
	}
}

func TestConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{name: "valid"},
		{name: "missing brokers", mutate: func(c *Config) { c.Kafka.BrokerAddrs = nil }, wantErr: true},
		{name: "empty broker", mutate: func(c *Config) { c.Kafka.BrokerAddrs = []string{" "} }, wantErr: true},
		{name: "zero shutdown timeout", mutate: func(c *Config) { c.ShutdownTimeout = 0 }, wantErr: true},
		{name: "negative reconcile interval", mutate: func(c *Config) { c.Canary.ReconcileInterval = -time.Second }, wantErr: true},
		{name: "zero status interval", mutate: func(c *Config) { c.Canary.StatusCheckInterval = 0 }, wantErr: true},
		{
			name: "invalid SASL mechanism",
			mutate: func(c *Config) {
				c.Kafka.SASL.Enabled = true
				c.Kafka.SASL.Mechanism = "invalid"
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := validConfig()
			if tt.mutate != nil {
				tt.mutate(&config)
			}
			err := config.Validate()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestUnmarshalConfigError(t *testing.T) {
	resetViper(t)
	dir := t.TempDir()
	t.Chdir(dir)
	configFile := "api:\n  port:\n    - not-an-int\n"
	require.NoError(t, os.WriteFile("config.yaml", []byte(configFile), 0o600))
	require.NoError(t, parseConfigFile())

	_, err := unmarshalConfig()
	require.Error(t, err)
}
