package integration_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var consumedMetricPattern = regexp.MustCompile(`(?m)^kafka_canary_records_consumed_total\{[^}]*\} ([1-9][0-9]*(?:\.[0-9]+)?)$`)

func httpGet(url string) (int, string, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

func waitForLifecycleReady(t *testing.T, baseURL string) {
	t.Helper()

	require.Eventually(t, func() bool {
		healthCode, _, err := httpGet(baseURL + "/healthz")
		if err != nil || healthCode != http.StatusOK {
			return false
		}
		readyCode, _, err := httpGet(baseURL + "/readyz")
		return err == nil && readyCode == http.StatusOK
	}, 30*time.Second, 200*time.Millisecond)

	require.Eventually(t, func() bool {
		code, body, err := httpGet(baseURL + "/metrics")
		return err == nil && code == http.StatusOK && consumedMetricPattern.MatchString(body)
	}, 30*time.Second, 250*time.Millisecond)
}

func commonCanaryArgs(brokers, port, topic string) []string {
	return []string{
		"--host", "127.0.0.1",
		"--port", port,
		"--brokers", brokers,
		"--canary.topic", topic,
		"--canary.client-id", "lifecycle-it",
		"--canary.consumer-group-id", "lifecycle-it-group",
		"--canary.reconcile-interval", "200ms",
		"--level", "info",
		"--shutdown-timeout", "5s",
	}
}

func TestIntegrationBinaryLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cluster := startKafka(t)
	topic := uniqueTopic()
	httpPort := freeTCPPort(t)

	binPath := filepath.Join(t.TempDir(), "kafka-canary")
	build := exec.Command("go", "build", "-o", binPath, "./cmd/kafka-canary")
	build.Dir = ".."
	output, err := build.CombinedOutput()
	require.NoError(t, err, "build failed: %s", output)

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(binPath, commonCanaryArgs(cluster.brokers[0], fmt.Sprint(httpPort), topic)...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	waitForLifecycleReady(t, fmt.Sprintf("http://127.0.0.1:%d", httpPort))

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		require.NoError(t, err, "stdout=%s stderr=%s", stdout.String(), stderr.String())
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("binary did not exit after SIGTERM; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}

func TestIntegrationContainerLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cluster := startKafka(t)
	topic := uniqueTopic()
	httpPort := freeTCPPort(t)
	imageTag := fmt.Sprintf("kafka-canary-it:%d", time.Now().UnixNano())
	containerName := fmt.Sprintf("kafka-canary-it-%d", time.Now().UnixNano())

	build := exec.Command("docker", "build", "--quiet", "-t", imageTag, ".")
	build.Dir = ".."
	output, err := build.CombinedOutput()
	require.NoError(t, err, "docker build failed: %s", output)
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", containerName).Run()
		_ = exec.Command("docker", "rmi", imageTag).Run()
	})

	args := []string{
		"run", "-d", "--name", containerName,
		"--network", cluster.networkName,
		"-p", fmt.Sprintf("127.0.0.1:%d:9898", httpPort),
		imageTag,
		"--host", "0.0.0.0",
		"--port", "9898",
		"--brokers", "kafka-0:19092",
		"--canary.topic", topic,
		"--canary.client-id", "lifecycle-it",
		"--canary.consumer-group-id", "lifecycle-it-group",
		"--canary.reconcile-interval", "200ms",
		"--level", "info",
		"--shutdown-timeout", "5s",
	}
	run := exec.Command("docker", args...)
	runOutput, err := run.CombinedOutput()
	require.NoError(t, err, "docker run failed: %s", runOutput)

	waitForLifecycleReady(t, fmt.Sprintf("http://127.0.0.1:%d", httpPort))

	stop := exec.Command("docker", "stop", "-t", "20", containerName)
	stopOutput, err := stop.CombinedOutput()
	require.NoError(t, err, "docker stop failed: %s", stopOutput)
	inspect := exec.Command("docker", "inspect", "--format", "{{.State.ExitCode}}", containerName)
	exitCode, err := inspect.Output()
	require.NoError(t, err)
	assert.Equal(t, "0", strings.TrimSpace(string(exitCode)))
}
