package signals

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeWorker struct {
	mu      sync.Mutex
	stopped bool
}

func (f *fakeWorker) Start(context.Context) error {
	return nil
}

func (f *fakeWorker) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.stopped = true
}

func (f *fakeWorker) isStopped() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.stopped
}

func TestShutdownGraceful(t *testing.T) {
	logger := zerolog.Nop()
	shutdown, err := NewShutdown(time.Second, &logger)
	require.NoError(t, err)
	shutdown.readinessDelay = 0

	worker := &fakeWorker{}
	healthy := int32(1)
	ready := int32(1)
	stopCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		shutdown.Graceful(stopCh, nil, worker, &healthy, &ready)
		close(done)
	}()

	close(stopCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("graceful shutdown did not finish")
	}

	assert.Equal(t, int32(0), healthy)
	assert.Equal(t, int32(0), ready)
	assert.True(t, worker.isStopped())
}

type blockingWorker struct {
	release chan struct{}
}

func (f *blockingWorker) Start(context.Context) error {
	return nil
}

func (f *blockingWorker) Stop() {
	<-f.release
}

func TestShutdownGracefulTimeout(t *testing.T) {
	logger := zerolog.Nop()
	shutdown, err := NewShutdown(50*time.Millisecond, &logger)
	require.NoError(t, err)
	shutdown.readinessDelay = 0

	worker := &blockingWorker{release: make(chan struct{})}
	healthy := int32(1)
	ready := int32(1)
	stopCh := make(chan struct{})
	done := make(chan struct{})
	start := time.Now()
	go func() {
		shutdown.Graceful(stopCh, nil, worker, &healthy, &ready)
		close(done)
	}()

	close(stopCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("graceful shutdown did not return at the timeout")
	}

	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, int32(0), healthy)
	assert.Equal(t, int32(0), ready)
	close(worker.release)
}

func TestSetupSignalHandler(t *testing.T) {
	t.Cleanup(func() {
		signal.Reset(shutdownSignals...)
		onlyOneSignalHandler = make(chan struct{})
	})

	stopCh := SetupSignalHandler()
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGTERM))

	select {
	case <-stopCh:
	case <-time.After(time.Second):
		t.Fatal("signal handler did not close the stop channel")
	}
}
