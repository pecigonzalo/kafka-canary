package signals

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/pecigonzalo/kafka-canary/internal/workers"
)

const defaultReadinessDelay = 3 * time.Second

type Shutdown struct {
	logger                *zerolog.Logger
	serverShutdownTimeout time.Duration
	readinessDelay        time.Duration
}

func NewShutdown(serverShutdownTimeout time.Duration, logger *zerolog.Logger) (*Shutdown, error) {
	srv := &Shutdown{
		logger:                logger,
		serverShutdownTimeout: serverShutdownTimeout,
		readinessDelay:        defaultReadinessDelay,
	}

	return srv, nil
}

func (s *Shutdown) Graceful(stopCh <-chan struct{}, httpServer *http.Server, canaryManager workers.Worker, healthy *int32, ready *int32) {
	// wait for SIGTERM or SIGINT
	<-stopCh
	ctx, cancel := context.WithTimeout(context.Background(), s.serverShutdownTimeout)
	defer cancel()

	// all calls to /healthz and /readyz will fail from now on
	atomic.StoreInt32(healthy, 0)
	atomic.StoreInt32(ready, 0)

	stopDone := make(chan struct{})
	go func() {
		s.logger.Info().Msg("Shutting down canary manager")
		canaryManager.Stop()
		close(stopDone)
	}()

	// wait for Kubernetes readiness probe to remove this instance from the load balancer
	// the readiness check interval must be lower than the timeout
	if s.readinessDelay > 0 {
		timer := time.NewTimer(s.readinessDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			s.logger.Warn().Msg("Shutdown timeout reached before readiness delay completed")
		}
	}

	select {
	case <-stopDone:
	case <-ctx.Done():
		s.logger.Error().Msg("Canary manager shutdown timed out")
	}

	s.logger.Info().
		Dur("timeout", s.serverShutdownTimeout).
		Msg("Shutting down HTTP/HTTPS server")

	// determine if the http server was started
	if httpServer != nil {
		if err := httpServer.Shutdown(ctx); err != nil {
			s.logger.Error().Err(err).Msg("HTTP server graceful shutdown failed")
		}
	}
}
