// Package workers defines an interface for canary workers and related implementations
package workers

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/services"
)

// Worker interface exposing main operations on canary workers
type Worker interface {
	Start(ctx context.Context) error
	Stop()
}

// CanaryManager defines the manager driving the different producer, consumer and topic services
type CanaryManager struct {
	canaryConfig         *canary.Config
	topicService         services.TopicService
	producerService      services.ProducerService
	consumerService      services.ConsumerService
	stop                 chan struct{}
	syncStop             sync.WaitGroup
	lastReconcileSuccess atomic.Int64
	logger               *zerolog.Logger
}

const defaultStatusCheckInterval = 30 * time.Second

// NewCanaryManager returns an instance of the canary manager worker.
func NewCanaryManager(canaryConfig canary.Config,
	topicService services.TopicService,
	producerService services.ProducerService,
	consumerService services.ConsumerService,
	logger *zerolog.Logger,
) *CanaryManager {
	cm := CanaryManager{
		canaryConfig:    &canaryConfig,
		topicService:    topicService,
		producerService: producerService,
		consumerService: consumerService,
		logger:          logger,
	}
	return &cm
}

// Start runs a first reconcile and starts a timer for periodic reconciling
func (cm *CanaryManager) Start(ctx context.Context) error {
	cm.logger.Info().Msg("Starting canary manager")

	if _, err := cm.topicService.Reconcile(ctx); err != nil {
		cm.logger.Error().Err(err).Msg("Error starting canary manager")
		return fmt.Errorf("initial reconcile: %w", err)
	}
	cm.markReconcileSuccess()

	cm.stop = make(chan struct{})
	cm.syncStop.Add(1)

	// consumer will subscribe to the topic so all partitions (even if we have less brokers)
	cm.consumerService.Consume(ctx)

	cm.logger.Info().Dur("interval", cm.canaryConfig.ReconcileInterval).Msg("Running reconciliation loop")
	ticker := time.NewTicker(cm.canaryConfig.ReconcileInterval)
	go func() {
		for {
			select {
			case <-ticker.C:
				cm.reconcile(ctx)
			case <-cm.stop:
				ticker.Stop()
				defer cm.syncStop.Done()
				cm.logger.Info().Msg("Stopping canary manager reconcile loop")
				return
			}
		}
	}()

	return nil
}

// Healthy reports whether the reconcile loop made progress recently.
func (cm *CanaryManager) Healthy() bool {
	last := cm.lastReconcileSuccess.Load()
	if last == 0 {
		return true
	}

	interval := cm.canaryConfig.StatusCheckInterval
	if interval <= 0 {
		interval = defaultStatusCheckInterval
	}

	return time.Since(time.Unix(0, last)) <= interval
}

func (cm *CanaryManager) markReconcileSuccess() {
	cm.lastReconcileSuccess.Store(time.Now().UnixNano())
}

// Stop stops the services and the reconcile timer
func (cm *CanaryManager) Stop() {
	cm.logger.Info().Msg("Stopping canary manager")

	// ask to stop the ticker reconcile loop and wait
	close(cm.stop)
	cm.syncStop.Wait()

	cm.producerService.Close()
	cm.consumerService.Close()
	cm.topicService.Close()

	cm.logger.Info().Msg("Canary manager closed")
}

func (cm *CanaryManager) reconcile(ctx context.Context) {
	cm.logger.Info().Msg("Canary manager reconcile")

	result, err := cm.topicService.Reconcile(ctx)
	if err != nil {
		cm.logger.Warn().Err(err).Msg("Error reconciling topic")
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, cm.canaryConfig.ReconcileInterval)
	defer cancel()
	// producer has to send to partitions assigned to brokers
	if err := cm.producerService.Send(sendCtx, result.Assignments); err != nil {
		cm.logger.Warn().Err(err).Msg("Error sending canary messages")
		return
	}
	cm.markReconcileSuccess()
}
