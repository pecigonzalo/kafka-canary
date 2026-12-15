package services

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/rs/zerolog"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
)

var (
	recordsProduced        *prometheus.CounterVec
	recordsProducedFailed  *prometheus.CounterVec
	recordsProducedLatency *prometheus.HistogramVec
)

type ProducerService interface {
	Send(context.Context, []int) error
	Close()
}

type producerService struct {
	client       client.Producer
	canaryConfig *canary.Config
	logger       *zerolog.Logger
	// index of the next message to send
	index atomic.Int64
}

func NewProducerService(client client.Producer, canaryConfig canary.Config, logger *zerolog.Logger) ProducerService {
	recordsProduced = promauto.NewCounterVec(prometheus.CounterOpts{
		Name:        "records_produced_total",
		Namespace:   metricsNamespace,
		Help:        "The total number of records produced",
		ConstLabels: prometheus.Labels{"clientid": canaryConfig.ClientID},
	}, []string{"partition"})

	recordsProducedFailed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name:        "records_produced_failed_total",
		Namespace:   metricsNamespace,
		Help:        "The total number of records failed to produce",
		ConstLabels: prometheus.Labels{"clientid": canaryConfig.ClientID},
	}, []string{"partition"})

	recordsProducedLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:        "records_produced_latency",
		Namespace:   metricsNamespace,
		Help:        "Records produced latency in milliseconds",
		Buckets:     canaryConfig.ProducerLatencyBuckets,
		ConstLabels: prometheus.Labels{"clientid": canaryConfig.ClientID},
	}, []string{"partition"})

	serviceLogger := logger.With().
		Str("canaryService", "producer").
		Str("topic", canaryConfig.Topic).
		Str("clientId", canaryConfig.ClientID).
		Logger()

	serviceLogger.Info().Msg("Created producer service writer")

	return &producerService{
		client:       client,
		canaryConfig: &canaryConfig,
		logger:       &serviceLogger,
	}
}

func (s *producerService) Send(ctx context.Context, partitionAssignments []int) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(partitionAssignments))

	for _, partition := range partitionAssignments {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()

			value := s.newCanaryMessage()
			msg := client.Message{
				Partition: partition,
				Value:     []byte(value.JSON()),
			}
			s.logger.Debug().
				Str("value", value.String()).
				Int("partition", partition).
				Msg("Sending message")
			partitionString := strconv.Itoa(partition)

			err := s.client.Write(ctx, msg)
			timestamp := time.Now().UnixMilli()
			recordsProduced.WithLabelValues(partitionString).Inc()

			if err != nil {
				recordsProducedFailed.WithLabelValues(partitionString).Inc()
				s.logger.Warn().Msgf("Error sending message: %v", err)
				errs <- fmt.Errorf("write to partition %d: %w", partition, err)
			} else {
				duration := timestamp - value.Timestamp
				recordsProducedLatency.WithLabelValues(partitionString).Observe(float64(duration))
				s.logger.Info().
					Int("partition", partition).
					Int64("duration", duration).
					Msg("Message sent")
			}
		}(partition)
	}
	wg.Wait()
	close(errs)

	var errList []error
	for err := range errs {
		errList = append(errList, err)
	}
	return errors.Join(errList...)
}

func (s *producerService) Close() {
	s.logger.Info().Msg("Service closing")
	err := s.client.Close()
	if err != nil {
		s.logger.Fatal().Err(err).Msg("Error closing the kafka producer")
	}
	s.logger.Info().Msg("Service closed")
}

func (s *producerService) newCanaryMessage() CanaryMessage {
	timestamp := time.Now().UnixMilli()
	cm := CanaryMessage{
		ProducerID: s.canaryConfig.ClientID,
		MessageID:  int(s.index.Add(1)),
		Timestamp:  timestamp,
	}
	return cm
}
