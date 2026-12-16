package canary

import "time"

const (
	DefaultReconcileInterval   = 5 * time.Second
	DefaultStatusCheckInterval = 30 * time.Second
)

type Config struct {
	Topic                  string        `mapstructure:"topic"`
	ClientID               string        `mapstructure:"client-id"`
	ReconcileInterval      time.Duration `mapstructure:"reconcile-interval"`
	StatusCheckInterval    time.Duration `mapstructure:"status-check-interval"`
	ProducerLatencyBuckets []float64     `mapstructure:"producer-latency-buckets"`
	EndToEndLatencyBuckets []float64     `mapstructure:"endtoend-latency-buckets"`
	ConsumerGroupID        string        `mapstructure:"consumer-group-id"`
}
