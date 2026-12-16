package services

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
	"github.com/pecigonzalo/kafka-canary/internal/client/clienttest"
)

// Test_topicServiceMetrics tests the service expected metrics
// we can change the mocks freely, but not the test expectations
func Test_topicServiceMetrics(t *testing.T) {
	mockTopic := "fake-topic"

	topicCreationFailed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "topic_creation_failed_total",
	}, nil)
	describeClusterError = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "topic_describe_cluster_error_total",
	}, nil)
	describeTopicError = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "topic_describe_error_total",
	}, nil)
	alterTopicAssignmentsError = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "topic_alter_assignments_error_total",
	}, nil)
	alterTopicConfigurationError = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "topic_alter_configuration_error_total",
	}, nil)

	type fields struct {
		initialized  bool
		admin        *clienttest.Admin
		canaryConfig *canary.Config
		logger       *zerolog.Logger
	}
	type args struct {
		ctx context.Context
	}
	type metrics struct {
		name   string
		metric *prometheus.CounterVec
		value  int
	}

	tests := []struct {
		name    string
		fields  fields
		args    args
		admin   func() *clienttest.Admin
		metrics []metrics
	}{
		{
			name: "NoErrors",
			fields: fields{
				initialized:  false,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
						}, nil
					},
					GetTopicFunc: func(context.Context, string) (client.TopicInfo, error) {
						return client.TopicInfo{
							Name: mockTopic,
						}, nil
					},
					UpdateTopicConfigFunc: func(context.Context, string, map[string]string) error {
						return nil
					},
					AssignPartitionsFunc: func(context.Context, string, []client.PartitionAssignment) error {
						return nil
					},
					AddPartitionsFunc: func(context.Context, string, []client.PartitionAssignment) error {
						return nil
					},
					RunLeaderElectionFunc: func(context.Context, string, []int) error {
						return nil
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 0},
				{name: "describeClusterError", metric: describeClusterError, value: 0},
				{name: "describeTopicError", metric: describeTopicError, value: 0},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 0},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 0},
			},
		},
		{
			name: "TopicCreationFailed",
			fields: fields{
				initialized:  false,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
						}, nil
					},
					GetTopicFunc: func(context.Context, string) (client.TopicInfo, error) {
						return client.TopicInfo{}, kafka.UnknownTopicOrPartition
					},
					CreateTopicFunc: func(
						context.Context,
						string,
						[]client.PartitionAssignment,
						map[string]string,
					) error {
						return errors.New("Some error")
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 1},
				{name: "describeClusterError", metric: describeClusterError, value: 0},
				{name: "describeTopicError", metric: describeTopicError, value: 1},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 0},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 0},
			},
		},
		{
			name: "DescribeClusterError",
			fields: fields{
				initialized:  false,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
						}, errors.New("Some error")
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 0},
				{name: "describeClusterError", metric: describeClusterError, value: 1},
				{name: "describeTopicError", metric: describeTopicError, value: 0},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 0},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 0},
			},
		},
		{
			name: "DescribeTopicError",
			fields: fields{
				initialized:  false,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
						}, nil
					},
					GetTopicFunc: func(context.Context, string) (client.TopicInfo, error) {
						return client.TopicInfo{
							Name: mockTopic,
						}, errors.New("Some error")
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 0},
				{name: "describeClusterError", metric: describeClusterError, value: 0},
				{name: "describeTopicError", metric: describeTopicError, value: 1},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 0},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 0},
			},
		},
		{
			name: "AlterTopicAssignmentError",
			fields: fields{
				initialized:  true,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
							{ID: 2, Rack: "rack2"},
						}, nil
					},
					GetTopicFunc: func(context.Context, string) (client.TopicInfo, error) {
						return client.TopicInfo{
							Name: mockTopic,
							Partitions: []client.PartitionAssignment{{
								ID:       1,
								Leader:   0,
								Replicas: []int{},
							}},
						}, nil
					},
					AssignPartitionsFunc: func(context.Context, string, []client.PartitionAssignment) error {
						return errors.New("Some error")
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 0},
				{name: "describeClusterError", metric: describeClusterError, value: 0},
				{name: "describeTopicError", metric: describeTopicError, value: 0},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 1},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 0},
			},
		},
		{
			name: "AlterTopicConfigurationError",
			fields: fields{
				initialized:  false,
				canaryConfig: &canary.Config{},
				logger:       &zerolog.Logger{},
			},
			args: args{context.Background()},
			admin: func() *clienttest.Admin {
				return &clienttest.Admin{
					GetBrokersFunc: func(context.Context) ([]client.BrokerInfo, error) {
						return []client.BrokerInfo{
							{ID: 1, Rack: "rack1"},
							{ID: 2, Rack: "rack2"},
						}, nil
					},
					GetTopicFunc: func(context.Context, string) (client.TopicInfo, error) {
						return client.TopicInfo{
							Name: mockTopic,
							Partitions: []client.PartitionAssignment{{
								ID:       1,
								Leader:   0,
								Replicas: []int{},
							}},
						}, nil
					},
					UpdateTopicConfigFunc: func(context.Context, string, map[string]string) error {
						return errors.New("Some error")
					},
				}
			},
			metrics: []metrics{
				{name: "topicCreationFailed", metric: topicCreationFailed, value: 0},
				{name: "describeClusterError", metric: describeClusterError, value: 0},
				{name: "describeTopicError", metric: describeTopicError, value: 0},
				{name: "alterTopicAssignmentsError", metric: alterTopicAssignmentsError, value: 0},
				{name: "alterTopicConfigurationError", metric: alterTopicConfigurationError, value: 1},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.fields.admin = tt.admin()

			s := &topicService{
				initialized:  tt.fields.initialized,
				admin:        tt.fields.admin,
				canaryConfig: tt.fields.canaryConfig,
				logger:       tt.fields.logger,
			}

			_, _ = s.Reconcile(tt.args.ctx)
			for _, m := range tt.metrics {
				t.Run(m.name, func(t *testing.T) {
					count := testutil.CollectAndCount(m.metric)

					if m.value == 0 {
						assert.Equal(
							t, 0,
							count, "Unexpected number of metric vectors",
						)
						return
					}

					assert.Equal(
						t, 1,
						count, "Unexpected number of metric vectors",
					)

					assert.InDelta(t,
						float64(m.value),
						testutil.ToFloat64(m.metric),
						0,
					)

					// Reset metrics after each loop
					m.metric.Reset()
				})
			}
		})
	}

}
