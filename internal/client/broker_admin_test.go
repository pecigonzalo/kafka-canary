package client

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewBrokerAdmin(t *testing.T) {
	type args struct {
		config ConnectorConfig
	}
	tests := []struct {
		name      string
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			args:      args{ConnectorConfig{}},
			assertion: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewBrokerAdmin(tt.args.config)
			tt.assertion(t, err)
		})
	}
}

func TestBrokerAdmin_GetTopic(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		metadata: func(context.Context, *kafka.MetadataRequest) (*kafka.MetadataResponse, error) {
			return &kafka.MetadataResponse{
				Topics:  mockGetTopics(),
				Brokers: mockGetBrokers(),
			}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx  context.Context
		name string
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		want      TopicInfo
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args:   args{context.Background(), mockTopicName},
			want: TopicInfo{Name: mockTopicName, Partitions: []PartitionAssignment{
				{ID: 0, Replicas: []int{0, 1, 2}},
				{ID: 1, Replicas: []int{0, 1, 2}},
				{ID: 2, Replicas: []int{0, 1, 2}},
			}},
			assertion: assert.NoError,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			got, err := c.GetTopic(tt.args.ctx, tt.args.name)
			tt.assertion(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBrokerAdmin_CreateTopic(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		createTopics: func(context.Context, *kafka.CreateTopicsRequest) (*kafka.CreateTopicsResponse, error) {
			return &kafka.CreateTopicsResponse{}, nil
		},
	}
	fakeClientWithError := &fakeKafkaAdminClient{
		createTopics: func(context.Context, *kafka.CreateTopicsRequest) (*kafka.CreateTopicsResponse, error) {
			return &kafka.CreateTopicsResponse{
				Errors: map[string]error{mockTopicName: errors.New("Some error")},
			}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx         context.Context
		name        string
		assignments []PartitionAssignment
		configs     map[string]string
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args: args{context.Background(), mockTopicName,
				[]PartitionAssignment{
					{ID: 0, Replicas: []int{0, 1, 2}},
				},
				map[string]string{},
			},
			assertion: assert.NoError,
		},
		{
			name:      "CatchResponseError",
			fields:    fields{client: fakeClientWithError},
			args:      args{context.Background(), mockTopicName, []PartitionAssignment{}, map[string]string{}},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			tt.assertion(t, c.CreateTopic(tt.args.ctx, tt.args.name, tt.args.assignments, tt.args.configs))
		})
	}
}

func TestBrokerAdmin_UpdateTopicConfig(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		incrementalAlterConfigs: func(context.Context, *kafka.IncrementalAlterConfigsRequest) (*kafka.IncrementalAlterConfigsResponse, error) {
			return &kafka.IncrementalAlterConfigsResponse{}, nil
		},
	}
	fakeClientWithError := &fakeKafkaAdminClient{
		incrementalAlterConfigs: func(context.Context, *kafka.IncrementalAlterConfigsRequest) (*kafka.IncrementalAlterConfigsResponse, error) {
			return &kafka.IncrementalAlterConfigsResponse{
				Resources: []kafka.IncrementalAlterConfigsResponseResource{
					{Error: errors.New("Some error")},
				},
			}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx     context.Context
		name    string
		configs map[string]string
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args: args{context.Background(), mockTopicName, map[string]string{
				"this": "that",
			}},
			assertion: assert.NoError,
		},
		{
			name:   "CatchResponseError",
			fields: fields{client: fakeClientWithError},
			args: args{context.Background(), mockTopicName, map[string]string{
				"this": "that",
			}},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			tt.assertion(t, c.UpdateTopicConfig(tt.args.ctx, tt.args.name, tt.args.configs))
		})
	}
}

func TestBrokerAdmin_GetBrokers(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		metadata: func(context.Context, *kafka.MetadataRequest) (*kafka.MetadataResponse, error) {
			return &kafka.MetadataResponse{
				Topics:  mockGetTopics(),
				Brokers: mockGetBrokers(),
			}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx context.Context
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		want      []BrokerInfo
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args:   args{context.Background()},
			want: []BrokerInfo{
				{ID: 0, Rack: "rack1"},
				{ID: 1, Rack: "rack2"},
				{ID: 2, Rack: "rack3"},
			},
			assertion: assert.NoError,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			got, err := c.GetBrokers(tt.args.ctx)
			tt.assertion(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestBrokerAdmin_GetBrokersError(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		metadata: func(context.Context, *kafka.MetadataRequest) (*kafka.MetadataResponse, error) {
			return &kafka.MetadataResponse{}, errors.New("metadata failed")
		},
	}

	admin := &BrokerAdmin{client: fakeClient}
	brokers, err := admin.GetBrokers(context.Background())

	require.Error(t, err)
	assert.Empty(t, brokers)
}

func TestBrokerAdmin_AddPartitions(t *testing.T) {
	metadata := func(context.Context, *kafka.MetadataRequest) (*kafka.MetadataResponse, error) {
		return &kafka.MetadataResponse{
			Topics:  mockGetTopics(),
			Brokers: mockGetBrokers(),
		}, nil
	}
	fakeClient := &fakeKafkaAdminClient{
		metadata: metadata,
		createPartitions: func(context.Context, *kafka.CreatePartitionsRequest) (*kafka.CreatePartitionsResponse, error) {
			return &kafka.CreatePartitionsResponse{}, nil
		},
	}
	fakeClientWithError := &fakeKafkaAdminClient{
		metadata: metadata,
		createPartitions: func(context.Context, *kafka.CreatePartitionsRequest) (*kafka.CreatePartitionsResponse, error) {
			return &kafka.CreatePartitionsResponse{
				Errors: map[string]error{mockTopicName: errors.New("Some error")},
			}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx         context.Context
		name        string
		assignments []PartitionAssignment
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args: args{context.Background(), mockTopicName, []PartitionAssignment{
				{ID: 0, Replicas: []int{0, 1, 2}},
			}},
			assertion: assert.NoError,
		},
		{
			name:      "CatchResponseError",
			fields:    fields{client: fakeClientWithError},
			args:      args{context.Background(), mockTopicName, []PartitionAssignment{}},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			tt.assertion(t, c.AddPartitions(tt.args.ctx, tt.args.name, tt.args.assignments))
		})
	}
}

func TestBrokerAdmin_AssignPartitions(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		alterPartitionReassignments: func(context.Context, *kafka.AlterPartitionReassignmentsRequest) (*kafka.AlterPartitionReassignmentsResponse, error) {
			return &kafka.AlterPartitionReassignmentsResponse{}, nil
		},
	}
	fakeClientWithError := &fakeKafkaAdminClient{
		alterPartitionReassignments: func(context.Context, *kafka.AlterPartitionReassignmentsRequest) (*kafka.AlterPartitionReassignmentsResponse, error) {
			return &kafka.AlterPartitionReassignmentsResponse{Error: errors.New("Some error")}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx         context.Context
		name        string
		assignments []PartitionAssignment
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:   "Default",
			fields: fields{client: fakeClient},
			args: args{context.Background(), mockTopicName, []PartitionAssignment{
				{ID: 0, Replicas: []int{0, 1, 2}},
			}},
			assertion: assert.NoError,
		},
		{
			name:      "CatchResponseError",
			fields:    fields{client: fakeClientWithError},
			args:      args{context.Background(), mockTopicName, []PartitionAssignment{}},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			tt.assertion(t, c.AssignPartitions(tt.args.ctx, tt.args.name, tt.args.assignments))
		})
	}
}

func TestBrokerAdmin_RunLeaderElection(t *testing.T) {
	fakeClient := &fakeKafkaAdminClient{
		electLeaders: func(context.Context, *kafka.ElectLeadersRequest) (*kafka.ElectLeadersResponse, error) {
			return &kafka.ElectLeadersResponse{}, nil
		},
	}
	fakeClientWithError := &fakeKafkaAdminClient{
		electLeaders: func(context.Context, *kafka.ElectLeadersRequest) (*kafka.ElectLeadersResponse, error) {
			return &kafka.ElectLeadersResponse{Error: errors.New("Some error")}, nil
		},
	}

	type fields struct {
		client KafkaAdminClient
	}
	type args struct {
		ctx        context.Context
		name       string
		partitions []int
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{client: fakeClient},
			args:      args{context.Background(), mockTopicName, []int{0, 1, 2}},
			assertion: assert.NoError,
		},
		{
			name:      "CatchResponseError",
			fields:    fields{client: fakeClientWithError},
			args:      args{context.Background(), mockTopicName, []int{0, 1, 2}},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &BrokerAdmin{
				client: tt.fields.client,
			}
			tt.assertion(t, c.RunLeaderElection(tt.args.ctx, tt.args.name, tt.args.partitions))
		})
	}
}
