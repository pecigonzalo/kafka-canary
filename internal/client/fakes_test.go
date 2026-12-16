package client

import (
	"context"

	"github.com/segmentio/kafka-go"
)

var (
	_ KafkaAdminClient  = (*fakeKafkaAdminClient)(nil)
	_ KafkaReaderClient = (*fakeKafkaReaderClient)(nil)
	_ KafkaWriterClient = (*fakeKafkaWriterClient)(nil)
)

type fakeKafkaAdminClient struct {
	metadata                    func(context.Context, *kafka.MetadataRequest) (*kafka.MetadataResponse, error)
	createTopics                func(context.Context, *kafka.CreateTopicsRequest) (*kafka.CreateTopicsResponse, error)
	incrementalAlterConfigs     func(context.Context, *kafka.IncrementalAlterConfigsRequest) (*kafka.IncrementalAlterConfigsResponse, error)
	createPartitions            func(context.Context, *kafka.CreatePartitionsRequest) (*kafka.CreatePartitionsResponse, error)
	alterPartitionReassignments func(context.Context, *kafka.AlterPartitionReassignmentsRequest) (*kafka.AlterPartitionReassignmentsResponse, error)
	electLeaders                func(context.Context, *kafka.ElectLeadersRequest) (*kafka.ElectLeadersResponse, error)
}

func (f *fakeKafkaAdminClient) Metadata(
	ctx context.Context,
	req *kafka.MetadataRequest,
) (*kafka.MetadataResponse, error) {
	if f.metadata == nil {
		panic("fakeKafkaAdminClient.Metadata called without a handler")
	}
	return f.metadata(ctx, req)
}

func (f *fakeKafkaAdminClient) CreateTopics(
	ctx context.Context,
	req *kafka.CreateTopicsRequest,
) (*kafka.CreateTopicsResponse, error) {
	if f.createTopics == nil {
		panic("fakeKafkaAdminClient.CreateTopics called without a handler")
	}
	return f.createTopics(ctx, req)
}

func (f *fakeKafkaAdminClient) IncrementalAlterConfigs(
	ctx context.Context,
	req *kafka.IncrementalAlterConfigsRequest,
) (*kafka.IncrementalAlterConfigsResponse, error) {
	if f.incrementalAlterConfigs == nil {
		panic("fakeKafkaAdminClient.IncrementalAlterConfigs called without a handler")
	}
	return f.incrementalAlterConfigs(ctx, req)
}

func (f *fakeKafkaAdminClient) CreatePartitions(
	ctx context.Context,
	req *kafka.CreatePartitionsRequest,
) (*kafka.CreatePartitionsResponse, error) {
	if f.createPartitions == nil {
		panic("fakeKafkaAdminClient.CreatePartitions called without a handler")
	}
	return f.createPartitions(ctx, req)
}

func (f *fakeKafkaAdminClient) AlterPartitionReassignments(
	ctx context.Context,
	req *kafka.AlterPartitionReassignmentsRequest,
) (*kafka.AlterPartitionReassignmentsResponse, error) {
	if f.alterPartitionReassignments == nil {
		panic("fakeKafkaAdminClient.AlterPartitionReassignments called without a handler")
	}
	return f.alterPartitionReassignments(ctx, req)
}

func (f *fakeKafkaAdminClient) ElectLeaders(
	ctx context.Context,
	req *kafka.ElectLeadersRequest,
) (*kafka.ElectLeadersResponse, error) {
	if f.electLeaders == nil {
		panic("fakeKafkaAdminClient.ElectLeaders called without a handler")
	}
	return f.electLeaders(ctx, req)
}

type fakeKafkaReaderClient struct {
	fetchMessage   func(context.Context) (kafka.Message, error)
	commitMessages func(context.Context, ...kafka.Message) error
	close          func() error
}

func (f *fakeKafkaReaderClient) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if f.fetchMessage == nil {
		panic("fakeKafkaReaderClient.FetchMessage called without a handler")
	}
	return f.fetchMessage(ctx)
}

func (f *fakeKafkaReaderClient) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	if f.commitMessages == nil {
		panic("fakeKafkaReaderClient.CommitMessages called without a handler")
	}
	return f.commitMessages(ctx, msgs...)
}

func (f *fakeKafkaReaderClient) Close() error {
	if f.close == nil {
		panic("fakeKafkaReaderClient.Close called without a handler")
	}
	return f.close()
}

type fakeKafkaWriterClient struct {
	writeMessages func(context.Context, ...kafka.Message) error
	close         func() error
}

func (f *fakeKafkaWriterClient) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	if f.writeMessages == nil {
		panic("fakeKafkaWriterClient.WriteMessages called without a handler")
	}
	return f.writeMessages(ctx, msgs...)
}

func (f *fakeKafkaWriterClient) Close() error {
	if f.close == nil {
		panic("fakeKafkaWriterClient.Close called without a handler")
	}
	return f.close()
}
