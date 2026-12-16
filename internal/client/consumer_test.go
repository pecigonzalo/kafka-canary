package client

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
)

func TestNewConsumerClient(t *testing.T) {
	type args struct {
		config          ConnectorConfig
		topic           string
		consumerGroupID string
	}
	tests := []struct {
		name      string
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name: "Default",
			args: args{
				ConnectorConfig{BrokerAddrs: []string{"broker-1:9098"}},
				mockTopicName,
				"test-group",
			},
			assertion: assert.NoError,
		},
		{
			name: "BadMachanism",
			args: args{
				ConnectorConfig{
					BrokerAddrs: []string{"broker-1:9098"},
					SASL: SASLConfig{
						Enabled:   true,
						Mechanism: "INVALID",
					},
				},
				mockTopicName,
				"test-group",
			},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewConsumerClient(tt.args.config, tt.args.topic, tt.args.consumerGroupID)
			tt.assertion(t, err)
		})
	}
}

func TestConsumerClient_Fetch(t *testing.T) {
	kafkaMessage := mockGetKafkaMessage()

	fakeFetchClient := &fakeKafkaReaderClient{
		fetchMessage: func(context.Context) (kafka.Message, error) {
			return *kafkaMessage, nil
		},
	}
	fakeFetchErrorClient := &fakeKafkaReaderClient{
		fetchMessage: func(context.Context) (kafka.Message, error) {
			return kafka.Message{}, errors.New("Some error")
		},
	}

	type fields struct {
		reader KafkaReaderClient
	}
	type args struct {
		ctx context.Context
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		want      *Message
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{fakeFetchClient},
			args:      args{context.Background()},
			want:      mockGetMessage(),
			assertion: assert.NoError,
		},
		{
			name:      "Error",
			fields:    fields{fakeFetchErrorClient},
			args:      args{context.Background()},
			want:      nil,
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ConsumerClient{
				reader: tt.fields.reader,
			}
			got, err := c.Fetch(tt.args.ctx)
			tt.assertion(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestConsumerClient_Commit(t *testing.T) {
	message := mockGetMessage()
	messages := []*Message{
		message,
	}

	fakeCommitClient := &fakeKafkaReaderClient{
		commitMessages: func(context.Context, ...kafka.Message) error {
			return nil
		},
	}
	fakeCommitErrorClient := &fakeKafkaReaderClient{
		commitMessages: func(context.Context, ...kafka.Message) error {
			return errors.New("Some error")
		},
	}

	type fields struct {
		reader KafkaReaderClient
	}
	type args struct {
		ctx  context.Context
		msgs []*Message
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{fakeCommitClient},
			args:      args{context.Background(), messages},
			assertion: assert.NoError,
		},
		{
			name:      "Error",
			fields:    fields{fakeCommitErrorClient},
			args:      args{context.Background(), messages},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ConsumerClient{
				reader: tt.fields.reader,
			}
			tt.assertion(t, c.Commit(tt.args.ctx, tt.args.msgs...))
		})
	}
}

func TestConsumerClient_Close(t *testing.T) {
	fakeCloseClient := &fakeKafkaReaderClient{
		close: func() error {
			return nil
		},
	}
	fakeCloseErrorClient := &fakeKafkaReaderClient{
		close: func() error {
			return errors.New("Some error")
		},
	}

	type fields struct {
		reader KafkaReaderClient
	}
	tests := []struct {
		name      string
		fields    fields
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{fakeCloseClient},
			assertion: assert.NoError,
		},
		{
			name:      "Error",
			fields:    fields{fakeCloseErrorClient},
			assertion: assert.Error,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ConsumerClient{
				reader: tt.fields.reader,
			}
			tt.assertion(t, c.Close())
		})
	}
}
