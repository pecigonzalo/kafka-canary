package client

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/segmentio/kafka-go"
)

func TestNewProducerClient(t *testing.T) {
	type args struct {
		config ConnectorConfig
		topic  string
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
			},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewProducerClient(tt.args.config, tt.args.topic)
			tt.assertion(t, err)
		})
	}
}

func TestProducerClient_Write(t *testing.T) {
	message := mockGetMessage()
	messages := []Message{
		*message,
	}

	fakeWriteClient := &fakeKafkaWriterClient{
		writeMessages: func(context.Context, ...kafka.Message) error {
			return nil
		},
	}
	fakeWriteErrorClient := &fakeKafkaWriterClient{
		writeMessages: func(context.Context, ...kafka.Message) error {
			return errors.New("Some error")
		},
	}

	type fields struct {
		writer KafkaWriterClient
	}
	type args struct {
		ctx  context.Context
		msgs []Message
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{writer: fakeWriteClient},
			args:      args{context.Background(), messages},
			assertion: assert.NoError,
		},
		{
			name:      "Error",
			fields:    fields{writer: fakeWriteErrorClient},
			args:      args{context.Background(), messages},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ProducerClient{
				writer: tt.fields.writer,
			}
			tt.assertion(t, c.Write(tt.args.ctx, tt.args.msgs...))
		})
	}
}

func TestProducerClient_Close(t *testing.T) {
	fakeCloseClient := &fakeKafkaWriterClient{
		close: func() error {
			return nil
		},
	}
	fakeCloseErrorClient := &fakeKafkaWriterClient{
		close: func() error {
			return errors.New("Some error")
		},
	}

	type fields struct {
		writer KafkaWriterClient
	}
	tests := []struct {
		name      string
		fields    fields
		assertion assert.ErrorAssertionFunc
	}{
		{
			name:      "Default",
			fields:    fields{writer: fakeCloseClient},
			assertion: assert.NoError,
		},
		{
			name:      "Error",
			fields:    fields{writer: fakeCloseErrorClient},
			assertion: assert.Error,
		}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := ProducerClient{
				writer: tt.fields.writer,
			}
			tt.assertion(t, c.Close())
		})
	}
}
