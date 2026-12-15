package client

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sigv4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testAccessKeyID     = "ACCESS_KEY"
	testSecretAccessKey = "SECRET_KEY"
)

var testSignTime = time.Date(2021, 10, 14, 13, 5, 0, 0, time.UTC)

type staticCredentialsProvider struct {
	credentials aws.Credentials
}

func (p staticCredentialsProvider) Retrieve(context.Context) (aws.Credentials, error) {
	return p.credentials, nil
}

func TestMSKIAMMechanism(t *testing.T) {
	tests := []struct {
		name        string
		ctx         func() context.Context
		shouldFail  bool
		expectedMap map[string]string
	}{
		{
			name: "with metadata",
			ctx: func() context.Context {
				return sasl.WithMetadata(context.Background(), &sasl.Metadata{
					Host: "localhost",
					Port: 9092,
				})
			},
			expectedMap: map[string]string{
				"version":             "2020_10_22",
				"action":              "kafka-cluster:Connect",
				"host":                "localhost",
				"user-agent":          mskIAMSignUserAgent,
				"x-amz-algorithm":     "AWS4-HMAC-SHA256",
				"x-amz-credential":    "ACCESS_KEY/20211014/us-east-1/kafka-cluster/aws4_request",
				"x-amz-date":          "20211014T130500Z",
				"x-amz-expires":       "300",
				"x-amz-signedheaders": "host",
				"x-amz-signature":     "6b8d25f9b45b9c7db9da855a49112d80379224153a27fd279c305a5b7940d1a7",
			},
		},
		{
			name: "without metadata",
			ctx: func() context.Context {
				return context.Background()
			},
			shouldFail: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mechanism := &mskIAMMechanism{
				Credentials: staticCredentialsProvider{
					credentials: aws.Credentials{
						AccessKeyID:     testAccessKeyID,
						SecretAccessKey: testSecretAccessKey,
					},
				},
				Signer:   sigv4.NewSigner(),
				Region:   "us-east-1",
				SignTime: testSignTime,
			}

			sess, auth, err := mechanism.Start(tt.ctx())
			if tt.shouldFail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			assert.Equal(t, mechanism, sess)

			expectedAuth, err := json.Marshal(tt.expectedMap)
			require.NoError(t, err)

			assert.True(t, bytes.Equal(expectedAuth, auth),
				"expected %s, got %s", expectedAuth, auth)
		})
	}
}
