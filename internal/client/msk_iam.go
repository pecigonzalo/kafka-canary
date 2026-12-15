package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sigv4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/segmentio/kafka-go/sasl"
)

// These constants come from https://github.com/aws/aws-msk-iam-auth#details and
// https://github.com/aws/aws-msk-iam-auth/blob/main/src/main/java/software/amazon/msk/auth/iam/internals/AWS4SignedPayloadGenerator.java.
const (
	mskIAMSignVersion      = "2020_10_22"
	mskIAMSignService      = "kafka-cluster"
	mskIAMSignAction       = "kafka-cluster:Connect"
	mskIAMSignVersionKey   = "version"
	mskIAMSignHostKey      = "host"
	mskIAMSignUserAgentKey = "user-agent"
	mskIAMSignActionKey    = "action"
	mskIAMQueryActionKey   = "Action"
	// SHA-256 of an empty payload.
	mskIAMEmptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

var mskIAMSignUserAgent = fmt.Sprintf("kafka-go/sasl/aws_msk_iam/%s", runtime.Version())

// mskIAMMechanism implements sasl.Mechanism for the AWS_MSK_IAM mechanism, based on the official java implementation:
// https://github.com/aws/aws-msk-iam-auth
type mskIAMMechanism struct {
	// The credentials provider to use when signing the request. Required.
	Credentials aws.CredentialsProvider
	// The SigV4 signer to use when signing the request. Required.
	Signer *sigv4.Signer
	// The region where the msk cluster is hosted, e.g. "us-east-1". Required.
	Region string
	// The time the request is planned for. Optional, defaults to time.Now() at time of authentication.
	SignTime time.Time
	// The duration for which the presigned request is active. Optional, defaults to 5 minutes.
	Expiry time.Duration
}

func (m *mskIAMMechanism) Name() string {
	return "AWS_MSK_IAM"
}

// Start produces the authentication values required for AWS_MSK_IAM.
func (m *mskIAMMechanism) Start(ctx context.Context) (sess sasl.StateMachine, ir []byte, err error) {
	saslMeta := sasl.MetadataFromContext(ctx)
	if saslMeta == nil {
		return nil, nil, errors.New("missing sasl metadata")
	}

	credentials, err := m.Credentials.Retrieve(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("retrieve AWS credentials: %w", err)
	}

	signTime := m.SignTime
	if signTime.IsZero() {
		signTime = time.Now()
	}

	expiry := m.Expiry
	if expiry == 0 {
		expiry = 5 * time.Minute
	}

	query := url.Values{
		mskIAMQueryActionKey: {mskIAMSignAction},
		"X-Amz-Expires":      {strconv.FormatInt(int64(expiry/time.Second), 10)},
	}

	signURL := url.URL{
		Scheme:   "kafka",
		Host:     saslMeta.Host,
		Path:     "/",
		RawQuery: query.Encode(),
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signURL.String(), nil)
	if err != nil {
		return nil, nil, err
	}

	signedURI, header, err := m.Signer.PresignHTTP(
		ctx,
		credentials,
		req,
		mskIAMEmptyPayloadHash,
		mskIAMSignService,
		m.Region,
		signTime,
	)
	if err != nil {
		return nil, nil, err
	}

	signedURL, err := url.Parse(signedURI)
	if err != nil {
		return nil, nil, err
	}

	signedMap := map[string]string{
		mskIAMSignVersionKey:   mskIAMSignVersion,
		mskIAMSignHostKey:      signURL.Host,
		mskIAMSignUserAgentKey: mskIAMSignUserAgent,
		mskIAMSignActionKey:    mskIAMSignAction,
	}
	// The protocol requires lowercase keys.
	for key, vals := range header {
		signedMap[strings.ToLower(key)] = vals[0]
	}
	for key, vals := range signedURL.Query() {
		signedMap[strings.ToLower(key)] = vals[0]
	}

	signedJSON, err := json.Marshal(signedMap)
	return m, signedJSON, err
}

func (m *mskIAMMechanism) Next(ctx context.Context, challenge []byte) (bool, []byte, error) {
	// After the initial step, the authentication is complete
	// kafka will return error if it rejected the credentials, so we'll only
	// arrive here on success.
	return true, nil, nil
}
