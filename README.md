# Kafka Canary

This is a `kafka-go` implementation of [strimzi-canary](https://github.com/strimzi/strimzi-canary), with the goal of being independent of the Strimzi platform while taking inspiration from it.
The canary tool indicates whether Apache Kafka® clusters operate correctly. It creates a canary topic, periodically produces and consumes messages on the topic, and exposes Prometheus metrics for those operations.

## Motivation

The `kafka-go` library provides a better interface than `sarama`, which `strimzi-canary` uses, and it is easier to maintain. `strimzi-canary` goals are aligned with those of the Strimzi platform. The goal of this project is to provide a general canary implementation for Strimzi, DIY Kafka, AWS MSK, and other Kafka deployments.

## Status

Stable v1. Tests cover unit behavior, Kafka integration with real containers, binary and container lifecycle, and Helm chart rendering and schema validation.

## Requirements

- [Go](https://golang.org/doc/install) >= 1.26.7

### Optional

- [Nix](https://nixos.org/) with [Flakes](https://nixos.wiki/wiki/Flakes)

## Compatibility

- Kafka 3.9.x is covered by the integration suite. Newer Kafka versions are not validated yet.
- `kafka-go` 0.4.51 is used for Kafka protocol support.
- Configuration flags, environment variables, and YAML keys are stable within major version 1. Breaking configuration changes require a major release.
- Container images and Helm charts use semantic version tags that match the release tag.

## Quick start

Run the canary against a Kafka cluster:

```bash
go run ./cmd/kafka-canary --brokers localhost:9092
```

Or run the container image:

```bash
docker run --rm -p 9898:9898 ghcr.io/pecigonzalo/kafka-canary --brokers kafka:9092
```

The canary creates the `__kafka_canary` topic when it does not exist, reconciles its partitions with the cluster brokers, then produces and consumes one message per partition on each reconcile interval.

Check the service:

```bash
curl http://localhost:9898/healthz
curl http://localhost:9898/readyz
curl http://localhost:9898/metrics
```

## Configuration

The canary reads configuration from flags, environment variables, and a YAML configuration file. Flag values take precedence over environment variables, which take precedence over the configuration file, which takes precedence over defaults.

The binary reads `config.yaml` from `/etc/kafka-canary` and the current working directory.

### Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--brokers` | | Kafka broker addresses |
| `--host` | | Host to bind the HTTP server to |
| `--port` | `9898` | HTTP port |
| `--output` | `json` | Log output format, `console` or `json` |
| `--level` | `info` | Log level, `debug`, `info`, `warn`, `error`, `fatal`, or `panic` |
| `--shutdown-timeout` | `30s` | Graceful shutdown timeout |
| `--canary.topic` | `__kafka_canary` | Canary topic name |
| `--canary.client-id` | `kafka-canary` | Producer client ID |
| `--canary.consumer-group-id` | `kafka-canary-group` | Consumer group ID |
| `--canary.reconcile-interval` | `5s` | Topic reconciliation interval |
| `--canary.producer-latency-buckets` | `100,500,1000,1500,2000,4000,8000` | Producer latency histogram buckets in milliseconds |
| `--canary.endtoend-latency-buckets` | `100,500,1000,2000,8000,10000,12000,15000` | End-to-end latency histogram buckets in milliseconds |
| `--canary.status-check-interval` | `30s` | Health window for reconcile progress |
| `-v`, `--version` | `false` | Print the version and exit |

Configuration validation fails when Kafka broker addresses are missing, durations are not greater than zero, or SASL is enabled with an unsupported mechanism.

### Environment variables

Set the `KAFKA_CANARY_` prefix followed by the full configuration key, replacing `.` and `-` with `_`.

```bash
export KAFKA_CANARY_LEVEL=debug
export KAFKA_CANARY_OUTPUT=console
export KAFKA_CANARY_API_PORT=9898
export KAFKA_CANARY_CANARY_TOPIC=my_canary
export KAFKA_CANARY_KAFKA_BROKER_ADDRS=broker-a:9092
```

### Configuration file

```yaml
level: info
output: json
shutdown-timeout: 30s
api:
  port: 9898
canary:
  topic: __kafka_canary
  client-id: kafka-canary
  consumer-group-id: kafka-canary-group
  reconcile-interval: 5s
  status-check-interval: 30s
kafka:
  broker-addrs:
    - broker-a:9092
  tls:
    enabled: false
    ca-cert-path: /etc/kafka-canary/ca.crt
  sasl:
    enabled: true
    mechanism: scram-sha-512
    username: canary
    password: secret
```

SASL mechanisms are `aws-msk-iam`, `plain`, `scram-sha-256`, and `scram-sha-512`. The `aws-msk-iam` mechanism uses the default AWS credential chain and AWS region. TLS settings are `enabled`, `cert-path`, `key-path`, `ca-cert-path`, `server-name`, and `skip-verify`.

## Metrics and health

The HTTP server exposes `/metrics`, `/healthz`, and `/readyz` on the configured port.

Metrics use the `kafka_canary` namespace:

- `kafka_canary_records_produced_total` and `kafka_canary_records_produced_failed_total`
- `kafka_canary_records_produced_latency`
- `kafka_canary_records_consumed_total` and `kafka_canary_records_consumer_error_total`
- `kafka_canary_records_consumed_latency`
- `kafka_canary_topic_creation_failed_total`
- `kafka_canary_topic_describe_cluster_error_total` and `kafka_canary_topic_describe_error_total`
- `kafka_canary_topic_alter_assignments_error_total` and `kafka_canary_topic_alter_configuration_error_total`

## Helm

Install the chart from the OCI registry:

```bash
helm install kafka-canary oci://ghcr.io/pecigonzalo/charts/kafka-canary \
  --set 'env.KAFKA_CANARY_KAFKA_BROKER_ADDRS=broker-a:9092'
```

Set `env` for environment variables and `config` for the YAML configuration mounted at `/etc/kafka-canary/config.yaml`. To keep SASL credentials out of ConfigMaps and values, create a Secret containing `config.yaml` and set `existingSecret`, or create a Secret with `username` and `password` keys and set `saslCredentials.existingSecret` to inject them as environment variables.

The chart also configures the image, service, service account, security contexts, resource requests and limits, probes, termination grace period, and scheduling options. Enable `serviceMonitor.enabled` when the Prometheus Operator is installed, and enable `replicaCount` greater than one to render a PodDisruptionBudget.

## Operations

`/readyz` becomes ready after the initial Kafka reconciliation succeeds. `/healthz` fails when reconciliation makes no progress within `canary.status-check-interval`.

Alert examples:

- `increase(kafka_canary_records_produced_failed_total[5m]) > 0`
- `increase(kafka_canary_records_consumer_error_total[5m]) > 0`
- `increase(kafka_canary_topic_creation_failed_total[5m]) > 0`
- `histogram_quantile(0.95, sum by (le) (rate(kafka_canary_records_consumed_latency_bucket[5m]))) > 5000`

Runbook:

1. Check `/readyz` and `/healthz`.
2. Check logs for Kafka connection, topic reconciliation, and produce or consume errors.
3. Check broker connectivity, SASL or TLS configuration, and whether the canary topic exists.
4. Restart the pod to retry initial reconciliation when needed.
5. Roll back with `helm rollback kafka-canary <revision>` or pin the previous image tag.

Keep `replicaCount` at `1` unless multi-replica behavior is validated. Multiple replicas share the topic and consumer group, so every replica produces to all partitions while the group delivers each message to one replica.

## Development

```bash
make build
make test             # unit tests with -short and -race
make test-integration # Kafka integration tests, requires Docker
make lint
make generate
```

`make test` runs the fast unit suite. Slow Kafka integration tests live in `integration/` and skip when `testing.Short()` is true. Run them with `make test-integration`; they require Docker for the Kafka containers.

With Nix, run `nix develop` to enter the development shell.

## Releasing

1. Ensure the Tests workflow passes on `main`, including unit, integration, chart, and GoReleaser dry-run jobs.
2. Run local checks:

    ```bash
    make test
    make test-integration
    goreleaser check
    helm lint --strict charts/kafka-canary
    ```

3. Create and push a semantic version tag. Push only the tag and do not create the GitHub release in the UI.

    ```bash
    git tag v1.0.0
    git push origin v1.0.0
    ```

4. The Release workflow runs the full Tests validation and lint against the tag. Then GoReleaser creates or replaces the GitHub release notes, and the workflow publishes the container image and Helm chart to GHCR.
5. Verify the release artifacts, container tags, and chart version. Roll back with `helm rollback kafka-canary <revision>` or pin the previous image tag.

## Thanks

- [strimzi-canary](https://github.com/strimzi/strimzi-canary) - For the original idea and implementation
- [topicctl](https://github.com/segmentio/topicctl) - For the client implementation
