// Package integration contains tests that run against real Kafka containers.
//
// The tests require Docker and start Kafka with ory/dockertest. They skip when
// go test runs with -short.
package integration
