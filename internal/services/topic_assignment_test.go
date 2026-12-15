package services

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

func newAssignmentService() *topicService {
	logger := zerolog.Nop()
	return &topicService{logger: &logger}
}

func TestRequestAssignmentsUsesActualBrokerIDs(t *testing.T) {
	service := newAssignmentService()
	brokers := []client.BrokerInfo{
		{ID: 9},
		{ID: 0},
		{ID: 5},
	}

	assignments := service.requestAssignments(context.Background(), 0, brokers)

	require.Len(t, assignments, 3)
	assert.Equal(t, []client.PartitionAssignment{
		{ID: 0, Replicas: []int{0, 5, 9}},
		{ID: 1, Replicas: []int{5, 9, 0}},
		{ID: 2, Replicas: []int{9, 0, 5}},
	}, assignments)
}

func TestRequestAssignmentsRackAwareOrdering(t *testing.T) {
	service := newAssignmentService()
	brokers := []client.BrokerInfo{
		{ID: 3, Rack: "az-b"},
		{ID: 0, Rack: "az-a"},
		{ID: 2, Rack: "az-b"},
		{ID: 1, Rack: "az-a"},
	}

	assignments := service.requestAssignments(context.Background(), 0, brokers)

	require.Len(t, assignments, 4)
	assert.Equal(t, []int{0, 2, 1}, assignments[0].Replicas)
	assert.Equal(t, []int{2, 1, 3}, assignments[1].Replicas)
	assert.Equal(t, []int{1, 3, 0}, assignments[2].Replicas)
	assert.Equal(t, []int{3, 0, 2}, assignments[3].Replicas)
}

func TestRequestAssignmentsPartialRackUsesBrokerIDs(t *testing.T) {
	service := newAssignmentService()
	brokers := []client.BrokerInfo{
		{ID: 3, Rack: "az-b"},
		{ID: 1},
		{ID: 2, Rack: "az-c"},
	}

	assignments := service.requestAssignments(context.Background(), 0, brokers)

	require.Len(t, assignments, 3)
	assert.Equal(t, []int{1, 2, 3}, assignments[0].Replicas)
	assert.Equal(t, []int{2, 3, 1}, assignments[1].Replicas)
	assert.Equal(t, []int{3, 1, 2}, assignments[2].Replicas)
}

func TestRequestAssignmentsNoBrokers(t *testing.T) {
	service := newAssignmentService()

	assert.Empty(t, service.requestAssignments(context.Background(), 0, nil))
}
