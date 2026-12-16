// Package clienttest provides hand-written test doubles for client interfaces.
package clienttest

import (
	"context"
	"sync"

	"github.com/pecigonzalo/kafka-canary/internal/client"
)

var _ client.Admin = (*Admin)(nil)

// Admin is a configurable fake implementation of client.Admin.
type Admin struct {
	GetTopicFunc          func(context.Context, string) (client.TopicInfo, error)
	CreateTopicFunc       func(context.Context, string, []client.PartitionAssignment, map[string]string) error
	UpdateTopicConfigFunc func(context.Context, string, map[string]string) error
	GetBrokersFunc        func(context.Context) ([]client.BrokerInfo, error)
	AddPartitionsFunc     func(context.Context, string, []client.PartitionAssignment) error
	AssignPartitionsFunc  func(context.Context, string, []client.PartitionAssignment) error
	RunLeaderElectionFunc func(context.Context, string, []int) error

	mu    sync.Mutex
	calls map[string]int
}

// GetTopic records a GetTopic call and delegates to GetTopicFunc when set.
func (a *Admin) GetTopic(ctx context.Context, name string) (client.TopicInfo, error) {
	a.record("GetTopic")
	if a.GetTopicFunc == nil {
		panic("clienttest.Admin.GetTopic called without a handler")
	}
	return a.GetTopicFunc(ctx, name)
}

// CreateTopic records a CreateTopic call and delegates to CreateTopicFunc when set.
func (a *Admin) CreateTopic(
	ctx context.Context,
	name string,
	assignments []client.PartitionAssignment,
	configs map[string]string,
) error {
	a.record("CreateTopic")
	if a.CreateTopicFunc == nil {
		panic("clienttest.Admin.CreateTopic called without a handler")
	}
	return a.CreateTopicFunc(ctx, name, assignments, configs)
}

// UpdateTopicConfig records an UpdateTopicConfig call and delegates to UpdateTopicConfigFunc when set.
func (a *Admin) UpdateTopicConfig(ctx context.Context, name string, configs map[string]string) error {
	a.record("UpdateTopicConfig")
	if a.UpdateTopicConfigFunc == nil {
		panic("clienttest.Admin.UpdateTopicConfig called without a handler")
	}
	return a.UpdateTopicConfigFunc(ctx, name, configs)
}

// GetBrokers records a GetBrokers call and delegates to GetBrokersFunc when set.
func (a *Admin) GetBrokers(ctx context.Context) ([]client.BrokerInfo, error) {
	a.record("GetBrokers")
	if a.GetBrokersFunc == nil {
		panic("clienttest.Admin.GetBrokers called without a handler")
	}
	return a.GetBrokersFunc(ctx)
}

// AddPartitions records an AddPartitions call and delegates to AddPartitionsFunc when set.
func (a *Admin) AddPartitions(
	ctx context.Context,
	name string,
	assignments []client.PartitionAssignment,
) error {
	a.record("AddPartitions")
	if a.AddPartitionsFunc == nil {
		panic("clienttest.Admin.AddPartitions called without a handler")
	}
	return a.AddPartitionsFunc(ctx, name, assignments)
}

// AssignPartitions records an AssignPartitions call and delegates to AssignPartitionsFunc when set.
func (a *Admin) AssignPartitions(
	ctx context.Context,
	name string,
	assignments []client.PartitionAssignment,
) error {
	a.record("AssignPartitions")
	if a.AssignPartitionsFunc == nil {
		panic("clienttest.Admin.AssignPartitions called without a handler")
	}
	return a.AssignPartitionsFunc(ctx, name, assignments)
}

// RunLeaderElection records a RunLeaderElection call and delegates to RunLeaderElectionFunc when set.
func (a *Admin) RunLeaderElection(ctx context.Context, name string, partitions []int) error {
	a.record("RunLeaderElection")
	if a.RunLeaderElectionFunc == nil {
		panic("clienttest.Admin.RunLeaderElection called without a handler")
	}
	return a.RunLeaderElectionFunc(ctx, name, partitions)
}

// Calls returns the number of calls recorded for method.
func (a *Admin) Calls(method string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls[method]
}

func (a *Admin) record(method string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.calls == nil {
		a.calls = make(map[string]int)
	}
	a.calls[method]++
}
