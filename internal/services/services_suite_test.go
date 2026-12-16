package services_test

import (
	"context"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"

	"github.com/pecigonzalo/kafka-canary/internal/canary"
	"github.com/pecigonzalo/kafka-canary/internal/client"
	"github.com/pecigonzalo/kafka-canary/internal/client/clienttest"
	"github.com/pecigonzalo/kafka-canary/internal/services"
)

func TestServices(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Services Suite")
}

var _ = Describe("Internal/Services", func() {
	var admin *clienttest.Admin
	var topicService services.TopicService

	BeforeEach(func() {
		admin = &clienttest.Admin{}
		topicService = services.NewTopicService(
			admin, canary.Config{}, &zerolog.Logger{},
		)
	})

	AfterEach(func() {
		prometheus.DefaultRegisterer = prometheus.NewRegistry()
	})

	Context("When topic does not exist", func() {
		BeforeEach(func() {
			admin.GetBrokersFunc = func(context.Context) ([]client.BrokerInfo, error) {
				return []client.BrokerInfo{
					{ID: 1, Rack: "rack1"},
					{ID: 2, Rack: "rack2"},
					{ID: 3, Rack: "rack3"},
				}, nil
			}
			admin.GetTopicFunc = func(context.Context, string) (client.TopicInfo, error) {
				return client.TopicInfo{}, kafka.UnknownTopicOrPartition
			}
		})
		It("should create the topic", func() {
			admin.CreateTopicFunc = func(
				context.Context,
				string,
				[]client.PartitionAssignment,
				map[string]string,
			) error {
				return nil
			}

			_, err := topicService.Reconcile(context.Background())

			Expect(err).NotTo(HaveOccurred())
			Expect(admin.Calls("CreateTopic")).To(Equal(1))
		})
	})
	Context("When topic exist", func() {
		BeforeEach(func() {
			admin.GetBrokersFunc = func(context.Context) ([]client.BrokerInfo, error) {
				return []client.BrokerInfo{
					{ID: 1, Rack: "rack1"},
					{ID: 2, Rack: "rack2"},
					{ID: 3, Rack: "rack3"},
				}, nil
			}
		})

		Context("and partitions match brokers", func() {
			BeforeEach(func() {
				admin.GetTopicFunc = func(context.Context, string) (client.TopicInfo, error) {
					return client.TopicInfo{
						Name: "fake-topic",
						Partitions: []client.PartitionAssignment{
							{
								ID:       0,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
							{
								ID:       1,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
							{
								ID:       2,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
						},
					}, nil
				}
			})

			It("reconcile the configuration", func() {
				admin.UpdateTopicConfigFunc = func(context.Context, string, map[string]string) error {
					return nil
				}

				_, err := topicService.Reconcile(context.Background())
				Expect(err).Should(BeNil())
				Expect(admin.Calls("UpdateTopicConfig")).To(Equal(1))
			})
		})
		Context("and partitions do not match brokers", func() {
			BeforeEach(func() {
				topicCalls := 0
				admin.GetTopicFunc = func(context.Context, string) (client.TopicInfo, error) {
					topicCalls++
					if topicCalls == 1 {
						return client.TopicInfo{
							Name: "fake-topic",
							Partitions: []client.PartitionAssignment{
								{
									ID:       0,
									Leader:   1,
									Replicas: []int{1, 2, 3},
								},
							},
						}, nil
					}
					return client.TopicInfo{
						Name: "fake-topic",
						Partitions: []client.PartitionAssignment{
							{
								ID:       0,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
							{
								ID:       1,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
							{
								ID:       2,
								Leader:   1,
								Replicas: []int{1, 2, 3},
							},
						},
					}, nil
				}

				admin.UpdateTopicConfigFunc = func(context.Context, string, map[string]string) error {
					return nil
				}
				admin.AssignPartitionsFunc = func(
					context.Context,
					string,
					[]client.PartitionAssignment,
				) error {
					return nil
				}
				admin.AddPartitionsFunc = func(
					context.Context,
					string,
					[]client.PartitionAssignment,
				) error {
					return nil
				}
				admin.RunLeaderElectionFunc = func(context.Context, string, []int) error {
					return nil
				}
			})
			It("Reconcile the topic", func() {
				got, err := topicService.Reconcile(context.Background())
				Expect(err).Should(BeNil())
				Expect(got).Should(Equal(services.TopicReconcileResult{
					Assignments: []int{0, 1, 2},
					Leaders: map[int]int{
						0: 1,
						1: 1,
						2: 1,
					},
					RefreshProducerMetadata: true,
				}))

				By("Reconciling the config")
				Expect(admin.Calls("UpdateTopicConfig")).To(Equal(1))

				By("Reconciling the partitions")
				Expect(admin.Calls("AssignPartitions")).To(Equal(1))
				Expect(admin.Calls("AddPartitions")).To(Equal(1))

				By("Running a leader election")
				Expect(admin.Calls("RunLeaderElection")).To(Equal(1))
			})
		})
	})
})
