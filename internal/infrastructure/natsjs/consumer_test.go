package natsjs

import (
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// The default topology provisions one pull consumer per worker step, with
// disjoint filters on the work-queue jobs stream and the same delivery
// contract.
func TestDefaultTopologyWorkerConsumers(t *testing.T) {
	topo := DefaultTopology()
	want := map[string]string{
		EmbeddingConsumer:  messaging.JobsSubject(jobs.P0EmbeddingStep),
		IngestionConsumer:  messaging.JobsSubject(jobs.P1IngestionStep),
		MetadataConsumer:   messaging.JobsSubject(jobs.P1MetadataStep),
		AttributesConsumer: messaging.JobsSubject(jobs.P2AttributesStep),
	}
	for _, c := range p2StepConsumers {
		want[c.durable] = messaging.JobsSubject(c.step)
	}
	var filters []string
	for _, c := range topo.Consumers {
		if c.Stream != JobsStream {
			t.Errorf("consumer %s on stream %s", c.Config.Durable, c.Stream)
		}
		if f, ok := want[c.Config.Durable]; !ok || c.Config.FilterSubject != f {
			t.Errorf("consumer %s filter %q", c.Config.Durable, c.Config.FilterSubject)
		}
		if slices.Contains(filters, c.Config.FilterSubject) {
			t.Errorf("overlapping filter %q", c.Config.FilterSubject)
		}
		filters = append(filters, c.Config.FilterSubject)
		if stream, ok := StreamForSubject(c.Config.FilterSubject); !ok || stream != JobsStream {
			t.Errorf("filter %q not captured by the jobs stream", c.Config.FilterSubject)
		}
	}
	if len(topo.Consumers) != len(want) {
		t.Fatalf("consumers %d, want %d", len(topo.Consumers), len(want))
	}
	// Same delivery contract apart from identity.
	e := EmbeddingConsumerConfig()
	others := []jetstream.ConsumerConfig{IngestionConsumerConfig(), MetadataConsumerConfig()}
	for _, c := range p2StepConsumers {
		cfg, ok := StepConsumerConfig(c.step)
		if !ok {
			t.Fatalf("no consumer for %s", c.step)
		}
		others = append(others, cfg)
	}
	for _, i := range others {
		name := i.Durable
		i.Durable, i.Description, i.FilterSubject = e.Durable, e.Description, e.FilterSubject
		if d := ConsumerDrift(e, i); len(d) != 0 {
			t.Fatalf("%s consumer contract differs: %v", name, d)
		}
	}
	if MetadataConsumerConfig().Durable != string(config.RoleWorkerMetadata) {
		t.Fatalf("metadata consumer %q is not named after its role", MetadataConsumerConfig().Durable)
	}
}

// The worker configuration bounds must stay consistent with every
// provisioned worker consumer (see config's worker bounds; the ingestion
// worker shares them).
func TestWorkerBoundsMatchConsumerContract(t *testing.T) {
	for _, c := range []jetstream.ConsumerConfig{EmbeddingConsumerConfig(), IngestionConsumerConfig(), MetadataConsumerConfig()} {
		t.Run(c.Durable, func(t *testing.T) { checkWorkerBounds(t, c) })
	}
}

func checkWorkerBounds(t *testing.T, c jetstream.ConsumerConfig) {
	if config.MaxWorkerConcurrency > c.MaxAckPending || config.MaxWorkerConcurrency > c.MaxRequestBatch {
		t.Fatalf("max worker concurrency %d exceeds MaxAckPending %d / MaxRequestBatch %d",
			config.MaxWorkerConcurrency, c.MaxAckPending, c.MaxRequestBatch)
	}
	if 2*config.MaxWorkerRenewInterval > c.AckWait {
		t.Fatalf("max renew interval %s must be at most half of AckWait %s", config.MaxWorkerRenewInterval, c.AckWait)
	}
	if config.MaxWorkerFetchMaxWait > c.MaxRequestExpires {
		t.Fatalf("max fetch wait %s exceeds MaxRequestExpires %s", config.MaxWorkerFetchMaxWait, c.MaxRequestExpires)
	}
	if config.WorkerConsumerAckWait != c.AckWait {
		t.Fatalf("config.WorkerConsumerAckWait %s != consumer AckWait %s", config.WorkerConsumerAckWait, c.AckWait)
	}
	if span := c.AckWait * 10; c.MaxDeliver != 10 || config.MaxWorkerHandlerTimeout > span {
		t.Fatalf("max handler timeout %s exceeds the redelivery span (AckWait x MaxDeliver %d)", config.MaxWorkerHandlerTimeout, c.MaxDeliver)
	}
}

func TestSafeReason(t *testing.T) {
	if got := safeReason(""); got != "terminated" {
		t.Fatalf("empty reason = %q", got)
	}
	if got := safeReason("bad\nline\x00"); strings.ContainsAny(got, "\n\x00") {
		t.Fatalf("control characters kept: %q", got)
	}
	long := strings.Repeat("é", 300)
	got := safeReason(long)
	if len(got) > maxTermReason || !utf8.ValidString(got) {
		t.Fatalf("long reason not bounded to valid UTF-8: %d bytes", len(got))
	}
	if got := safeReason("\xff\xfe"); !utf8.ValidString(got) {
		t.Fatalf("invalid UTF-8 kept: %q", got)
	}
}
