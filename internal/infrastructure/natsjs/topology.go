package natsjs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/messaging"
)

// Stream and consumer names of the JetStream topology.
const (
	JobsStream        = "IMAGEGRAPH_JOBS"
	EventsStream      = "IMAGEGRAPH_EVENTS"
	EmbeddingConsumer = "worker-embedding"
	// IngestionConsumer is the durable pull consumer of the P1 storage
	// plan's ingestion step (worker-ingestion).
	IngestionConsumer = "worker-ingestion"
	// MetadataConsumer is the durable pull consumer of the metadata step
	// (plans p1-storage-v2 and p1-metadata-refresh-v1; worker-metadata).
	MetadataConsumer = "worker-metadata"
)

// DuplicateWindow is the JetStream duplicate-detection window of the jobs
// stream. A republish of the same outbox row (same Nats-Msg-Id) within this
// window is acknowledged as a duplicate and not stored again. It must exceed
// the longest possible gap between two publishes of one row:
// max(config.MaxOutboxClaimTTL, config.MaxOutboxBackoffCap) +
// config.MaxOutboxPublishTimeout + config.MaxOutboxPollInterval + the
// relay's store timeout (a unit test enforces this). Republishes after the
// window (e.g. a manual replay) and broker redeliveries still reach
// consumers, which must be idempotent.
const DuplicateWindow = 10 * time.Minute

// JobsStreamConfig is the work-queue stream for dispatch messages. Each
// message is removed once a consumer acknowledges it; consumer filters must
// not overlap. DiscardNew rejects new publishes when the stream is full
// (the outbox row stays pending and is retried) instead of silently
// dropping undelivered work.
func JobsStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        JobsStream,
		Description: "imagegraph processing dispatch messages (work queue)",
		Subjects:    []string{messaging.JobsSubjectPrefix + "*"},
		Retention:   jetstream.WorkQueuePolicy,
		Storage:     jetstream.FileStorage,
		Discard:     jetstream.DiscardNew,
		MaxMsgs:     1_000_000,
		MaxBytes:    256 << 20,
		MaxAge:      7 * 24 * time.Hour,
		MaxMsgSize:  16 << 10,
		Duplicates:  DuplicateWindow,
		Replicas:    1,
		// Explicit values for every other behavior-relevant field, so
		// drift in any of them is detected.
		MaxMsgsPerSubject: -1,
		MaxConsumers:      -1,
		Compression:       jetstream.NoCompression,
	}
}

// EventsStreamConfig is the bounded stream for safe status notifications.
// It is not a source of truth: SSE replay reads committed PostgreSQL events.
func EventsStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        EventsStream,
		Description: "imagegraph processing status notifications (bounded, not authoritative)",
		Subjects:    []string{strings.TrimSuffix(messaging.EventsSubjectPrefix, ".") + ".>"},
		Retention:   jetstream.LimitsPolicy,
		Storage:     jetstream.FileStorage,
		Discard:     jetstream.DiscardOld,
		MaxMsgs:     1_000_000,
		MaxBytes:    256 << 20,
		MaxAge:      24 * time.Hour,
		MaxMsgSize:  16 << 10,
		Duplicates:  2 * time.Minute,
		Replicas:    1,

		MaxMsgsPerSubject: -1,
		MaxConsumers:      -1,
		Compression:       jetstream.NoCompression,
	}
}

// EmbeddingConsumerConfig is the durable pull consumer of embedding
// dispatches. MaxDeliver bounds broker redelivery; work whose deliveries are
// exhausted is recovered from database state by the Coordinator, never by
// the broker.
func EmbeddingConsumerConfig() jetstream.ConsumerConfig {
	return workerConsumerConfig(EmbeddingConsumer, "embedding worker dispatches", "embedding")
}

// IngestionConsumerConfig is the durable pull consumer of ingestion
// dispatches (plan p1-storage-v1). It has the same delivery contract as the
// embedding consumer, so the shared worker bounds apply to both; its filter
// does not overlap any other consumer's (the jobs stream is a work queue).
func IngestionConsumerConfig() jetstream.ConsumerConfig {
	return workerConsumerConfig(IngestionConsumer, "ingestion worker dispatches", "ingestion")
}

// MetadataConsumerConfig is the durable pull consumer of metadata
// dispatches (plans p1-storage-v2 and p1-metadata-refresh-v1), with the
// same delivery contract as the other worker consumers and a filter that
// overlaps none of them.
func MetadataConsumerConfig() jetstream.ConsumerConfig {
	return workerConsumerConfig(MetadataConsumer, "metadata worker dispatches", "metadata")
}

// AttributesConsumerConfig is the durable pull consumer of attributes
// dispatches (p2 role subject imagegraph.jobs.attributes; worker-attributes).
func AttributesConsumerConfig() jetstream.ConsumerConfig {
	cfg, _ := StepConsumerConfig(jobs.P2AttributesStep)
	return cfg
}

// workerConsumerConfig is the delivery contract of every worker consumer.
func workerConsumerConfig(durable, description, step string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:         durable,
		Description:     description,
		FilterSubject:   messaging.JobsSubject(step),
		DeliverPolicy:   jetstream.DeliverAllPolicy,
		AckPolicy:       jetstream.AckExplicitPolicy,
		AckWait:         60 * time.Second,
		MaxDeliver:      10,
		MaxAckPending:   64,
		MaxWaiting:      128,
		MaxRequestBatch: 64,
		// Bounds of a single pull request.
		MaxRequestExpires:  30 * time.Second,
		MaxRequestMaxBytes: 1 << 20,
		ReplayPolicy:       jetstream.ReplayInstantPolicy,
		Replicas:           1,
		// Explicit zero values compared by ConsumerDrift: full messages,
		// file storage, never removed for inactivity, not paused.
		HeadersOnly:       false,
		MemoryStorage:     false,
		InactiveThreshold: 0,
	}
}

// ConsumerSpec binds a consumer configuration to its stream.
type ConsumerSpec struct {
	Stream string
	Config jetstream.ConsumerConfig
}

// Topology is the complete set of streams and consumers to provision.
type Topology struct {
	Streams   []jetstream.StreamConfig
	Consumers []ConsumerSpec
}

// DefaultTopology returns the topology every role verifies and
// `migrate -provision-nats` creates: the jobs and events streams and one
// worker consumer per step (embedding, ingestion, metadata). A deployment
// provisioned before the ingestion or metadata consumer existed must run
// `migrate -provision-nats` again (it only adds the missing consumers).
func DefaultTopology() Topology {
	t := Topology{
		Streams: []jetstream.StreamConfig{JobsStreamConfig(), EventsStreamConfig()},
		Consumers: []ConsumerSpec{
			{Stream: JobsStream, Config: EmbeddingConsumerConfig()},
			{Stream: JobsStream, Config: IngestionConsumerConfig()},
			{Stream: JobsStream, Config: MetadataConsumerConfig()},
		},
	}
	// p2-semantic-v1 role subjects (topology_steps.go): a deployment
	// provisioned before them must run `migrate -provision-nats` again.
	t.Consumers = append(t.Consumers, p2Consumers()...)
	return t
}

// StreamForSubject returns the topology stream that captures subject.
func StreamForSubject(subject string) (string, bool) {
	if rest, ok := strings.CutPrefix(subject, messaging.JobsSubjectPrefix); ok && rest != "" && !strings.Contains(rest, ".") {
		return JobsStream, true
	}
	if rest, ok := strings.CutPrefix(subject, messaging.EventsSubjectPrefix); ok && rest != "" {
		return EventsStream, true
	}
	return "", false
}

// ErrIncompatible reports that an existing stream or consumer differs from
// the expected configuration. Provisioning never updates it silently; an
// operator must migrate it deliberately.
var ErrIncompatible = errors.New("natsjs: incompatible JetStream configuration")

// ErrMissing reports a stream or consumer that does not exist (verify mode).
var ErrMissing = errors.New("natsjs: JetStream resource missing")

// StreamDrift lists the managed fields in which got differs from want.
// Fields not managed by the topology (server defaults, runtime state) are
// ignored.
func StreamDrift(want, got jetstream.StreamConfig) []string {
	var d []string
	diff := func(field string, w, g any) {
		if fmt.Sprint(w) != fmt.Sprint(g) {
			d = append(d, fmt.Sprintf("%s: want %v, have %v", field, w, g))
		}
	}
	ws, gs := slices.Clone(want.Subjects), slices.Clone(got.Subjects)
	slices.Sort(ws)
	slices.Sort(gs)
	diff("subjects", ws, gs)
	diff("retention", want.Retention, got.Retention)
	diff("storage", want.Storage, got.Storage)
	diff("discard", want.Discard, got.Discard)
	diff("max_msgs", want.MaxMsgs, got.MaxMsgs)
	diff("max_bytes", want.MaxBytes, got.MaxBytes)
	diff("max_age", want.MaxAge, got.MaxAge)
	diff("max_msg_size", want.MaxMsgSize, got.MaxMsgSize)
	diff("duplicate_window", want.Duplicates, got.Duplicates)
	diff("replicas", max(want.Replicas, 1), max(got.Replicas, 1))
	diff("no_ack", want.NoAck, got.NoAck)
	diff("sealed", want.Sealed, got.Sealed)
	diff("mirror", want.Mirror != nil, got.Mirror != nil)
	diff("sources", len(want.Sources), len(got.Sources))
	diff("subject_transform", want.SubjectTransform != nil, got.SubjectTransform != nil)
	diff("republish", want.RePublish != nil, got.RePublish != nil)
	diff("max_msgs_per_subject", want.MaxMsgsPerSubject, got.MaxMsgsPerSubject)
	diff("discard_new_per_subject", want.DiscardNewPerSubject, got.DiscardNewPerSubject)
	diff("max_consumers", want.MaxConsumers, got.MaxConsumers)
	diff("compression", want.Compression, got.Compression)
	diff("placement", placement(want.Placement), placement(got.Placement))
	diff("allow_rollup_hdrs", want.AllowRollup, got.AllowRollup)
	diff("deny_delete", want.DenyDelete, got.DenyDelete)
	diff("deny_purge", want.DenyPurge, got.DenyPurge)
	diff("allow_direct", want.AllowDirect, got.AllowDirect)
	diff("mirror_direct", want.MirrorDirect, got.MirrorDirect)
	diff("allow_msg_ttl", want.AllowMsgTTL, got.AllowMsgTTL)
	diff("subject_delete_marker_ttl", want.SubjectDeleteMarkerTTL, got.SubjectDeleteMarkerTTL)
	diff("allow_msg_counter", want.AllowMsgCounter, got.AllowMsgCounter)
	diff("allow_atomic", want.AllowAtomicPublish, got.AllowAtomicPublish)
	diff("allow_msg_schedules", want.AllowMsgSchedules, got.AllowMsgSchedules)
	diff("allow_batched", want.AllowBatchPublish, got.AllowBatchPublish)
	return d
}

func placement(p *jetstream.Placement) string {
	if p == nil || (p.Cluster == "" && len(p.Tags) == 0) {
		return "none"
	}
	return fmt.Sprintf("cluster=%q tags=%v", p.Cluster, p.Tags)
}

// ConsumerDrift lists the managed fields in which got differs from want. A
// consumer paused until a future time is always drift.
func ConsumerDrift(want, got jetstream.ConsumerConfig) []string {
	return consumerDrift(want, got, time.Now())
}

func consumerDrift(want, got jetstream.ConsumerConfig, now time.Time) []string {
	var d []string
	diff := func(field string, w, g any) {
		if fmt.Sprint(w) != fmt.Sprint(g) {
			d = append(d, fmt.Sprintf("%s: want %v, have %v", field, w, g))
		}
	}
	diff("durable_name", want.Durable, got.Durable)
	diff("filter_subject", want.FilterSubject, got.FilterSubject)
	diff("filter_subjects", want.FilterSubjects, got.FilterSubjects)
	diff("deliver_policy", want.DeliverPolicy, got.DeliverPolicy)
	diff("ack_policy", want.AckPolicy, got.AckPolicy)
	diff("ack_wait", want.AckWait, got.AckWait)
	diff("max_deliver", want.MaxDeliver, got.MaxDeliver)
	diff("backoff", want.BackOff, got.BackOff)
	diff("max_ack_pending", want.MaxAckPending, got.MaxAckPending)
	diff("max_waiting", want.MaxWaiting, got.MaxWaiting)
	diff("max_batch", want.MaxRequestBatch, got.MaxRequestBatch)
	diff("replay_policy", want.ReplayPolicy, got.ReplayPolicy)
	diff("replicas", max(want.Replicas, 1), max(got.Replicas, 1))
	// A pull consumer has no deliver subject; a push consumer under the
	// same durable name is incompatible.
	diff("deliver_subject", want.DeliverSubject, got.DeliverSubject)
	diff("deliver_group", want.DeliverGroup, got.DeliverGroup)
	diff("headers_only", want.HeadersOnly, got.HeadersOnly)
	diff("mem_storage", want.MemoryStorage, got.MemoryStorage)
	diff("inactive_threshold", want.InactiveThreshold, got.InactiveThreshold)
	diff("max_expires", want.MaxRequestExpires, got.MaxRequestExpires)
	diff("max_bytes", want.MaxRequestMaxBytes, got.MaxRequestMaxBytes)
	diff("rate_limit_bps", want.RateLimit, got.RateLimit)
	diff("sample_freq", want.SampleFrequency, got.SampleFrequency)
	diff("opt_start_seq", want.OptStartSeq, got.OptStartSeq)
	diff("opt_start_time", want.OptStartTime != nil, got.OptStartTime != nil)
	diff("priority_policy", want.PriorityPolicy, got.PriorityPolicy)
	diff("priority_groups", want.PriorityGroups, got.PriorityGroups)
	diff("flow_control", want.FlowControl, got.FlowControl)
	diff("idle_heartbeat", want.IdleHeartbeat, got.IdleHeartbeat)
	if got.PauseUntil != nil && got.PauseUntil.After(now) {
		d = append(d, fmt.Sprintf("pause_until: want unpaused, have paused until %s", got.PauseUntil.UTC().Format(time.RFC3339)))
	}
	return d
}

// Provisioner creates or verifies a Topology.
type Provisioner struct {
	js  jetstream.JetStream
	log *slog.Logger
}

// NewProvisioner returns a Provisioner using js.
func NewProvisioner(js jetstream.JetStream, log *slog.Logger) *Provisioner {
	if log == nil {
		log = slog.Default()
	}
	return &Provisioner{js: js, log: log}
}

// Provision creates every missing stream and consumer of t, accepts
// existing ones whose managed fields match, and fails with ErrIncompatible
// (listing every difference) for drifted ones without changing them. It is
// idempotent and safe to run concurrently: a concurrent creation is
// re-checked like a pre-existing resource.
func (p *Provisioner) Provision(ctx context.Context, t Topology) error {
	return p.run(ctx, t, true)
}

// Verify checks t without creating anything: a missing resource fails with
// ErrMissing, a drifted one with ErrIncompatible.
func (p *Provisioner) Verify(ctx context.Context, t Topology) error {
	return p.run(ctx, t, false)
}

func (p *Provisioner) run(ctx context.Context, t Topology, create bool) error {
	var errs []error
	for _, want := range t.Streams {
		if err := p.stream(ctx, want, create); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		// Consumers depend on their streams.
		return errors.Join(errs...)
	}
	for _, c := range t.Consumers {
		if err := p.consumer(ctx, c, create); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *Provisioner) stream(ctx context.Context, want jetstream.StreamConfig, create bool) error {
	s, err := p.js.Stream(ctx, want.Name)
	created := false
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if !create {
			return fmt.Errorf("%w: stream %s", ErrMissing, want.Name)
		}
		s, err = p.js.CreateStream(ctx, want)
		created = err == nil
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			s, err = p.js.Stream(ctx, want.Name) // created concurrently
		}
	}
	if err != nil {
		return fmt.Errorf("natsjs: stream %s: %w", want.Name, err)
	}
	if drift := StreamDrift(want, s.CachedInfo().Config); len(drift) > 0 {
		return fmt.Errorf("%w: stream %s: %s", ErrIncompatible, want.Name, strings.Join(drift, "; "))
	}
	p.log.Info("jetstream stream ready", "stream", want.Name, "created", created)
	return nil
}

func (p *Provisioner) consumer(ctx context.Context, spec ConsumerSpec, create bool) error {
	want := spec.Config
	c, err := p.js.Consumer(ctx, spec.Stream, want.Durable)
	created := false
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		if !create {
			return fmt.Errorf("%w: consumer %s on stream %s", ErrMissing, want.Durable, spec.Stream)
		}
		c, err = p.js.CreateConsumer(ctx, spec.Stream, want)
		created = err == nil
		if errors.Is(err, jetstream.ErrConsumerExists) {
			c, err = p.js.Consumer(ctx, spec.Stream, want.Durable) // created concurrently
		}
	}
	if err != nil {
		return fmt.Errorf("natsjs: consumer %s on stream %s: %w", want.Durable, spec.Stream, err)
	}
	if drift := ConsumerDrift(want, c.CachedInfo().Config); len(drift) > 0 {
		return fmt.Errorf("%w: consumer %s on stream %s: %s", ErrIncompatible, want.Durable, spec.Stream, strings.Join(drift, "; "))
	}
	p.log.Info("jetstream consumer ready", "stream", spec.Stream, "consumer", want.Durable, "created", created)
	return nil
}
