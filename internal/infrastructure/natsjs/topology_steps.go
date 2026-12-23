package natsjs

import (
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Durable pull consumers of the p2-semantic-v1 role subjects (S2 runtime).
// Each step has its own consumer with the shared worker delivery contract
// and a filter (imagegraph.jobs.<step>) that overlaps no other consumer's,
// so independent workers (worker-attributes, worker-vision, the real
// embedding worker, ...) plug in by fetching from their step's consumer.
const (
	VerifyStoredConsumer   = "worker-verify-stored"
	AttributesConsumer     = "worker-attributes"
	VisionConsumer         = "worker-vision"
	ContentRatingConsumer  = "worker-content-rating"
	EmbedImageConsumer     = "worker-embed-image"
	EmbedSemanticConsumer  = "worker-embed-semantic"
	EmbedAffectiveConsumer = "worker-embed-affective"
	EmbedSubjectConsumer   = "worker-embed-subject"
	EmbedRegionConsumer    = "worker-embed-region"
	EmbedEnrichedConsumer  = "worker-embed-enriched"
	IndexConsumer          = "worker-index"
	SnapshotConsumer       = "worker-snapshot"
	// p2-semantic-v3 region and comparison steps (S4); the children
	// (region_analyze, compare_pair) are dispatched on their own subjects.
	RegionDetectConsumer  = "worker-region-detect"
	RegionAnalyzeConsumer = "worker-region-analyze"
	CompareSelectConsumer = "worker-compare-select"
	ComparePairConsumer   = "worker-compare-pair"
)

// p2StepConsumers lists the p2 role subjects in a stable order.
var p2StepConsumers = []struct{ step, durable, description string }{
	{jobs.P2VerifyStoredStep, VerifyStoredConsumer, "verify_stored step dispatches"},
	{jobs.P2AttributesStep, AttributesConsumer, "attributes step dispatches"},
	{jobs.P2VisionStep, VisionConsumer, "vision step dispatches"},
	{jobs.P2ContentRatingStep, ContentRatingConsumer, "content_rating step dispatches"},
	{jobs.P2EmbedImageStep, EmbedImageConsumer, "embed_image step dispatches"},
	{jobs.P2EmbedSemanticStep, EmbedSemanticConsumer, "embed_semantic step dispatches"},
	{jobs.P2EmbedAffectiveStep, EmbedAffectiveConsumer, "embed_affective step dispatches"},
	{jobs.P2EmbedSubjectStep, EmbedSubjectConsumer, "embed_subject step dispatches"},
	{jobs.P2EmbedRegionStep, EmbedRegionConsumer, "embed_region step dispatches"},
	{jobs.P2EmbedEnrichedStep, EmbedEnrichedConsumer, "embed_enriched step dispatches"},
	{jobs.P2IndexStep, IndexConsumer, "index step dispatches"},
	{jobs.P2SnapshotStep, SnapshotConsumer, "snapshot step dispatches"},
	{jobs.P2RegionDetectStep, RegionDetectConsumer, "region_detect step dispatches"},
	{jobs.P2RegionAnalyzeStep, RegionAnalyzeConsumer, "region_analyze child step dispatches"},
	{jobs.P2CompareSelectStep, CompareSelectConsumer, "compare_select step dispatches"},
	{jobs.P2ComparePairStep, ComparePairConsumer, "compare_pair child step dispatches"},
}

// StepConsumerConfig returns the durable consumer of a step's dispatch
// subject (P0/P1 and p2 steps), or false for a step without a consumer.
func StepConsumerConfig(step string) (jetstream.ConsumerConfig, bool) {
	switch step {
	case jobs.P0EmbeddingStep:
		return EmbeddingConsumerConfig(), true
	case jobs.P1IngestionStep:
		return IngestionConsumerConfig(), true
	case jobs.P1MetadataStep:
		return MetadataConsumerConfig(), true
	}
	for _, c := range p2StepConsumers {
		if c.step == step {
			return workerConsumerConfig(c.durable, c.description, c.step), true
		}
	}
	return jetstream.ConsumerConfig{}, false
}

// p2Consumers returns the consumer specs of the p2 role subjects.
func p2Consumers() []ConsumerSpec {
	out := make([]ConsumerSpec, 0, len(p2StepConsumers))
	for _, c := range p2StepConsumers {
		cfg, _ := StepConsumerConfig(c.step)
		out = append(out, ConsumerSpec{Stream: JobsStream, Config: cfg})
	}
	return out
}
