package main

import (
	"context"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

type ratingCommitter struct{ st *postgres.SemanticStore }

func (c ratingCommitter) CompleteObservations(ctx context.Context, l jobs.Lease, obs []contentrating.ObservationInput) error {
	in := make([]postgres.LinkedObservation, len(obs))
	for i, o := range obs {
		in[i] = postgres.LinkedObservation{Observation: o.Observation, Links: o.Links}
	}
	return c.st.CompleteObservations(ctx, l, in)
}

// The rating step owns a separate durable consumer, not a separate process.
func startContentRating(ctx context.Context, d s4Deps) (*s4Runtime, error) {
	b := d.prov.ContentRating
	if b == nil {
		return nil, nil
	}
	if err := verifyProfile(ctx, d.profiles, b.Profile); err != nil {
		return nil, err
	}
	cfg := b.Config
	h, err := contentrating.New(contentrating.Options{
		Profile: b.Profile, Profiles: d.profiles, Revisions: postgres.NewAttributesStore(d.pool),
		Derivatives: d.derivatives, Recognizer: b.Adapter, Transfer: postgres.NewTransferStore(d.pool),
		Guard: b.Conn.Guard(), Commit: ratingCommitter{postgres.NewSemanticStore(d.pool)},
		Routing: cfg.Routing, Upstream: cfg.Routing.Upstream(), Price: cfg.Prices.Snapshot,
		Bounds: budget.FormatBounds("max_tokens", cfg.MaxTokens), Log: d.log,
	})
	if err != nil {
		return nil, err
	}
	src, err := natsjs.NewPullConsumer(ctx, d.conn.JetStream(), natsjs.JobsStream, natsjs.ContentRatingConsumer)
	if err != nil {
		return nil, err
	}
	rt, err := worker.New(src, postgres.NewStepStore(d.pool), postgres.NewJobStore(d.pool), h, d.opts)
	if err != nil {
		return nil, err
	}
	d.log.Info("independent content rating enabled", "profile_id", b.Profile.ID, "model", b.Profile.Model)
	return &s4Runtime{name: "content-rating-runtime", health: "content_rating_slots", rt: rt}, nil
}
