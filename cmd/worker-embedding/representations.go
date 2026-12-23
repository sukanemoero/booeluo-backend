package main

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/derivatives"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

type representationRuntime struct {
	name    string
	profile jobs.Profile
	runtime *worker.Runtime
}

func startRepresentations(ctx context.Context, pool *pgxpool.Pool, conn *natsjs.Conn, profiles *postgres.ProfileStore,
	prov *aiwire.Runtime, source *derivatives.Source, opts worker.Options, log *slog.Logger) ([]representationRuntime, error) {
	var out []representationRuntime
	vs := postgres.NewVectorStore(pool)
	for _, rep := range prov.Representations {
		step, err := rep.StepName()
		if err != nil {
			return nil, err
		}
		var consumer string
		switch step {
		case jobs.P2EmbedSemanticStep:
			consumer = natsjs.EmbedSemanticConsumer
		case jobs.P2EmbedAffectiveStep:
			consumer = natsjs.EmbedAffectiveConsumer
		case jobs.P2EmbedSubjectStep:
			consumer = natsjs.EmbedSubjectConsumer
		case jobs.P2EmbedRegionStep:
			consumer = natsjs.EmbedRegionConsumer
		case jobs.P2EmbedEnrichedStep:
			consumer = natsjs.EmbedEnrichedConsumer
		default:
			return nil, fmt.Errorf("unknown representation step %q", step)
		}
		if err := verifyProfile(ctx, profiles, rep.Profile); err != nil {
			return nil, err
		}
		sp, fp, err := vs.Space(ctx, rep.Space.ID)
		if err != nil {
			return nil, fmt.Errorf("representation space is not provisioned (run migrate): %w", err)
		}
		if sp.Fingerprint() != fp || fp != rep.Space.Fingerprint() {
			return nil, fmt.Errorf("%w: representation space fingerprint mismatch", jobs.ErrConflict)
		}
		m, err := vs.Member(ctx, sp.ID, rep.Profile.ID)
		if err != nil {
			return nil, err
		}
		scopes := slices.Clone(m.Scopes)
		want := slices.Clone(rep.Member.Scopes)
		slices.Sort(scopes)
		slices.Sort(want)
		if m.Role != rep.Member.Role || !slices.Equal(scopes, want) {
			return nil, fmt.Errorf("%w: representation space member mismatch", jobs.ErrConflict)
		}
		ec := rep.Config
		o := embedding.VectorOptions{StepName: step, Profile: rep.Profile, Space: sp,
			Revisions: postgres.NewAttributesStore(pool), Profiles: profiles, Embedder: rep.Adapter, Guard: rep.Conn.Guard(), Commit: vs,
			Transfer: postgres.NewTransferStore(pool), Reuse: vs,
			Routing: ec.Routing, Upstream: ec.Routing.Upstream(), Price: ec.Prices.Snapshot, Bounds: budget.FormatBounds("dimensions", ec.Dimensions), Log: log}
		sn := postgres.NewSemanticStore(pool).Evidence()
		switch rep.Name {
		case "semantic", "affective":
			o.InputBuilder = embedding.SnapshotBuilder{Name: rep.Name, Snapshots: sn}
		case "subject":
			o.BatchBuilder = embedding.SubjectBuilder{Snapshots: sn}
			o.BatchCommit = vs
		case "region":
			o.BatchBuilder = embedding.RegionBuilder{Regions: postgres.NewRegionStore(pool), Derivatives: source}
			o.BatchCommit = vs
		case "enriched":
			o.BatchBuilder = embedding.EnrichedBuilder{Snapshots: sn, Derivatives: source}
			o.BatchCommit = vs
		}
		handler, err := embedding.NewVectorHandler(o)
		if err != nil {
			return nil, err
		}
		src, err := natsjs.NewPullConsumer(ctx, conn.JetStream(), natsjs.JobsStream, consumer)
		if err != nil {
			return nil, err
		}
		rt, err := worker.New(src, postgres.NewStepStore(pool), postgres.NewJobStore(pool), handler, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, representationRuntime{name: rep.Name, profile: rep.Profile, runtime: rt})
	}
	return out, nil
}
