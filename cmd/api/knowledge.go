package main

// Knowledge service wiring (integration C1): search, rerank, observations,
// snapshots, graph and Atlas routes (api.Stores.Knowledge). Without
// AI (providers.enabled) the service still serves image-origin search,
// snapshots and the graph; text search reports capability_unavailable and
// reranks fall back (or fail when required). With it, text queries are
// embedded by the pinned embedding profile and reranks use the pinned
// TEXT-ONLY reranker (owner decision: captions/tags only, never images),
// every call through the campaign budget gate.

import (
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
)

func knowledgeService(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, log *slog.Logger, managed ...*aiwire.ManagedRuntime) (*knowledgesvc.Facade, error) {
	var ports knowledgesvc.Ports
	if cfg.ProvidersEnabled() && (!cfg.Providers.Managed.Enabled || cfg.Providers.ConfigFile!="") {
		// The API opens only the connections of the capabilities it calls
		// itself (query embedding, text rerank), so it reads only their keys.
		prov, err := aiwire.Open(ctx, cfg.Providers, aiwire.PostgresDeps(pool, log), providers.ProfileEmbedding, providers.ProfileRerank)
		if err != nil {
			return nil, err
		}
		if prov.Embedding != nil || len(prov.Representations) > 0 {
			ports.QueryEmbedder = &aiwire.QueryEmbedder{B: prov.Embedding, Representations: prov.Representations}
		}
		if prov.Rerank != nil {
			ports.Reranker = &aiwire.TextReranker{B: prov.Rerank}
		}
		log.Info("knowledge provider ports enabled", "query_embedder", ports.QueryEmbedder != nil,
			"text_reranker", ports.Reranker != nil, "legacy_ledger", prov.Legacy())
	} else {
		log.Info("knowledge provider ports disabled (AI is disabled): text search unavailable, reranks fall back")
	}
	if len(managed)>0&&managed[0]!=nil{
        legacyEmbed,_:=ports.QueryEmbedder.(*aiwire.QueryEmbedder)
        legacyRerank,_:=ports.Reranker.(*aiwire.TextReranker)
        search:=&aiwire.ManagedSearch{Runtime:managed[0],LegacyEmbed:legacyEmbed,LegacyRerank:legacyRerank,Transfers:postgres.NewTransferStore(pool)}
        ports.QueryEmbedder,ports.Reranker=search,search
    }
    return knowledgesvc.NewPostgres(pool, ports, semantic.DefaultPolicy(), graph.Options{})
}
