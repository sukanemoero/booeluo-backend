package main

import (
	"context"
	"errors"
	"log/slog"

	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	corecomparison "github.com/sukanemoero/booeluo-backend/internal/core/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	coreregions "github.com/sukanemoero/booeluo-backend/internal/core/regions"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/derivatives"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/comparison"
	"github.com/sukanemoero/booeluo-backend/internal/modules/contentrating"
	"github.com/sukanemoero/booeluo-backend/internal/modules/execution"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/regions"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semantic"
	"github.com/sukanemoero/booeluo-backend/internal/modules/vision"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// managedVisionRuntimes hosts every vision capability even when no profile
// exists at startup. A managed job selects the exact version in its plan;
// an optional legacy runtime continues serving its historical YAML pins.
func managedVisionRuntimes(ctx context.Context,cfg config.VisionConfig,pool *pgxpool.Pool,conn *natsjs.Conn,arts *artifactfs.Store,
	legacy *aiwire.Runtime,managed *aiwire.ManagedRuntime,integrated bool,gate *execution.DispatchGate,resolver *execution.SnapshotCredentialResolver,corePool *execution.CoreClientPool,opts worker.Options,log *slog.Logger)([]s4Runtime,error){
	profiles:=postgres.NewProfileStore(pool)
	attrs:=postgres.NewAttributesStore(pool)
	rs:=postgres.NewRegionStore(pool)
	cs:=postgres.NewComparisonStore(pool)
	ts:=postgres.NewTransferStore(pool)
	semanticStore:=postgres.NewSemanticStore(pool)
	mode:=coreregions.SelectionMode(cfg.RegionMode)
	policy:=coreregions.DefaultPolicy()
	policy.MaxRegions=min(policy.MaxRegions,jobs.P2V3MaxRegions)
	source:=func(rt *aiwire.Runtime)*derivatives.Source{
		return &derivatives.Source{Artifacts:attrs,Files:arts,Conditional:rt.Registry.AnalysisPreprocessing==content.AnalysisConditionalV2}
	}
	buildVision:=func(rt *aiwire.Runtime)(worker.Handler,error){
		b:=rt.Vision
		if b==nil{return nil,nil}
		c:=b.Config
		return vision.New(vision.Options{Profile:b.Profile,Revisions:attrs,Profiles:profiles,Derivatives:source(rt),
			Recognizer:b.Adapter,Commit:visionCommitter{semanticStore},Transfer:ts,Routing:c.Routing,Upstream:c.Routing.Upstream(),
			Price:c.Prices.Snapshot,Bounds:budget.FormatBounds("max_tokens",c.MaxTokens),Guard:b.Conn.Guard(),Log:log})
	}
	buildRating:=func(rt *aiwire.Runtime)(worker.Handler,error){
		b:=rt.ContentRating
		if b==nil{return nil,nil}
		c:=b.Config
		return contentrating.New(contentrating.Options{Profile:b.Profile,Profiles:profiles,Revisions:attrs,Derivatives:source(rt),
			Recognizer:b.Adapter,Transfer:ts,Guard:b.Conn.Guard(),Commit:ratingCommitter{semanticStore},
			Routing:c.Routing,Upstream:c.Routing.Upstream(),Price:c.Prices.Snapshot,Bounds:budget.FormatBounds("max_tokens",c.MaxTokens),Log:log})
	}
	buildRegions:=func(rt *aiwire.Runtime)(worker.Handler,error){
		b:=rt.Regions
		if b==nil{return nil,nil}
		c:=b.Config
		p:=b.Profile
		return regions.NewDetectHandler(regions.DetectOptions{Mode:mode,Policy:policy,Detector:b.Adapter,Profile:&p,
			Profiles:profiles,Revisions:attrs,Derivatives:source(rt),Classifications:rs,Transfer:ts,Guard:b.Conn.Guard(),
			Commit:rs,Routing:c.Routing,Upstream:c.Routing.Upstream(),Price:c.Prices.Snapshot,
			Bounds:budget.FormatBounds("max_regions",c.MaxRegions),Log:log})
	}
	buildCompare:=func(rt *aiwire.Runtime)(worker.Handler,error){
		b:=rt.Compare
		if b==nil{return nil,nil}
		c:=b.Config
		return comparison.NewPairHandler(comparison.PairOptions{Profile:b.Profile,Profiles:profiles,Revisions:attrs,Derivatives:source(rt),
			Transfer:ts,Comparer:b.Adapter,Guard:b.Conn.Guard(),Store:cs,Routing:c.Routing,Upstream:c.Routing.Upstream(),
			Price:c.Prices.Snapshot,Bounds:budget.FormatBounds("max_tokens",c.MaxTokens),Log:log})
	}
	var out []s4Runtime
	start:=func(name,health,durable string,h worker.Handler)error{
		src,err:=natsjs.NewPullConsumer(ctx,conn.JetStream(),natsjs.JobsStream,durable)
		if err!=nil{return err}
		rt,err:=worker.New(src,postgres.NewStepStore(pool),postgres.NewJobStore(pool),h,opts)
		if err!=nil{return err}
		out=append(out,s4Runtime{name:name,health:health,rt:rt})
		return nil
	}
	coreSource := func(conditional bool) *derivatives.Source {
		return &derivatives.Source{Artifacts: attrs, Files: arts, Conditional: conditional}
	}
	buildCoreHandler := func(step, binding string) aiwire.CoreBuildFunc {
		return func(ctx context.Context, snap federation.StoredSnapshot, creds map[string]federation.SecretMaterial, httpClient *http.Client) (worker.Handler, error) {
			rb, err := aiwire.ResolveSnapshotBinding(snap, binding, creds, httpClient, log)
			if err != nil {
				return nil, err
			}
			if corePool == nil {
				return nil, errors.New("Core transport unavailable")
			}
			if err := aiwire.BindCoreBudget(ctx, rb, corePool.Policy, aiwire.PostgresDeps(pool, log)); err != nil {
				return nil, err
			}
			switch step {
			case jobs.P2VisionStep:
				adapter, c, err := aiwire.BuildCoreVisionAdapter(rb)
				if err != nil {
					return nil, err
				}
				return vision.New(vision.Options{
					Profile: rb.Profile, Revisions: attrs, Profiles: profiles, Derivatives: coreSource(rb.ConditionalPreprocessing),
					Recognizer: adapter, Commit: visionCommitter{semanticStore}, Transfer: ts,
					Routing: c.Routing, Upstream: c.Routing.Upstream(), Price: c.Prices.Snapshot,
					Bounds: budget.FormatBounds("max_tokens", c.MaxTokens), Guard: rb.Guard, Log: log,
				})
			case jobs.P2ContentRatingStep:
				adapter, c, err := aiwire.BuildCoreContentRatingAdapter(rb)
				if err != nil {
					return nil, err
				}
				return contentrating.New(contentrating.Options{
					Profile: rb.Profile, Profiles: profiles, Revisions: attrs, Derivatives: coreSource(rb.ConditionalPreprocessing),
					Recognizer: adapter, Transfer: ts, Guard: rb.Guard, Commit: ratingCommitter{semanticStore},
					Routing: c.Routing, Upstream: c.Routing.Upstream(), Price: c.Prices.Snapshot,
					Bounds: budget.FormatBounds("max_tokens", c.MaxTokens), Log: log,
				})
			case jobs.P2RegionDetectStep:
				adapter, c, err := aiwire.BuildCoreRegionsAdapter(rb)
				if err != nil {
					return nil, err
				}
				p := rb.Profile
				return regions.NewDetectHandler(regions.DetectOptions{
					Mode: mode, Policy: policy, Detector: adapter, Profile: &p,
					Profiles: profiles, Revisions: attrs, Derivatives: coreSource(rb.ConditionalPreprocessing), Classifications: rs,
					Transfer: ts, Guard: rb.Guard, Commit: rs,
					Routing: c.Routing, Upstream: c.Routing.Upstream(), Price: c.Prices.Snapshot,
					Bounds: budget.FormatBounds("max_regions", c.MaxRegions), Log: log,
				})
			case jobs.P2ComparePairStep:
				adapter, c, err := aiwire.BuildCoreCompareAdapter(rb)
				if err != nil {
					return nil, err
				}
				return comparison.NewPairHandler(comparison.PairOptions{
					Profile: rb.Profile, Profiles: profiles, Revisions: attrs, Derivatives: coreSource(rb.ConditionalPreprocessing),
					Transfer: ts, Comparer: adapter, Guard: rb.Guard, Store: cs,
					Routing: c.Routing, Upstream: c.Routing.Upstream(), Price: c.Prices.Snapshot,
					Bounds: budget.FormatBounds("max_tokens", c.MaxTokens), Log: log,
				})
			default:
				return nil, errors.New("unsupported core vision step: " + step)
			}
		}
	}
	for _,v:=range []struct{
		step,binding,durable,health string
		build func(*aiwire.Runtime)(worker.Handler,error)
	}{
		{jobs.P2VisionStep,"vision",natsjs.VisionConsumer,"worker_slots",buildVision},
		{jobs.P2ContentRatingStep,"content_rating",natsjs.ContentRatingConsumer,"content_rating_slots",buildRating},
		{jobs.P2RegionDetectStep,"regions",natsjs.RegionDetectConsumer,"region_detect_slots",buildRegions},
		{jobs.P2ComparePairStep,"compare",natsjs.ComparePairConsumer,"compare_pair_slots",buildCompare},
	}{
		var old worker.Handler
		if legacy!=nil{
			var err error
			old,err=v.build(legacy)
			if err!=nil{return nil,err}
		}
		h := worker.Handler(&aiwire.ManagedStep{Name:v.step,Binding:v.binding,Runtime:managed,Legacy:old,Build:v.build})
		if gate != nil || integrated {
			h = &aiwire.CoreStep{
				Name: v.step, Binding: v.binding, Integrated: integrated,
				Gate: gate, Resolver: resolver, Pool: corePool,
				BuildCore: buildCoreHandler(v.step, v.binding), Next: h,
			}
		}
		if err:=start(v.step+"-runtime",v.health,v.durable,h);err!=nil{return nil,err}
	}
	search,err:=knowledgesvc.NewPostgres(pool,knowledgesvc.Ports{},semantic.DefaultPolicy(),graph.Options{})
	if err!=nil{return nil,err}
	// compare_select is local-only. Derive the retrieval space from the
	// actual pinned job vector, never the latest default in the registry.
	sh:=&pinnedCompareSelect{vectors:postgres.NewVectorStore(pool),options:comparison.SelectOptions{
		Mode:mode,MaxPairs:jobs.P2V3MaxComparePairs,Revisions:attrs,Classifications:rs,Store:cs,Log:log},
		search:search,topK:cfg.CompareCandidates}
	if err:=start("compare-select-runtime","compare_select_slots",natsjs.CompareSelectConsumer,sh);err!=nil{return nil,err}
	return out,nil
}

type pinnedCompareSelect struct{
	vectors *postgres.VectorStore
	options comparison.SelectOptions
	search comparison.ImageSearcher
	topK int
}
func(h *pinnedCompareSelect)Step()string{return comparison.SelectStep}
func(h *pinnedCompareSelect)Handle(ctx context.Context,t worker.Task)(worker.Commit,error){
	o:=h.options
	// A missing vector is a normal not-selected outcome. Other database
	// failures retain the existing handler's retry semantics.
	v,err:=h.vectors.JobStepVector(ctx,t.Job,jobs.P2EmbedImageStep)
	if err!=nil{
		if !errors.Is(err,jobs.ErrNotFound){return nil,err}
		o.Candidates=noPinnedCandidates{}
	}else{
		o.Candidates=comparison.SearchSource{Search:h.search,SpaceID:v.SpaceID,TopK:h.topK}
	}
	selected,err:=comparison.NewSelectHandler(o)
	if err!=nil{return nil,err}
	return selected.Handle(ctx,t)
}
type noPinnedCandidates struct{}
func(noPinnedCandidates)Candidates(context.Context,content.RevisionRef,string)(string,[]corecomparison.Candidate,error){
	return "",nil,jobs.ErrNotFound
}
