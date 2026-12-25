package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/config"
	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/artifactfs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/derivatives"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
	"github.com/sukanemoero/booeluo-backend/internal/modules/aiwire"
	"github.com/sukanemoero/booeluo-backend/internal/modules/embedding"
	"github.com/sukanemoero/booeluo-backend/internal/modules/graph"
	"github.com/sukanemoero/booeluo-backend/internal/modules/knowledgesvc"
	"github.com/sukanemoero/booeluo-backend/internal/modules/semanticsteps"
	"github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

func startManagedP2(ctx context.Context,cfg *config.Config,pool *pgxpool.Pool,conn *natsjs.Conn,profiles *postgres.ProfileStore,
	opts worker.Options,log *slog.Logger)(*p2Runtimes,error){
	if err:=aiwire.CheckManagedRoutes(cfg);err!=nil{return nil,err}
	if cfg.Providers.ArtifactRoot==""{return nil,errors.New("providers.artifact_root is required when providers.managed.enabled is true (embed_image reads stored derivatives)")}
	if err:=config.CheckDir("providers.artifact_root",cfg.Providers.ArtifactRoot,"the derivative store written by worker-attributes");err!=nil{return nil,fmt.Errorf("open artifact root: %w",err)}
	managed,err:=aiwire.OpenManaged(cfg.Providers,pool,log)
	if err!=nil{return nil,err}
	if managed==nil{return nil,fmt.Errorf("managed runtime is disabled")}
	arts,err:=artifactfs.Open(cfg.Providers.ArtifactRoot)
	if err!=nil{managed.Close();return nil,err}
	out:=&p2Runtimes{arts:arts,managed:managed}
	fail:=func(err error)(*p2Runtimes,error){out.close();return nil,err}
	var legacy *aiwire.Runtime
	if cfg.Providers.ConfigFile!=""{
		legacy,err=aiwire.Open(ctx,cfg.Providers,aiwire.PostgresDeps(pool,log),providers.ProfileEmbedding)
		if err!=nil{return fail(err)}
		for _,p:=range legacy.Profiles(){if err:=verifyProfile(ctx,profiles,p);err!=nil{return fail(err)}}
		if legacy.Embedding!=nil{out.profile=legacy.Embedding.Profile}
	}
	vs:=postgres.NewVectorStore(pool)
	attrs:=postgres.NewAttributesStore(pool)
	steps:=postgres.NewStepStore(pool)
	ts:=postgres.NewTransferStore(pool)
	sn:=postgres.NewSemanticStore(pool).Evidence()
	build:=func(rt *aiwire.Runtime,step,name string)(worker.Handler,error){
		if rt==nil{return nil,nil}
		b:=rt.Embedding
		if name!=""{
			b=nil
			for i:=range rt.Representations{
				if rt.Representations[i].Name==name{b=&rt.Representations[i].EmbeddingBinding;break}
			}
		}
		if b==nil{return nil,nil}
		source:=&derivatives.Source{Artifacts:attrs,Files:arts,Conditional:rt.Registry.AnalysisPreprocessing==content.AnalysisConditionalV2}
		c:=b.Config
		o:=embedding.VectorOptions{StepName:step,Profile:b.Profile,Space:b.Space,Revisions:attrs,Profiles:profiles,
			Embedder:b.Adapter,Guard:b.Conn.Guard(),Commit:vs,Transfer:ts,
			Routing:c.Routing,Upstream:c.Routing.Upstream(),Price:c.Prices.Snapshot,Bounds:budget.FormatBounds("dimensions",c.Dimensions),Log:log}
		if name!=""{o.Reuse=vs}
		switch name{
		case "":o.Derivatives=source
		case "semantic","affective":o.InputBuilder=embedding.SnapshotBuilder{Name:name,Snapshots:sn}
		case "subject":o.BatchBuilder=embedding.SubjectBuilder{Snapshots:sn};o.BatchCommit=vs
		case "region":o.BatchBuilder=embedding.RegionBuilder{Regions:postgres.NewRegionStore(pool),Derivatives:source};o.BatchCommit=vs
		case "enriched":o.BatchBuilder=embedding.EnrichedBuilder{Snapshots:sn,Derivatives:source};o.BatchCommit=vs
		default:return nil,fmt.Errorf("unknown representation binding")
		}
		return embedding.NewVectorHandler(o)
	}
	start:=func(durable string,h worker.Handler)(*worker.Runtime,error){
		src,err:=natsjs.NewPullConsumer(ctx,conn.JetStream(),natsjs.JobsStream,durable)
		if err!=nil{return nil,err}
		return worker.New(src,steps,postgres.NewJobStore(pool),h,opts)
	}
	for _,v:=range []struct{step,name,binding,durable string}{
		{jobs.P2EmbedImageStep,"","embedding",natsjs.EmbedImageConsumer},
		{jobs.P2EmbedSemanticStep,"semantic","semantic",natsjs.EmbedSemanticConsumer},
		{jobs.P2EmbedAffectiveStep,"affective","affective",natsjs.EmbedAffectiveConsumer},
		{jobs.P2EmbedSubjectStep,"subject","subject",natsjs.EmbedSubjectConsumer},
		{jobs.P2EmbedRegionStep,"region","region_embedding",natsjs.EmbedRegionConsumer},
		{jobs.P2EmbedEnrichedStep,"enriched","enriched",natsjs.EmbedEnrichedConsumer},
	}{
		old,err:=build(legacy,v.step,v.name)
		if err!=nil{return fail(err)}
		h:=&aiwire.ManagedStep{Name:v.step,Binding:v.binding,Runtime:managed,Legacy:old,Build:func(rt *aiwire.Runtime)(worker.Handler,error){
			return build(rt,v.step,v.name)
		}}
		rt,err:=start(v.durable,h)
		if err!=nil{return fail(err)}
		if v.name==""{out.embed=rt}else{
			var p jobs.Profile
			if legacy!=nil{for _,rep:=range legacy.Representations{if rep.Name==v.name{p=rep.Profile;break}}}
			out.representations=append(out.representations,representationRuntime{name:v.name,profile:p,runtime:rt})
		}
	}
	ih:=&semanticsteps.IndexHandler{Vectors:vectorLookup{vs},Similarity:knowledgesvc.NewGraphService(pool,graph.Options{}),Complete:stepCompleter{steps},Log:log}
	out.index,err=start(natsjs.IndexConsumer,ih)
	if err!=nil{return fail(err)}
	return out,nil
}
