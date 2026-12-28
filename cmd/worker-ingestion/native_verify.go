package main

import (
    "context"
    "fmt"
    "log/slog"

    "github.com/sukanemoero/booeluo-backend/internal/core/config"
    corehealth "github.com/sukanemoero/booeluo-backend/internal/core/health"
    "github.com/sukanemoero/booeluo-backend/internal/core/lifecycle"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/natsjs"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
    "github.com/sukanemoero/booeluo-backend/internal/modules/pipeline"
    "github.com/sukanemoero/booeluo-backend/internal/runtime/health"
    "github.com/sukanemoero/booeluo-backend/internal/runtime/heartbeat"
    "github.com/sukanemoero/booeluo-backend/internal/runtime/worker"
)

// Native-only Core deployments use the existing verify_stored consumer and
// heartbeat role. They never initialize a Booru upload client, staging reader
// or scanner, or subscribe to the legacy ingestion dispatch stream.
func serveNativeVerify(ctx,startCtx context.Context,cfg *config.Config,log *slog.Logger,opts worker.Options,instanceID string,markRunning func())error{
    pc,err:=postgres.PoolConfig(cfg.Postgres,"booeluo-worker-ingestion")
    if err!=nil{return err}
    pool,err:=postgres.Connect(startCtx,pc)
    if err!=nil{return err}
    defer pool.Close()
    m,err:=postgres.NewMigrator(pool,cfg.Postgres.Schema,log)
    if err!=nil{return err}
    if err=m.Verify(startCtx);err!=nil{return fmt.Errorf("database schema not ready: %w",err)}
    plan,err:=cfg.RoutePlan()
    if err!=nil{return err}
    if err=postgres.NewRouteStore(pool).Ensure(startCtx,plan);err!=nil{return err}
    conn,err:=natsjs.Connect(startCtx,cfg.NATS,string(cfg.Role),log)
    if err!=nil{return err}
    defer conn.Close()
    if err=natsjs.NewProvisioner(conn.JetStream(),log).Verify(startCtx,natsjs.DefaultTopology());err!=nil{return err}
    src,err:=natsjs.NewPullConsumer(startCtx,conn.JetStream(),natsjs.JobsStream,natsjs.VerifyStoredConsumer)
    if err!=nil{return err}
    steps:=postgres.NewStepStore(pool)
    handler,err:=pipeline.NewVerifyStored(steps)
    if err!=nil{return err}
    rt,err:=worker.New(src,steps,postgres.NewJobStore(pool),handler,opts)
    if err!=nil{return err}
    schema,err:=postgres.NewSchemaCheck(pool,cfg.Postgres.Schema)
    if err!=nil{return err}
    liveAgg,readyAgg,err:=health.RoleAggregators(log,[]corehealth.Checker{
        corehealth.Progress("verify_stored_slots",rt.OldestSlotProgress,workerLiveness(cfg.Ingestion.Worker,0),nil),
    },[]corehealth.Registration{
        {Checker:postgres.NewDatabaseCheck(pool),Required:true},
        {Checker:schema,Required:true},
        {Checker:natsjs.NewConnectionCheck(conn),Required:true},
        {Checker:natsjs.NewTopologyCheck(conn,natsjs.DefaultTopology()),Required:true},
    })
    if err!=nil{return err}
    tasks:=[]lifecycle.Task{{Name:"verify-stored-runtime",Run:rt.Run},{Name:"nats-connection",Run:conn.Wait}}
    if cfg.Health.ListenAddress!=""{
        hs,err:=health.Listen(health.Options{Address:cfg.Health.ListenAddress,Live:liveAgg,Ready:readyAgg})
        if err!=nil{return err}
        defer hs.Close()
        tasks=append(tasks,lifecycle.Task{Name:"health",Run:hs.Run})
    }
    hb,err:=heartbeat.New(heartbeat.RoleOptions(cfg.Health,cfg.Role,instanceID,cfg.Shutdown.Timeout,readyAgg,postgres.NewHeartbeatStore(pool),log))
    if err!=nil{return err}
    tasks=append(tasks,lifecycle.Task{Name:"heartbeat",Run:hb.Run})
    log.Info("native Core verify-only worker ready; legacy ingestion disabled")
    markRunning()
    return lifecycle.Run(ctx,lifecycle.Options{Logger:log,ShutdownTimeout:cfg.Shutdown.Timeout},tasks...)
}
