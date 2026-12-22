package postgres

import (
	"bytes"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aicredentials"
)

func TestIntegrationAIRegistryCredentials(t *testing.T){
	pool:=migratedPool(t)
	ctx:=testCtx(t)
	if unused, err := AIRegistryCredentialAuthorityUnused(ctx, pool); err != nil || !unused {
		t.Fatalf("new authority: unused=%v err=%v", unused, err)
	}
	if _,err:=pool.Exec(ctx,"INSERT INTO budget_accounts(id,cap_usd,smoke_cap_usd,max_attempts) VALUES('test-key',0,0,1)");err!=nil{t.Fatal(err)}
	d:=NewAIRegistryDraftStore(pool)
	m:=airegistry.Mutation{Actor:"admin",RequestID:"test-request"}
	def:=airegistry.Definition{Connection:&airegistry.ConnectionDraft{Dialect:"openai_compatible",Target:"custom",BaseURL:"https://example.test/v1",Auth:"api_key",Billing:"estimated",BudgetAccount:"test-key"}}
	if _,err:=d.SaveDraft(ctx,airegistry.Connections,"test-key",0,def,m);err!=nil{t.Fatal(err)}
	c,err:=aicredentials.New(bytes.Repeat([]byte{1},32))
	if err!=nil{t.Fatal(err)}
	s:=NewAICredentialStore(pool,c)
	ref:=airegistry.Ref{ID:"test-key",Revision:1}
	key:=secrets.New("synthetic-key-first")
	status,err:=s.SetCredential(ctx,ref,0,key,m)
	if err!=nil||status.Generation!=1||!status.Configured{t.Fatalf("set status=%+v err=%v",status,err)}
	var raw []byte
	if err:=pool.QueryRow(ctx,"SELECT encrypted FROM ai_registry_credentials WHERE connection_id='test-key'").Scan(&raw);err!=nil||bytes.Contains(raw,[]byte(key.Reveal())){t.Fatal("ciphertext check failed")}
	if got,gen,err:=s.ResolveCredential(ctx,ref);err!=nil||gen!=1||got.Reveal()!=key.Reveal(){t.Fatal("resolve failed")}
	if err:=d.DeleteDraft(ctx,airegistry.Connections,ref.ID,1,m);!errors.Is(err,airegistry.ErrInUse){t.Fatalf("remove configured connection: %v",err)}
	if _,err:=s.SetCredential(ctx,ref,0,key,m);!errors.Is(err,airegistry.ErrConflict){t.Fatalf("stale rotation: %v",err)}
	if _,err:=s.SetCredential(ctx,ref,1,secrets.New("synthetic-key-second"),m);err!=nil{t.Fatal(err)}
	if err:=s.CheckCredentialGeneration(ctx,ref,1);!errors.Is(err,airegistry.ErrConflict){t.Fatalf("cached generation: %v",err)}
	if _,err:=s.RevokeCredential(ctx,ref,2,m);err!=nil{t.Fatal(err)}
	if _,_,err:=s.ResolveCredential(ctx,ref);!errors.Is(err,airegistry.ErrCredentialRevoked){t.Fatalf("revoked resolve: %v",err)}
	if err:=d.DeleteDraft(ctx,airegistry.Connections,ref.ID,1,m);err!=nil{t.Fatal(err)}
	if unused, err := AIRegistryCredentialAuthorityUnused(ctx, pool); err != nil || unused {
		t.Fatalf("revoked authority must remain initialized: unused=%v err=%v", unused, err)
	}
}
