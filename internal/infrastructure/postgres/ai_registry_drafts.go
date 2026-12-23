package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
)

type AIRegistryDraftStore struct { pool *pgxpool.Pool }

func NewAIRegistryDraftStore(pool *pgxpool.Pool) *AIRegistryDraftStore {
	return &AIRegistryDraftStore{pool:pool}
}

var _ airegistry.DraftStore = (*AIRegistryDraftStore)(nil)

func validDraftMutation(m airegistry.Mutation) bool {
	return strings.TrimSpace(m.Actor)!="" && len(m.Actor)<=128 && strings.TrimSpace(m.RequestID)!="" && len(m.RequestID)<=128
}

func readDraft(row pgx.Row) (airegistry.Draft,error) {
	var d airegistry.Draft
	var raw []byte
	if err:=row.Scan(&d.Kind,&d.ID,&d.Revision,&raw,&d.UpdatedAt); err!=nil {
		if errors.Is(err,pgx.ErrNoRows) { return airegistry.Draft{},airegistry.ErrDraftNotFound }
		return airegistry.Draft{},err
	}
	if err:=json.Unmarshal(raw,&d.Definition); err!=nil { return airegistry.Draft{},err }
	if err:=d.Definition.Validate(d.Kind); err!=nil { return airegistry.Draft{},fmt.Errorf("stored AI draft is invalid: %w",err) }
	return d,nil
}

func auditDraft(ctx context.Context, tx pgx.Tx, kind airegistry.Kind, id string, rev int64, action string, m airegistry.Mutation) error {
	_,err:=tx.Exec(ctx,"INSERT INTO ai_registry_draft_audit(kind,resource_id,revision,action,actor,request_id) VALUES($1,$2,$3,$4,$5,$6)",kind,id,rev,action,m.Actor,m.RequestID)
	return err
}

// SaveDraft is called only after deployment-policy validation. It is a
// full replacement with an expected revision, not arbitrary JSON merging.
// It never touches registered execution identities or provider clients.
func (s *AIRegistryDraftStore) SaveDraft(ctx context.Context, kind airegistry.Kind, id string, expected int64, def airegistry.Definition, m airegistry.Mutation) (airegistry.Draft,error) {
	if !airegistry.ValidID(kind,id) || expected<0 || expected==math.MaxInt64 || !validDraftMutation(m) {
		return airegistry.Draft{},airegistry.ErrInvalidDraft
	}
	if err:=def.Validate(kind);err!=nil{return airegistry.Draft{},err}
	raw,err:=json.Marshal(def)
	if err!=nil || len(raw)>16384 {return airegistry.Draft{},airegistry.ErrInvalidDraft}
	next:=expected+1
	var out airegistry.Draft
	err=pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.ReadCommitted},func(tx pgx.Tx) error {
		// Lock dependencies before writing their child, so removal cannot
		// race against a successful new reference. The dependency graph is
		// strictly acyclic (connection -> model -> profile -> strategy).
		var dk,di,dr any
		if dep,ok:=def.Dependency(kind);ok {
			var deleted bool
			if err:=tx.QueryRow(ctx,"SELECT deleted FROM ai_registry_drafts WHERE kind=$1 AND id=$2 FOR SHARE",dep.Kind,dep.Ref.ID).Scan(&deleted);err!=nil {
				if errors.Is(err,pgx.ErrNoRows){return airegistry.ErrDraftNotFound};return err
			}
			if deleted{return airegistry.ErrDraftNotFound}
			p,err:=readDraft(tx.QueryRow(ctx,"SELECT kind,id,revision,definition,created_at FROM ai_registry_draft_versions WHERE kind=$1 AND id=$2 AND revision=$3",dep.Kind,dep.Ref.ID,dep.Ref.Revision))
			if err!=nil{return err}
			if err:=def.CheckDependency(kind,p.Definition);err!=nil{return err}
			dk,di,dr=dep.Kind,dep.Ref.ID,dep.Ref.Revision
		}
		if def.Connection!=nil{
			var account string
			err:=tx.QueryRow(ctx,"SELECT id FROM budget_accounts WHERE id=$1 FOR KEY SHARE",def.Connection.BudgetAccount).Scan(&account)
			if errors.Is(err,pgx.ErrNoRows){return airegistry.ErrInvalidDraft}
			if err!=nil{return err}
		}
		action:="revise"
		if expected==0 {
			tag,err:=tx.Exec(ctx,"INSERT INTO ai_registry_drafts(kind,id,head_revision) VALUES($1,$2,1) ON CONFLICT DO NOTHING",kind,id)
			if err!=nil{return err}
			if tag.RowsAffected()!=1{return airegistry.ErrConflict}
			action="create"
		}else{
			var head int64
			var deleted bool
			err:=tx.QueryRow(ctx,"SELECT head_revision,deleted FROM ai_registry_drafts WHERE kind=$1 AND id=$2 FOR UPDATE",kind,id).Scan(&head,&deleted)
			if errors.Is(err,pgx.ErrNoRows)||deleted{return airegistry.ErrDraftNotFound}
			if err!=nil{return err}
			if head!=expected{return airegistry.ErrConflict}
		}
		row:=tx.QueryRow(ctx,"INSERT INTO ai_registry_draft_versions(kind,id,revision,definition,dependency_kind,dependency_id,dependency_revision) VALUES($1,$2,$3,$4::jsonb,$5,$6,$7) RETURNING kind,id,revision,definition,created_at",kind,id,next,string(raw),dk,di,dr)
		out,err=readDraft(row)
		if err!=nil{return err}
		if expected!=0{
			if _,err:=tx.Exec(ctx,"UPDATE ai_registry_drafts SET head_revision=$3 WHERE kind=$1 AND id=$2",kind,id,next);err!=nil{return err}
		}
		return auditDraft(ctx,tx,kind,id,next,action,m)
	})
	if err!=nil{return airegistry.Draft{},mapErr(err)}
	return out,nil
}

// GetDraft resolves a specific historical revision or the head (rev=0).
// Removed drafts are not returned by this public-facing repository.
func (s *AIRegistryDraftStore) GetDraft(ctx context.Context, kind airegistry.Kind, id string, rev int64) (airegistry.Draft,error) {
	if !airegistry.ValidID(kind,id)||rev<0{return airegistry.Draft{},airegistry.ErrInvalidDraft}
	return readDraft(s.pool.QueryRow(ctx,"SELECT v.kind,v.id,v.revision,v.definition,v.created_at FROM ai_registry_drafts d JOIN ai_registry_draft_versions v ON v.kind=d.kind AND v.id=d.id AND v.revision=CASE WHEN $3::bigint=0 THEN d.head_revision ELSE $3 END WHERE d.kind=$1 AND d.id=$2 AND NOT d.deleted",kind,id,rev))
}

func (s *AIRegistryDraftStore) ListDrafts(ctx context.Context, kind airegistry.Kind, after string, limit int) (airegistry.DraftPage,error) {
	if !kind.Valid()||(after!=""&&!airegistry.ValidID(kind,after))||limit<1||limit>100{return airegistry.DraftPage{},airegistry.ErrInvalidDraft}
	rows,err:=s.pool.Query(ctx,"SELECT v.kind,v.id,v.revision,v.definition,v.created_at FROM ai_registry_drafts d JOIN ai_registry_draft_versions v ON v.kind=d.kind AND v.id=d.id AND v.revision=d.head_revision WHERE d.kind=$1 AND NOT d.deleted AND d.id>$2 ORDER BY d.id LIMIT $3",kind,after,limit+1)
	if err!=nil{return airegistry.DraftPage{},err}
	defer rows.Close()
	out:=airegistry.DraftPage{Items:make([]airegistry.Draft,0,limit)}
	for rows.Next(){
		d,err:=readDraft(rows)
		if err!=nil{return airegistry.DraftPage{},err}
		if len(out.Items)==limit{out.NextAfter=out.Items[limit-1].ID;break}
		out.Items=append(out.Items,d)
	}
	if err:=rows.Err();err!=nil{return airegistry.DraftPage{},err}
	return out,nil
}

// DeleteDraft removes an unused draft from the management catalog without
// destroying its audit/history. IDs are never reused. Active child drafts
// (including their retained revisions) and any registered identity block
// removal. Future materialization must also lock this head before writing.
func(s *AIRegistryDraftStore) DeleteDraft(ctx context.Context,kind airegistry.Kind,id string,expected int64,m airegistry.Mutation)error{
	if !airegistry.ValidID(kind,id)||expected<=0||!validDraftMutation(m){return airegistry.ErrInvalidDraft}
	return mapErr(pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.ReadCommitted},func(tx pgx.Tx)error{
		var head int64
		var deleted bool
		err:=tx.QueryRow(ctx,"SELECT head_revision,deleted FROM ai_registry_drafts WHERE kind=$1 AND id=$2 FOR UPDATE",kind,id).Scan(&head,&deleted)
		if errors.Is(err,pgx.ErrNoRows)||deleted{return airegistry.ErrDraftNotFound}
		if err!=nil{return err}
		if head!=expected{return airegistry.ErrConflict}
		var used bool
		err=tx.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM ai_registry_draft_versions v JOIN ai_registry_drafts d ON d.kind=v.kind AND d.id=v.id WHERE v.dependency_kind=$1 AND v.dependency_id=$2 AND NOT d.deleted) OR CASE $1::text WHEN 'connections' THEN EXISTS(SELECT 1 FROM ai_registry_connections WHERE id=$2) OR EXISTS(SELECT 1 FROM ai_registry_credentials WHERE connection_id=$2 AND NOT revoked) WHEN 'models' THEN EXISTS(SELECT 1 FROM ai_registry_models WHERE id=$2) WHEN 'profiles' THEN EXISTS(SELECT 1 FROM ai_registry_profiles WHERE id=$2) WHEN 'strategies' THEN EXISTS(SELECT 1 FROM ai_registry_strategies WHERE id=$2) ELSE true END",kind,id).Scan(&used)
		if err!=nil{return err}
		if used{return airegistry.ErrInUse}
		if _,err:=tx.Exec(ctx,"UPDATE ai_registry_drafts SET deleted=true WHERE kind=$1 AND id=$2",kind,id);err!=nil{return err}
		return auditDraft(ctx,tx,kind,id,head,"delete",m)
	}))
}
