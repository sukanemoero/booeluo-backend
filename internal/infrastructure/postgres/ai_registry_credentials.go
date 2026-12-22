package postgres

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aicredentials"
)

type AICredentialStore struct {
	pool *pgxpool.Pool
	cipher *aicredentials.Cipher
}

func NewAICredentialStore(pool *pgxpool.Pool,cipher *aicredentials.Cipher)*AICredentialStore{
	return &AICredentialStore{pool:pool,cipher:cipher}
}

var _ airegistry.CredentialManager=(*AICredentialStore)(nil)
var _ airegistry.CredentialReader=(*AICredentialStore)(nil)

// AIRegistryCredentialAuthorityUnused is a read-only first-initialization gate.
// Revoked credentials and the immutable authority still prohibit replacement.
// Missing tables, denied access and connectivity errors fail closed.
func AIRegistryCredentialAuthorityUnused(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	var unused bool
	err := pool.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM ai_registry_credential_authority)
		AND NOT EXISTS (SELECT 1 FROM ai_registry_credentials)
		AND NOT EXISTS (SELECT 1 FROM ai_registry_credential_audit)`).Scan(&unused)
	return unused, err
}

func validCredentialRef(ref airegistry.Ref)bool{
	return ref.Valid()&&airegistry.ValidID(airegistry.Connections,ref.ID)
}

func(s *AICredentialStore) checkAuthority(ctx context.Context,q queryRower)error{
	if s.cipher.KeyID()==""{return airegistry.ErrCredentialAuthority}
	var id string
	if err:=q.QueryRow(ctx,"SELECT key_id FROM ai_registry_credential_authority WHERE singleton").Scan(&id);err!=nil||id!=s.cipher.KeyID(){
		return airegistry.ErrCredentialAuthority
	}
	return nil
}

func(s *AICredentialStore) CredentialStatus(ctx context.Context,ref airegistry.Ref)(airegistry.CredentialStatus,error){
	if !validCredentialRef(ref){return airegistry.CredentialStatus{},airegistry.ErrInvalidDraft}
	out:=airegistry.CredentialStatus{Connection:ref}
	var exists bool
	if err:=s.pool.QueryRow(ctx,"SELECT EXISTS(SELECT 1 FROM ai_registry_draft_versions WHERE kind='connections' AND id=$1 AND revision=$2)",ref.ID,ref.Revision).Scan(&exists);err!=nil{return airegistry.CredentialStatus{},err}
	if !exists{return airegistry.CredentialStatus{},airegistry.ErrDraftNotFound}
	var updated time.Time
	err:=s.pool.QueryRow(ctx,"SELECT generation,revoked,updated_at FROM ai_registry_credentials WHERE connection_id=$1 AND connection_revision=$2",ref.ID,ref.Revision).Scan(&out.Generation,&out.Revoked,&updated)
	if errors.Is(err,pgx.ErrNoRows){return out,nil}
	if err!=nil{return airegistry.CredentialStatus{},err}
	if err:=s.checkAuthority(ctx,s.pool);err!=nil{return airegistry.CredentialStatus{},err}
	out.Configured=!out.Revoked
	out.UpdatedAt=&updated
	return out,nil
}

func(s *AICredentialStore) SetCredential(ctx context.Context,ref airegistry.Ref,expected int64,key secrets.Secret,m airegistry.Mutation)(airegistry.CredentialStatus,error){
	return s.changeCredential(ctx,ref,expected,key,false,m)
}

func(s *AICredentialStore) RevokeCredential(ctx context.Context,ref airegistry.Ref,expected int64,m airegistry.Mutation)(airegistry.CredentialStatus,error){
	return s.changeCredential(ctx,ref,expected,secrets.Secret{},true,m)
}

func(s *AICredentialStore) changeCredential(ctx context.Context,ref airegistry.Ref,expected int64,key secrets.Secret,revoke bool,m airegistry.Mutation)(airegistry.CredentialStatus,error){
	if !validCredentialRef(ref)||expected<0||expected==math.MaxInt64||!validDraftMutation(m){
		return airegistry.CredentialStatus{},airegistry.ErrInvalidDraft
	}
	if s.cipher.KeyID()==""{return airegistry.CredentialStatus{},airegistry.ErrCredentialAuthority}
	out:=airegistry.CredentialStatus{Connection:ref,Generation:expected+1,Configured:!revoke,Revoked:revoke}
	var encrypted []byte
	var err error
	if !revoke{
		encrypted,err=s.cipher.Seal(ref,out.Generation,key)
		if err!=nil{return airegistry.CredentialStatus{},err}
	}
	err=pgx.BeginTxFunc(ctx,s.pool,pgx.TxOptions{IsoLevel:pgx.ReadCommitted},func(tx pgx.Tx)error{
		// The parent lock serializes all credential changes for this
		// connection with draft deletion and revisions.
		var deleted bool
		err:=tx.QueryRow(ctx,"SELECT deleted FROM ai_registry_drafts WHERE kind='connections' AND id=$1 FOR UPDATE",ref.ID).Scan(&deleted)
		if errors.Is(err,pgx.ErrNoRows){return airegistry.ErrDraftNotFound}
		if err!=nil{return err}
		if deleted&&!revoke{return airegistry.ErrDraftNotFound}
		d,err:=readDraft(tx.QueryRow(ctx,"SELECT kind,id,revision,definition,created_at FROM ai_registry_draft_versions WHERE kind='connections' AND id=$1 AND revision=$2",ref.ID,ref.Revision))
		if err!=nil{return err}
		if !revoke&&(d.Definition.Connection==nil||d.Definition.Connection.Auth!="api_key"){return airegistry.ErrCredentialInvalid}
		if _,err:=tx.Exec(ctx,"INSERT INTO ai_registry_credential_authority(singleton,key_id) VALUES(true,$1) ON CONFLICT DO NOTHING",s.cipher.KeyID());err!=nil{return err}
		if err:=s.checkAuthority(ctx,tx);err!=nil{return err}
		var generation int64
		var revoked bool
		err=tx.QueryRow(ctx,"SELECT generation,revoked FROM ai_registry_credentials WHERE connection_id=$1 AND connection_revision=$2 FOR UPDATE",ref.ID,ref.Revision).Scan(&generation,&revoked)
		missing:=errors.Is(err,pgx.ErrNoRows)
		if err!=nil&&!missing{return err}
		if generation!=expected{return airegistry.ErrConflict}
		if missing&&revoke{return airegistry.ErrCredentialMissing}
		var updated time.Time
		if missing{
			err=tx.QueryRow(ctx,"INSERT INTO ai_registry_credentials(connection_id,connection_revision,generation,encrypted,revoked) VALUES($1,$2,$3,$4,$5) RETURNING updated_at",ref.ID,ref.Revision,out.Generation,encrypted,revoke).Scan(&updated)
		}else{
			err=tx.QueryRow(ctx,"UPDATE ai_registry_credentials SET generation=$3,encrypted=$4,revoked=$5,updated_at=now() WHERE connection_id=$1 AND connection_revision=$2 RETURNING updated_at",ref.ID,ref.Revision,out.Generation,encrypted,revoke).Scan(&updated)
		}
		if err!=nil{return err}
		out.UpdatedAt=&updated
		action:="set"
		if revoke{action="revoke"}
		_,err=tx.Exec(ctx,"INSERT INTO ai_registry_credential_audit(connection_id,connection_revision,generation,action,actor,request_id) VALUES($1,$2,$3,$4,$5,$6)",ref.ID,ref.Revision,out.Generation,action,m.Actor,m.RequestID)
		return err
	})
	if err!=nil{return airegistry.CredentialStatus{},mapErr(err)}
	return out,nil
}

// ResolveCredential is runtime-only. The caller must enforce current
// deployment policy and budget/transfer authorization, and check generation
// again at the send boundary. A cached client is never a credential authority.
func(s *AICredentialStore) ResolveCredential(ctx context.Context,ref airegistry.Ref)(secrets.Secret,int64,error){
	if !validCredentialRef(ref){return secrets.Secret{},0,airegistry.ErrInvalidDraft}
	var gen int64
	var revoked bool
	var encrypted []byte
	err:=s.pool.QueryRow(ctx,"SELECT generation,revoked,encrypted FROM ai_registry_credentials WHERE connection_id=$1 AND connection_revision=$2",ref.ID,ref.Revision).Scan(&gen,&revoked,&encrypted)
	if errors.Is(err,pgx.ErrNoRows){return secrets.Secret{},0,airegistry.ErrCredentialMissing}
	if err!=nil{return secrets.Secret{},0,err}
	if revoked{return secrets.Secret{},0,airegistry.ErrCredentialRevoked}
	if err:=s.checkAuthority(ctx,s.pool);err!=nil{return secrets.Secret{},0,err}
	key,err:=s.cipher.Open(ref,gen,encrypted)
	if err!=nil{return secrets.Secret{},0,err}
	return key,gen,nil
}

func(s *AICredentialStore) CheckCredentialGeneration(ctx context.Context,ref airegistry.Ref,expected int64)error{
	if !validCredentialRef(ref)||expected<=0{return airegistry.ErrCredentialInvalid}
	var gen int64
	var revoked bool
	err:=s.pool.QueryRow(ctx,"SELECT generation,revoked FROM ai_registry_credentials WHERE connection_id=$1 AND connection_revision=$2",ref.ID,ref.Revision).Scan(&gen,&revoked)
	if errors.Is(err,pgx.ErrNoRows){return airegistry.ErrCredentialMissing}
	if err!=nil{return err}
	if revoked{return airegistry.ErrCredentialRevoked}
	if gen!=expected{return airegistry.ErrConflict}
	return s.checkAuthority(ctx,s.pool)
}
