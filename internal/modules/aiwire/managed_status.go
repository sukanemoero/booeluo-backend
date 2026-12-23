package aiwire

import (
    "context"
    "sort"

    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
    "github.com/sukanemoero/booeluo-backend/internal/core/views"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/budget"
    "github.com/sukanemoero/booeluo-backend/internal/infrastructure/postgres"
)

// ManagedStatus reports local readiness and the existing native ledger.
// It does not initialize clients, decrypt credentials or probe providers.
type ManagedStatus struct{
    Runtime *ManagedRuntime
    Pool *pgxpool.Pool
}
func(s *ManagedStatus) AIStatus(ctx context.Context)(views.AIStatus,error){
    out:=views.AIStatus{Enabled:true,Budget:[]views.AIBudget{},Capabilities:[]views.AICapability{}}
    rev,err:=s.Runtime.store.ActiveRevision(ctx);if err!=nil{return out,err}
    accounts:=map[string]views.AIBudget{}
    for _,name:=range []string{"vision","content_rating","embedding","regions","compare","semantic","affective","subject","region_embedding","enriched","rerank"}{
        c:=views.AICapability{Capability:name,BlockedCode:views.AIBlockedNotConfigured,BlockedReason:"no eligible published profile"}
        pick,err:=s.Runtime.ResolveBinding(ctx,rev,airegistry.Requirement{Binding:name},airegistry.Selection{})
        if err==nil{
            m,err:=s.Runtime.store.LoadManagedDefinition(ctx,pick.ExecutionID);if err!=nil{return out,err}
            c.Configured,c.ProfileID,c.Model,c.Connection=true,m.Execution.ID,m.Execution.Model,m.Execution.Connection
            def:=m.Connection.Definition.Connection
            b,ok:=accounts[def.BudgetAccount]
            if !ok{
                b.Account=def.BudgetAccount
                if ledger,e:=postgres.NewBudgetLedger(s.Pool,def.BudgetAccount);e==nil{
                    if ls,e:=ledger.Status(ctx);e==nil{
                        b.CapUSD,b.SettledUSD,b.ReservedUSD,b.UnresolvedUSD,b.RemainingUSD=ls.CapUSD,ls.SettledUSD,ls.InFlightReservedUSD,ls.UnresolvedUSD,ls.RemainingTotalUSD
                        b.Attempts,b.MaxAttempts=ls.Attempts,ls.MaxAttempts
                        b.OpenReservations,b.UnknownReservations=len(ls.OpenPaidReservations),len(ls.UnknownReservations)
                        b.Available=ls.RemainingAttempts>0&&!isZeroMoney(ls.RemainingTotalUSD)
                    }
                }
                if !b.Available{b.BlockedReason="native ledger unavailable or limit reached"}
                accounts[def.BudgetAccount]=b
            }
            available,err:=s.Runtime.store.ManagedRoleAvailable(ctx,managedBindingRole(name));if err!=nil{return out,err}
            free:=def.Billing=="free"||budget.IsFree(m.Execution.Model)
            credentialOK:=def.Auth!="api_key"
            if !credentialOK&&s.Runtime.credentials!=nil{
                status,e:=s.Runtime.credentials.CredentialStatus(ctx,airegistry.Ref{ID:m.Connection.ID,Revision:m.Connection.Revision})
                credentialOK=e==nil&&status.Configured&&!status.Revoked
            }
            switch{
            case !available:c.BlockedCode,c.BlockedReason=views.AIBlockedWorkerUnavailable,"managed execution role unavailable"
            case !credentialOK:c.BlockedCode,c.BlockedReason=views.AIBlockedProviderConfig,"credential unavailable or revoked"
            case !b.Available&&(!free||b.CapUSD==""||b.Attempts>=b.MaxAttempts):c.BlockedCode,c.BlockedReason=views.AIBlockedBudgetUnavailable,b.BlockedReason
            default:c.Ready,c.BlockedCode,c.BlockedReason=true,"",""
            }
            if name=="embedding"&&c.Ready{
                if sp,e:=s.Runtime.SpaceForExecution(ctx,c.ProfileID);e==nil{out.Search.TextQuery,out.Search.SpaceID,out.Search.QueryProfileID=true,sp.ID,c.ProfileID}
            }
            if name=="rerank"&&c.Ready{out.Search.RerankProfileID=c.ProfileID}
        }
        out.Capabilities=append(out.Capabilities,c)
    }
    ids:=make([]string,0,len(accounts));for id:=range accounts{ids=append(ids,id)};sort.Strings(ids)
    for _,id:=range ids{out.Budget=append(out.Budget,accounts[id])}
    return out,nil
}

func(s *ManagedStatus) BudgetUsage(ctx context.Context,after string,limit int)([]views.AIBudget,string,error){
	if limit<1||limit>100||(after!=""&&!budget.ValidAccountID(after)){return nil,"",airegistry.ErrInvalidDraft}
	rows,err:=s.Pool.Query(ctx,"SELECT id FROM budget_accounts WHERE id>$1 ORDER BY id LIMIT $2",after,limit+1)
	if err!=nil{return nil,"",err}
	var ids []string
	for rows.Next(){var id string;if err:=rows.Scan(&id);err!=nil{rows.Close();return nil,"",err};ids=append(ids,id)}
	err=rows.Err();rows.Close();if err!=nil{return nil,"",err}
	next:="";if len(ids)>limit{ids=ids[:limit];next=ids[len(ids)-1]}
	items:=[]views.AIBudget{}
	for _,id:=range ids{
		b:=views.AIBudget{Account:id}
		ledger,e:=postgres.NewBudgetLedger(s.Pool,id)
		if e==nil{
			ls,e:=ledger.Status(ctx)
			if e==nil{
				b.CapUSD,b.SettledUSD,b.ReservedUSD,b.UnresolvedUSD,b.RemainingUSD=ls.CapUSD,ls.SettledUSD,ls.InFlightReservedUSD,ls.UnresolvedUSD,ls.RemainingTotalUSD
				b.Attempts,b.MaxAttempts=ls.Attempts,ls.MaxAttempts
				b.OpenReservations,b.UnknownReservations=len(ls.OpenPaidReservations),len(ls.UnknownReservations)
				b.Available=ls.RemainingAttempts>0&&!isZeroMoney(ls.RemainingTotalUSD)
			}
		}
		if !b.Available{b.BlockedReason="native ledger unavailable or limit reached"}
		items=append(items,b)
	}
	return items,next,nil
}
