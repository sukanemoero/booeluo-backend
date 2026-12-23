package providerstep

import (
	"context"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/transfer"
)

func TestDispatchTransferAuthorization(t *testing.T) {
	ctx:=context.Background()
	if CheckTransferAuthorization(ctx)==nil {t.Fatal("unbound request allowed")}
	approvals:=transfer.Static{"origin":true,"candidate":true}
	both:=withTransferAuthorization(ctx,approvals,[]string{"origin","candidate"})
	if err:=CheckTransferAuthorization(both);err!=nil {t.Fatal(err)}
	approvals["candidate"]=false
	if CheckTransferAuthorization(both)==nil {t.Fatal("revoked candidate approval ignored")}
	one:=withTransferAuthorization(both,approvals,[]string{"origin"})
	if err:=CheckTransferAuthorization(one);err!=nil {t.Fatal(err)}
	unbound:=withTransferAuthorization(one,nil,nil)
	if CheckTransferAuthorization(unbound)==nil {t.Fatal("inherited unrelated request approval")}
}
