package aicredentials

import (
	"bytes"
	"errors"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func TestCredentialCipherScope(t *testing.T){
	c,err:=New(bytes.Repeat([]byte{7},32))
	if err!=nil{t.Fatal(err)}
	ref:=airegistry.Ref{ID:"example",Revision:1}
	key:=secrets.New("fixture-not-real-provider-key")
	a,err:=c.Seal(ref,1,key)
	if err!=nil{t.Fatal(err)}
	b,err:=c.Seal(ref,1,key)
	if err!=nil{t.Fatal(err)}
	if bytes.Equal(a,b)||bytes.Contains(a,[]byte(key.Reveal())){t.Fatal("nonce reuse or plaintext")}
	got,err:=c.Open(ref,1,a)
	if err!=nil||got.Reveal()!=key.Reveal(){t.Fatal("round trip failed")}
	for _,wrong:=range []airegistry.Ref{{ID:"other",Revision:1},{ID:"example",Revision:2}}{
		if _,err:=c.Open(wrong,1,a);!errors.Is(err,airegistry.ErrCredentialAuthority){t.Fatal("cross-scope ciphertext accepted")}
	}
	if _,err:=c.Open(ref,2,a);!errors.Is(err,airegistry.ErrCredentialAuthority){t.Fatal("cross-generation ciphertext accepted")}
	a[len(a)-1]^=1
	if _,err:=c.Open(ref,1,a);!errors.Is(err,airegistry.ErrCredentialAuthority){t.Fatal("tampered ciphertext accepted")}
	if _,err:=c.Seal(ref,1,secrets.New("invalid\r\nkey"));!errors.Is(err,airegistry.ErrCredentialInvalid){t.Fatal("invalid header credential accepted")}
}
