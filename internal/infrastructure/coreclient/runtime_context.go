package coreclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

func(c *Client)ReadRuntimeContext(ctx context.Context,resource,revision int64,token secrets.Secret)(federation.RuntimeContext,error){
	var out federation.RuntimeContext
	if resource<1||revision<1||token.Empty(){return out,federation.ErrUnauthorized}
	req,err:=http.NewRequestWithContext(ctx,http.MethodGet,fmt.Sprintf("%s/core/v1/runtime-context/%d/%d",c.baseURL,resource,revision),nil)
	if err!=nil{return out,federation.ErrCoreUnavailable}
	req.Header.Set("Authorization","Bearer "+token.Reveal())
	req.Header.Set("Accept","application/json")
	client:=*c.client
	client.CheckRedirect=func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}
	resp,err:=client.Do(req)
	if err!=nil{return out,federation.ErrCoreUnavailable}
	defer resp.Body.Close()
	switch resp.StatusCode{
	case 401:return out,federation.ErrUnauthorized
	case 403,404:return out,federation.ErrForbidden
	case 409:return out,federation.ErrRevisionChanged
	case 200:
	default:return out,federation.ErrCoreUnavailable
	}
	const max=320<<10
	mt,_,err:=mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err!=nil||mt!="application/json"{return out,federation.ErrCoreUnavailable}
	raw,err:=io.ReadAll(io.LimitReader(resp.Body,max+1))
	if err!=nil||len(raw)>max{return out,federation.ErrCoreUnavailable}
	d:=json.NewDecoder(bytes.NewReader(raw));d.DisallowUnknownFields()
	if err:=d.Decode(&out);err!=nil{return federation.RuntimeContext{},federation.ErrCoreUnavailable}
	if _,err:=d.Token();err!=io.EOF||out.Validate(resource,revision)!=nil{return federation.RuntimeContext{},federation.ErrCoreUnavailable}
	return out,nil
}
