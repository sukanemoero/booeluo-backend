// Package aicredentials encrypts provider credentials at rest. The master
// key is deployment-owned, never obtained from the management API.
package aicredentials

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

type Cipher struct {
	aead cipher.AEAD
	id string
}

func New(key []byte) (*Cipher,error) {
	if len(key)!=32 {return nil,airegistry.ErrCredentialAuthority}
	block,err:=aes.NewCipher(key)
	if err!=nil{return nil,airegistry.ErrCredentialAuthority}
	aead,err:=cipher.NewGCM(block)
	if err!=nil{return nil,airegistry.ErrCredentialAuthority}
	sum:=sha256.Sum256(key)
	return &Cipher{aead:aead,id:hex.EncodeToString(sum[:])},nil
}

// Load reads only an operator-selected regular file containing a base64
// random 32-byte key. The key file must be protected by deployment mounts
// and permissions; it is not a registry field or API input.
func Load(filename string) (*Cipher,error) {
	if !filepath.IsAbs(filename){return nil,airegistry.ErrCredentialAuthority}
	raw,err:=secrets.ReadFileLimited(filename,128)
	if err!=nil{return nil,airegistry.ErrCredentialAuthority}
	defer clear(raw)
	text:=strings.TrimSuffix(strings.TrimSuffix(string(raw),"\n"),"\r")
	if len(text)!=44{return nil,airegistry.ErrCredentialAuthority}
	key,err:=base64.StdEncoding.Strict().DecodeString(text)
	if err!=nil{return nil,airegistry.ErrCredentialAuthority}
	defer clear(key)
	return New(key)
}

func (c *Cipher) KeyID() string {if c==nil{return ""};return c.id}

func validKey(value string) bool {
	if len(value)==0||len(value)>secrets.MaxLineBytes{return false}
	for i:=0;i<len(value);i++{if value[i]<0x21||value[i]>0x7e{return false}}
	return true
}

func aad(ref airegistry.Ref,generation int64) ([]byte,error){
	if !ref.Valid()||!airegistry.ValidID(airegistry.Connections,ref.ID)||generation<=0{return nil,airegistry.ErrCredentialInvalid}
	return []byte("booeluo.ai-credential.v1\x00"+ref.ID+"\x00"+strconv.FormatInt(ref.Revision,10)+"\x00"+strconv.FormatInt(generation,10)),nil
}

// Seal uses a fresh nonce and authenticates exact connection and
// generation; ciphertext copied to a different scope cannot decrypt.
func(c *Cipher) Seal(ref airegistry.Ref,generation int64,key secrets.Secret)([]byte,error){
	if c==nil||c.aead==nil{return nil,airegistry.ErrCredentialAuthority}
	if !validKey(key.Reveal()){return nil,airegistry.ErrCredentialInvalid}
	ad,err:=aad(ref,generation)
	if err!=nil{return nil,err}
	nonce:=make([]byte,c.aead.NonceSize())
	if _,err:=rand.Read(nonce);err!=nil{return nil,airegistry.ErrCredentialAuthority}
	plain:=[]byte(key.Reveal())
	defer clear(plain)
	return c.aead.Seal(nonce,nonce,plain,ad),nil
}

func(c *Cipher) Open(ref airegistry.Ref,generation int64,encrypted []byte)(secrets.Secret,error){
	if c==nil||c.aead==nil{return secrets.Secret{},airegistry.ErrCredentialAuthority}
	n:=c.aead.NonceSize()
	if len(encrypted)<n+c.aead.Overhead()||len(encrypted)>n+c.aead.Overhead()+secrets.MaxLineBytes{return secrets.Secret{},airegistry.ErrCredentialAuthority}
	ad,err:=aad(ref,generation)
	if err!=nil{return secrets.Secret{},err}
	plain,err:=c.aead.Open(nil,encrypted[:n],encrypted[n:],ad)
	if err!=nil{return secrets.Secret{},fmt.Errorf("%w: decryption failed",airegistry.ErrCredentialAuthority)}
	defer clear(plain)
	if !validKey(string(plain)){return secrets.Secret{},airegistry.ErrCredentialAuthority}
	return secrets.New(string(plain)),nil
}
