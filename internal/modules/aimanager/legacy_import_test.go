package aimanager

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sukanemoero/booeluo-backend/internal/core/airegistry"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/aiendpoint"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers"
)

// The checked-in full v6 example must import through actual legacy and
// managed plan-only adapter compilation, including all representations.
func TestLegacyImportPlanExample(t *testing.T) {
	reg, err := providers.LoadRegistry("../../../deploy/config/providers.example.yaml", providers.RegistryOptions{SecretsDir:"/run/secrets/ai-import"})
	if err != nil { t.Fatal(err) }
	policy, err := aiendpoint.New([]aiendpoint.Rule{{BaseURL:"https://openrouter.ai/api/v1",Public:true,AllowedUpstreams:[]string{"venice/fp8","google-ai-studio","nvidia"}}})
	if err != nil { t.Fatal(err) }
	plan, err := PlanLegacyImport(reg,policy)
	if err != nil { t.Fatal(err) }
	again, err := PlanLegacyImport(reg,policy)
	if err != nil || plan.ReviewID != again.ReviewID { t.Fatal("review is not deterministic",err) }
	if len(plan.Candidate.Profiles)!=11 || len(plan.Candidate.Bindings)!=11 || plan.ProviderRequests!=0 || plan.RuntimeVerified {
		t.Fatal("incomplete candidate or false verification")
	}
	spaces:=map[string]bool{}
	connections,models:=0,0
	for _,d:=range plan.Drafts {
		if !airegistry.ValidID(d.Kind,d.ID)||d.Revision!=1{t.Fatal("invalid draft identity",d.Kind,d.ID)}
		switch d.Kind {
		case airegistry.Connections:
			connections++
			if d.Definition.Connection.RequestTimeoutMS!=300000{t.Fatal("legacy timeout lost")}
		case airegistry.Models:
			models++
		case airegistry.Profiles:
			p:=d.Definition.Profile
			if p.Dimensions>0 {
				if spaces[p.Space]||!strings.HasPrefix(p.Space,"import-space-"){t.Fatal("legacy or shared vector space reused")}
				spaces[p.Space]=true
			}
			if p.Binding=="vision"{
				if p.Adapter==nil||!p.Adapter.ZDR||p.Adapter.VisionValidationPolicy!="repair-vision-v1"||p.MaxOutputTokens<16{t.Fatal("vision options lost")}
			}
			if p.Binding=="content_rating"&&(p.Adapter==nil||p.Adapter.RatingDetailContract!="v2"){t.Fatal("rating detail contract lost")}
		}
	}
	if connections!=1||models!=3||len(spaces)!=6{t.Fatal("unexpected connection/model/space counts",connections,models,len(spaces))}
	raw,err:=json.Marshal(plan)
	if err!=nil{t.Fatal(err)}
	if strings.Contains(string(raw),"openrouter_api_key")||strings.Contains(string(raw),"/run/secrets/"){t.Fatal("credential reference leaked")}
	if !sameImportCandidate(airegistry.Configuration{Revision:1,Profiles:plan.Candidate.Profiles,Strategies:plan.Candidate.Strategies,Bindings:plan.Candidate.Bindings},plan.Candidate){t.Fatal("identical candidate not recognized")}
}

func TestLegacyImportKeyConfinement(t *testing.T){
	dir:=t.TempDir()
	path:=filepath.Join(dir,"provider-key")
	if err:=os.WriteFile(path,[]byte("fixture-key\n"),0600);err!=nil{t.Fatal(err)}
	spec:=providers.ConnectionSpec{Connection:providers.Connection{APIKeyFile:path}}
	key,err:=legacyImportKey(spec,dir)
	if err!=nil||key.Reveal()!="fixture-key"{t.Fatal("failed to read confined fixture key")}
	outside:=filepath.Join(t.TempDir(),"outside")
	if err:=os.WriteFile(outside,[]byte("outside\n"),0600);err!=nil{t.Fatal(err)}
	spec.APIKeyFile=outside
	if _,err:=legacyImportKey(spec,dir);err==nil{t.Fatal("outside path allowed")}
	link:=filepath.Join(dir,"link")
	if err:=os.Symlink(outside,link);err!=nil{t.Fatal(err)}
	spec.APIKeyFile=link
	if _,err:=legacyImportKey(spec,dir);err==nil{t.Fatal("outside symlink allowed")}
	spec.APIKeyFile=path;spec.APIKeyEnv="PROVIDER_KEY"
	if _,err:=legacyImportKey(spec,dir);err==nil{t.Fatal("environment credential silently imported")}
}

func TestLegacyImportCredentialPreflight(t *testing.T) {
 dir:=t.TempDir()
 reg,err:=providers.LoadRegistry("../../../deploy/config/providers.example.yaml",providers.RegistryOptions{SecretsDir:dir})
 if err!=nil{t.Fatal(err)}
 policy,err:=aiendpoint.New([]aiendpoint.Rule{{BaseURL:"https://openrouter.ai/api/v1",Public:true,AllowedUpstreams:[]string{"venice/fp8","google-ai-studio","nvidia"}}})
 if err!=nil{t.Fatal(err)}
 plan,err:=PlanLegacyImport(reg,policy);if err!=nil{t.Fatal(err)}
 if err:=CheckLegacyImportCredentials(plan,"",dir);err==nil{t.Fatal("empty authority accepted")}
 master:=filepath.Join(dir,"master.key")
 if err:=os.WriteFile(master,[]byte("invalid"),0600);err!=nil{t.Fatal(err)}
 if err:=CheckLegacyImportCredentials(plan,master,dir);err==nil{t.Fatal("invalid authority accepted")}
 if err:=os.WriteFile(master,[]byte(base64.StdEncoding.EncodeToString(make([]byte,32))+"\n"),0600);err!=nil{t.Fatal(err)}
 if err:=CheckLegacyImportCredentials(plan,master,dir);err==nil{t.Fatal("missing provider key accepted")}
 if err:=os.WriteFile(filepath.Join(dir,"openrouter_api_key"),[]byte("fixture-only-key\n"),0600);err!=nil{t.Fatal(err)}
 if err:=CheckLegacyImportCredentials(plan,master,dir);err!=nil{t.Fatal(err)}
}
