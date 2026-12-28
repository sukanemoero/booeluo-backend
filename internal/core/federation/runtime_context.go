package federation

import (
	"encoding/json"
	"time"
)

// RuntimeContext is a human/use-authorized, workload-only graph, NOT a job
// snapshot. Never persist this response or pass it to execution admission.
type RuntimeContext struct {
	SchemaVersion int `json:"schema_version"`
	ResourceID int64 `json:"resource_id"`
	RevisionID int64 `json:"revision_id"`
	Kind string `json:"kind"`
	Revisions []RegistryRevision `json:"revisions"`
	EffectiveBindings []EffectiveBinding `json:"effective_bindings"`
}

func(g RuntimeContext)Validate(resource,revision int64)error{
	if g.SchemaVersion!=1||resource<1||revision<1||g.ResourceID!=resource||g.RevisionID!=revision||
		len(g.Revisions)<1||len(g.Revisions)>34||len(g.EffectiveBindings)>16{return ErrInvalidSnapshot}
	byID:=map[int64]RegistryRevision{}
	for _,r:=range g.Revisions{
		var settings map[string]any
		if r.ID<1||r.ResourceID<1||len(r.Settings)>8192||json.Unmarshal(r.Settings,&settings)!=nil||settings==nil{return ErrInvalidSnapshot}
		if _,exists:=byID[r.ID];exists{return ErrInvalidSnapshot}
		byID[r.ID]=r
	}
	root,ok:=byID[revision]
	if !ok||root.ResourceID!=resource||root.Kind!=g.Kind{return ErrInvalidSnapshot}
	visited:=map[int64]bool{}
	var visit func(RegistryRevision)bool
	visit=func(r RegistryRevision)bool{
		if visited[r.ID]{return true};visited[r.ID]=true
		switch r.Kind{
		case "connection":return r.DependencyID==nil&&len(r.Bindings)==0
		case "model","strategy":
			if r.DependencyID==nil||len(r.Bindings)!=0{return false}
			d,ok:=byID[*r.DependencyID]
			return ok&&((r.Kind=="model"&&d.Kind=="connection")||(r.Kind=="strategy"&&d.Kind=="profile"))&&visit(d)
		case "profile":
			if r.DependencyID!=nil||len(r.Bindings)<1||len(r.Bindings)>16{return false}
			for _,b:=range r.Bindings{
				d,ok:=byID[b.ModelRevisionID]
				if !ok||d.Kind!="model"||!visit(d){return false}
			}
			return true
		default:return false
		}
	}
	if !visit(root)||len(visited)!=len(byID){return ErrInvalidSnapshot}
	if root.Kind=="strategy"{root=byID[*root.DependencyID]}
	if root.Kind!="profile"{
		if len(g.EffectiveBindings)!=0{return ErrInvalidSnapshot}
		return nil
	}
	if len(root.Bindings)!=len(g.EffectiveBindings){return ErrInvalidSnapshot}
	used:=map[int]bool{}
	for _,effective:=range g.EffectiveBindings{
		found:=false
		for i,b:=range root.Bindings{
			if !used[i]&&b.Role==effective.Role&&b.Priority==effective.Priority&&b.ModelRevisionID==effective.ModelRevisionID{
				used[i]=true;found=true;break
			}
		}
		if !found{return ErrInvalidSnapshot}
	}
	return nil
}

// Public diagnostics deliberately omit peer URLs, credentials, provider
// payloads, job identifiers, hidden dependency names and other users' activity.
type RuntimeObservation struct {
	State string `json:"state"`
	ObservedAt *time.Time `json:"observed_at,omitempty"`
	HTTPStatus int `json:"http_status,omitempty"`
}
type RuntimeStatus struct {
	ResourceID int64 `json:"resource_id"`
	RevisionID int64 `json:"revision_id"`
	Kind string `json:"kind"`
	CheckedAt time.Time `json:"checked_at"`
	ConnectionCount int `json:"connection_count"`
	Registry string `json:"registry"`
	Adapter string `json:"adapter"`
	Destination string `json:"destination"`
	Credential string `json:"credential"`
	Budget string `json:"budget"`
	TransportProbe string `json:"transport_probe"`
	Observation RuntimeObservation `json:"observation"`
}
