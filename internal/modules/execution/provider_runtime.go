package execution

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/federation"
	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/coreclient"
)

// ErrExecutionAuthorizationRevoked is returned before dispatching any outbound
// provider request when Core reports that effective 'use' is revoked (or the
// authorization authority is unavailable / fails closed).
var ErrExecutionAuthorizationRevoked = errors.New("execution: authorization revoked or unavailable")

// AuthzChecker checks live effective 'use' permission with Core.
type AuthzChecker interface {
	CheckExecutionAuthorization(ctx context.Context, req coreclient.AuthzCheckRequest) (coreclient.AuthzCheckResponse, error)
}

// JobCanceler cancels a waiting or active job after authorization loss.
type JobCanceler interface {
	RequestCancel(ctx context.Context, jobID string) error
}

// ClientPoolKey identifies a cached provider client across strict
// authorization, credential version, endpoint policy, timeout, and TLS boundaries.
type ClientPoolKey struct {
	ConnectionRevisionID int64
	CredentialRef        string
	CredentialVersion    int
	TLSPolicyRef         string
	TLSPolicyVersion     int
	TLSMaterialHash      string
	Endpoint             string
	EndpointPolicy       string
	ConnectTimeout       time.Duration
	ReadTimeout          time.Duration
}

// DispatchGate enforces Core's authoritative live authorization check before
// every new outbound provider request (including retries, fallbacks, and
// query-time operations). Immutable execution snapshots are configuration pins,
// NOT perpetual authorization.
type DispatchGate struct {
	store   federation.SnapshotStore
	checker AuthzChecker
	canceler JobCanceler

	mu     sync.Mutex
	epochs map[string]int64
}

// NewDispatchGate constructs a fail-closed pre-dispatch authorization gate.
func NewDispatchGate(store federation.SnapshotStore, checker AuthzChecker, canceler JobCanceler) *DispatchGate {
	return &DispatchGate{
		store:    store,
		checker:  checker,
		canceler: canceler,
		epochs:   make(map[string]int64),
	}
}

// AuthorizeJobDispatch checks live 'use' permission for every revision pinned
// in jobID's persisted snapshot. Returns ErrExecutionAuthorizationRevoked on
// denial or authority outage (fail closed).
func (g *DispatchGate) AuthorizeJobDispatch(ctx context.Context, jobID string) (federation.StoredSnapshot, error) {
	if g == nil || g.store == nil || g.checker == nil {
		return federation.StoredSnapshot{}, ErrExecutionAuthorizationRevoked
	}
	snap, err := g.store.GetSnapshotByJob(ctx, jobID)
	if err != nil {
		if errors.Is(err, federation.ErrSnapshotNotFound) {
			return federation.StoredSnapshot{}, fmt.Errorf("%w: %w: job %s", ErrExecutionAuthorizationRevoked, federation.ErrSnapshotNotFound, jobID)
		}
		return federation.StoredSnapshot{}, fmt.Errorf("%w: snapshot lookup failed for job %s", ErrExecutionAuthorizationRevoked, jobID)
	}
	revIDs := make([]int64, 0, len(snap.Snapshot.Revisions))
	for _, rev := range snap.Snapshot.Revisions {
		revIDs = append(revIDs, rev.ID)
	}
	if len(revIDs) == 0 {
		return federation.StoredSnapshot{}, fmt.Errorf("%w: snapshot has no revisions", ErrExecutionAuthorizationRevoked)
	}

	request:=coreclient.AuthzCheckRequest{
		SubjectIssuer: snap.SubjectIssuer,SubjectID:snap.SubjectID,RevisionIDs:revIDs,JobID:jobID,
	}
	// The PostgreSQL snapshot store knows the job's exact native asset pin.
	// An absent/mismatched local source cannot downgrade a native job to a
	// registry-only grant; Core independently rejects a missing native marker.
	if sources,ok:=g.store.(interface{NativeMediaForJob(context.Context,string)(*federation.NativeMediaSource,error)});ok{
		src,err:=sources.NativeMediaForJob(ctx,jobID)
		if err!=nil{return federation.StoredSnapshot{},ErrExecutionAuthorizationRevoked}
		if src!=nil{request.NativeSource=src;request.NativeSnapshotID=snap.SnapshotID}
	}
	resp, err := g.checker.CheckExecutionAuthorization(ctx, request)
	if err != nil {
		return federation.StoredSnapshot{}, fmt.Errorf("%w: authority unavailable: %v", ErrExecutionAuthorizationRevoked, err)
	}
	if !resp.Authorized || request.NativeSource!=nil&&!resp.NativeSourceAuthorized {
		if g.canceler != nil {
			_ = g.canceler.RequestCancel(ctx, jobID)
		}
		return federation.StoredSnapshot{}, fmt.Errorf("%w: %s", ErrExecutionAuthorizationRevoked, resp.Reason)
	}

	g.mu.Lock()
	g.epochs[jobID] = resp.AuthzEpoch
	g.mu.Unlock()
	return snap, nil
}
