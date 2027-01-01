package api

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
)

type reviewView struct {
	ID                string          `json:"id"`
	Kind              string          `json:"kind"`
	NodeA             string          `json:"node_a,omitempty"`
	NodeB             string          `json:"node_b,omitempty"`
	AssetID           string          `json:"asset_id,omitempty"`
	Revision          int             `json:"revision,omitempty"`
	Payload           json.RawMessage `json:"payload"`
	State             string          `json:"state"`
	DecidedBy         string          `json:"decided_by,omitempty"`
	DecidedAt         *string         `json:"decided_at,omitempty"`
	DecisionNote      string          `json:"decision_note,omitempty"`
	CreatedAt         string          `json:"created_at"`
	EvidenceVersion   string          `json:"evidence_version"`
	HasUnreadEvidence bool            `json:"has_unread_evidence"`
}

func viewReview(it knowledge.ReviewItem, principal string) reviewView {
	return reviewView{
		ID: it.ID, Kind: it.Kind, NodeA: it.NodeA, NodeB: it.NodeB, AssetID: it.AssetID, Revision: it.Revision,
		Payload: json.RawMessage(it.Payload), State: it.State, DecidedBy: it.DecidedBy, DecidedAt: optTimestamp(it.DecidedAt),
		DecisionNote: it.DecisionNote, CreatedAt: timestamp(it.CreatedAt), EvidenceVersion: it.EvidenceVersion,
		HasUnreadEvidence: it.DecidedBy != principal,
	}
}

func (s *Server) getReview(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.knowledgeOn(w, r) {
		return
	}
	q, e := parseQuery(r)
	if e == nil {
		e = onlyParams(q)
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	it, err := s.st.Knowledge.ReviewItem(r.Context(), viewer(p), pathID(r))
	if err != nil {
		s.knowledgeError(w, r, "get review", err)
		return
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"item": viewReview(it, p.name)})
}

func (s *Server) listReview(w http.ResponseWriter, r *http.Request, p *principal) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.knowledgeOn(w, r) {
		return
	}
	query, e := parseQuery(r)
	if e == nil {
		e = onlyParams(query, "state", "limit", "cursor", "kind", "order", "unread")
	}
	if e != nil {
		s.writeError(w, r, e)
		return
	}
	q := knowledge.ReviewQuery{State: query.Get("state"), Kind: query.Get("kind"), Limit: 20}
	if q.State == "" {
		q.State = "open"
	}
	if query.Has("limit") {
		n, err := strconv.Atoi(query.Get("limit"))
		if err != nil || n < 1 || n > knowledge.MaxReviewPage {
			s.writeError(w, r, badRequest("invalid_parameter", "limit is out of range"))
			return
		}
		q.Limit = n
	}
	order := query.Get("order")
	if query.Has("order") && order != "oldest" && order != "newest" {
		s.writeError(w, r, badRequest("invalid_parameter", "order must be oldest or newest"))
		return
	}
	q.Newest = order == "newest"
	unread := query.Get("unread")
	if query.Has("unread") {
		if unread != "true" && unread != "false" {
			s.writeError(w, r, badRequest("invalid_parameter", "unread must be true or false"))
			return
		}
		value := unread == "true"
		q.Unread = &value
	}

	// A cursor is a seek position, not an access grant. Bind it to the
	// current administrator and canonical filters; every request still
	// authenticates and queries only those filters.
	binding := jobs.RequestHash("review.items.v1", p.name, q.State, q.Kind, strconv.FormatBool(q.Newest), unread)
	scope := hex.EncodeToString(binding[:])
	if query.Has("cursor") {
		q.After = decodeReviewCursor(query.Get("cursor"), scope)
		if q.After == nil {
			s.writeError(w, r, badRequest("invalid_parameter", "invalid review cursor"))
			return
		}
	}

	items, err := s.st.Knowledge.ReviewItems(r.Context(), viewer(p), q)
	if err != nil {
		s.knowledgeError(w, r, "list review", err)
		return
	}
	var next *string
	if len(items) > q.Limit {
		items = items[:q.Limit]
		last := items[len(items)-1]
		cursor := base64.RawURLEncoding.EncodeToString([]byte(scope + "|" + last.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + last.ID))
		next = &cursor
	}
	out := make([]reviewView, len(items))
	for i, it := range items {
		out[i] = viewReview(it, p.name)
	}
	s.writeJSON(w, r, http.StatusOK, map[string]any{"items": out, "next": next})
}

func decodeReviewCursor(cursor, scope string) *knowledge.ReviewPosition {
	if cursor == "" || len(cursor) > 512 || strings.ContainsAny(cursor, "\r\n") {
		return nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err != nil {
		return nil
	}
	parts := strings.Split(string(raw), "|")
	if len(parts) != 3 || parts[0] != scope || !content.ValidUUID(parts[2]) {
		return nil
	}
	at, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		return nil
	}
	return &knowledge.ReviewPosition{CreatedAt: at, ID: parts[2]}
}

type reviewDecisionBody struct {
	Note                    string          `json:"note,omitempty"`
	ExpectedEvidenceVersion json.RawMessage `json:"expected_evidence_version,omitempty"`
}

func (s *Server) decideReview(w http.ResponseWriter, r *http.Request, p *principal, approve bool) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.knowledgeOn(w, r) {
		return
	}
	var b reviewDecisionBody
	if r.ContentLength != 0 {
		if e := s.decodeJSON(w, r, &b); e != nil {
			s.writeError(w, r, e)
			return
		}
	}
	decision := knowledge.ReviewDecision{Approve: approve, Note: b.Note}
	if b.ExpectedEvidenceVersion != nil {
		err := json.Unmarshal(b.ExpectedEvidenceVersion, &decision.ExpectedEvidenceVersion)
		if err != nil || strings.TrimSpace(decision.ExpectedEvidenceVersion) == "" || len(decision.ExpectedEvidenceVersion) > 128 {
			s.writeError(w, r, badRequest("invalid_argument", "expected_evidence_version must be a nonempty string up to 128 bytes"))
			return
		}
	}
	it, change, err := s.st.Knowledge.DecideReview(r.Context(), viewer(p), pathID(r), decision)
	if err != nil {
		s.knowledgeError(w, r, "decide review", err)
		return
	}
	out := map[string]any{"item": viewReview(it, p.name)}
	if change != nil {
		out["entity_change"] = viewChange(*change)
	}
	s.writeJSON(w, r, http.StatusOK, out)
}

func (s *Server) approveReview(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideReview(w, r, p, true)
}

func (s *Server) rejectReview(w http.ResponseWriter, r *http.Request, p *principal) {
	s.decideReview(w, r, p, false)
}
