// Package rerank orchestrates optional reranking of a bounded, immutable
// candidate set through a Reranker port (implemented by the provider
// adapters; a deterministic mock lives in rerank/mock).
//
// Honest modalities: the supported rerank API shape takes a TEXT query and
// candidate documents (text, image or text+image). Capabilities are
// represented separately (text->text, text->image, text->mixed,
// image->image) and checked before a request; image->image is never
// claimed from the text-query API. An image-origin request may only use
// the explicit caption_assisted strategy, with the caption's observation
// and snapshot recorded as provenance.
//
// Responses are validated strictly: every returned index is in range and
// unique, the count is at most top_n, scores are finite, and scores are
// mapped back onto the stable candidate IDs (input order preserved). The
// original retrieval order and distances are never modified.
//
// A failure is never silent: when the rerank is optional the run reports
// status fallback (the caller serves the original order and the API says
// so); when required, status failed and knowledge.ErrRerankFailed.
package rerank

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"

	"github.com/sukanemoero/booeluo-backend/internal/core/content"
	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
	"github.com/sukanemoero/booeluo-backend/internal/core/knowledge"
	"github.com/sukanemoero/booeluo-backend/internal/core/vectors"
)

// Capability is one rerank modality.
type Capability string

// Capabilities.
const (
	TextToText   Capability = "text_to_text"
	TextToImage  Capability = "text_to_image"
	TextToMixed  Capability = "text_to_mixed"
	ImageToImage Capability = "image_to_image"
)

// Capabilities is what a rerank profile has been verified to support.
type Capabilities struct {
	TextToText   bool
	TextToImage  bool
	TextToMixed  bool
	ImageToImage bool
	// MaxDocuments bounds one request (0: no extra bound).
	MaxDocuments int
}

// Has reports whether c is supported.
func (c Capabilities) Has(k Capability) bool {
	switch k {
	case TextToText:
		return c.TextToText
	case TextToImage:
		return c.TextToImage
	case TextToMixed:
		return c.TextToMixed
	case ImageToImage:
		return c.ImageToImage
	}
	return false
}

// Document is one candidate sent to the reranker. Image references are
// application-bound verified stored revisions (or region artifacts); the
// adapter resolves bytes only after its own authorization checks. Text is
// a caption or tag text of the candidate.
type Document struct {
	Text       string
	Image      *content.RevisionRef
	ArtifactID string
}

// Request is a bounded rerank request.
type Request struct {
	// TransferAssets are trusted retrieval provenance, never sent upstream.
	TransferAssets []string
	ProfileID string
	Query     string
	Documents []Document
	TopN      int
}

// Result is one returned (index, score) pair.
type Result struct {
	Index int
	Score float64
}

// Response is the reranker output.
type Response struct {
	Results []Result
}

// Reranker is the provider port.
type Reranker interface {
	Capabilities(ctx context.Context, profileID string) (Capabilities, error)
	Rerank(ctx context.Context, r Request) (Response, error)
}

// Error is a classified port failure; adapters return it so the run can
// record a safe code and failure class. Other errors are classified as
// transient "rerank_error".
type Error struct {
	Code  string
	Class jobs.FailureClass
	Err   error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return "rerank " + e.Code + ": " + e.Err.Error()
	}
	return "rerank " + e.Code
}

func (e *Error) Unwrap() error { return e.Err }

// Query is the resolved query text and its provenance.
type Query struct {
	Strategy knowledge.RerankStrategy
	Text     string
	// Caption provenance (caption_assisted only).
	CaptionObservationID string
	CaptionSnapshotID    string
}

// Validate checks the query against its strategy.
func (q Query) Validate() error {
	if err := knowledge.ValidateQueryText(q.Text); err != nil {
		return err
	}
	switch q.Strategy {
	case knowledge.StrategyTextQuery:
		if q.CaptionObservationID != "" || q.CaptionSnapshotID != "" {
			return fmt.Errorf("%w: text_query has no caption provenance", jobs.ErrInvalidArgument)
		}
	case knowledge.StrategyCaptionAssisted:
		if !content.ValidUUID(q.CaptionObservationID) {
			return fmt.Errorf("%w: caption_assisted needs the caption observation", jobs.ErrInvalidArgument)
		}
		if q.CaptionSnapshotID != "" && !content.ValidUUID(q.CaptionSnapshotID) {
			return fmt.Errorf("%w: caption snapshot id is invalid", jobs.ErrInvalidArgument)
		}
	default:
		return fmt.Errorf("%w: unknown rerank strategy %q", jobs.ErrInvalidArgument, q.Strategy)
	}
	return nil
}

// Input is one candidate with what can be sent for it.
type Input struct {
	CandidateID string
	Text        string
	Image       *content.RevisionRef
	ArtifactID  string
}

// Plan is a validated rerank invocation.
type Plan struct {
	TransferAssets []string
	ProfileID  string
	Query      Query
	Candidates []Input
	TopN       int
	Required   bool
	WithImages bool
}

// Outcome is the result of Run: the run record to persist. On fallback
// Scores is empty and the caller keeps the original order.
type Outcome struct {
	Status     string
	Capability Capability
	ErrorCode  string
	ErrorClass jobs.FailureClass
	TopN       int
	Scores     []knowledge.RerankScore
}

// Run checks the capability, sends one bounded request, validates the
// response and maps scores to candidate IDs. It never returns an error
// for an optional rerank failure: the outcome reports fallback. A required
// rerank failure returns the failed outcome and knowledge.ErrRerankFailed.
// Programming/validation errors of the plan itself are returned as
// jobs.ErrInvalidArgument before anything is sent.
func Run(ctx context.Context, rr Reranker, p Plan) (Outcome, error) {
	if err := p.Query.Validate(); err != nil {
		return Outcome{}, err
	}
	if !jobs.ValidProfileID(p.ProfileID) {
		return Outcome{}, fmt.Errorf("%w: rerank profile id is invalid", jobs.ErrInvalidArgument)
	}
	n := len(p.Candidates)
	if n > vectors.MaxTopK {
		return Outcome{}, fmt.Errorf("%w: at most %d candidates", jobs.ErrInvalidArgument, vectors.MaxTopK)
	}
	topN := p.TopN
	if topN <= 0 || topN > n {
		topN = n
	}
	seen := map[string]bool{}
	for _, c := range p.Candidates {
		if !content.ValidUUID(c.CandidateID) || seen[c.CandidateID] {
			return Outcome{}, fmt.Errorf("%w: candidate ids must be unique UUIDs", jobs.ErrInvalidArgument)
		}
		seen[c.CandidateID] = true
	}
	capab := TextToText
	if p.WithImages {
		capab = TextToImage
		for _, c := range p.Candidates {
			if c.Text != "" {
				capab = TextToMixed
				break
			}
		}
	}
	out := Outcome{Capability: capab, TopN: max(topN, 1)}
	fail := func(code string, class jobs.FailureClass) (Outcome, error) {
		out.ErrorCode, out.ErrorClass = code, class
		if p.Required {
			out.Status = knowledge.RerankFailed
			return out, fmt.Errorf("%w: %s", knowledge.ErrRerankFailed, code)
		}
		out.Status = knowledge.RerankFallback
		return out, nil
	}
	if n == 0 {
		return fail("no_candidates", jobs.ClassInvalidInput)
	}
	if rr == nil {
		return fail("reranker_not_configured", jobs.ClassBlockedAuthPaymentConfig)
	}
	caps, err := rr.Capabilities(ctx, p.ProfileID)
	if err != nil {
		code, class := classify(err)
		return fail(code, class)
	}
	if !caps.Has(capab) {
		return fail("capability_unavailable", jobs.ClassUnsupportedCapability)
	}
	if caps.MaxDocuments > 0 && n > caps.MaxDocuments {
		return fail("too_many_documents", jobs.ClassUnsupportedCapability)
	}
	docs := make([]Document, n)
	for i, c := range p.Candidates {
		d := Document{Text: c.Text}
		if p.WithImages {
			if c.Image == nil {
				return fail("candidate_image_unavailable", jobs.ClassInvalidInput)
			}
			d.Image, d.ArtifactID = c.Image, c.ArtifactID
		} else if c.Text == "" {
			return fail("candidate_text_unavailable", jobs.ClassInvalidInput)
		}
		docs[i] = d
	}
	resp, err := rr.Rerank(ctx, Request{TransferAssets:p.TransferAssets,ProfileID: p.ProfileID, Query: p.Query.Text, Documents: docs, TopN: topN})
	if err != nil {
		code, class := classify(err)
		return fail(code, class)
	}
	scores, err := MapScores(resp, p.Candidates, topN)
	if err != nil {
		return fail("invalid_response", jobs.ClassDataIntegrity)
	}
	out.Status, out.Scores = knowledge.RerankSucceeded, scores
	return out, nil
}

// MapScores validates a response (indexes in range and unique, count at
// most topN, finite scores) and maps it to candidate IDs ordered by score
// (higher is better; ties keep the original candidate order).
func MapScores(resp Response, cands []Input, topN int) ([]knowledge.RerankScore, error) {
	if len(resp.Results) == 0 || len(resp.Results) > topN {
		return nil, fmt.Errorf("rerank: %d results for top_n %d", len(resp.Results), topN)
	}
	seen := make(map[int]bool, len(resp.Results))
	for _, r := range resp.Results {
		if r.Index < 0 || r.Index >= len(cands) {
			return nil, fmt.Errorf("rerank: index %d out of range", r.Index)
		}
		if seen[r.Index] {
			return nil, fmt.Errorf("rerank: duplicate index %d", r.Index)
		}
		if math.IsNaN(r.Score) || math.IsInf(r.Score, 0) {
			return nil, errors.New("rerank: non-finite score")
		}
		seen[r.Index] = true
	}
	res := append([]Result(nil), resp.Results...)
	// Stable order: score descending, then original candidate order.
	for i := 1; i < len(res); i++ {
		for j := i; j > 0 && less(res[j], res[j-1]); j-- {
			res[j], res[j-1] = res[j-1], res[j]
		}
	}
	out := make([]knowledge.RerankScore, len(res))
	for i, r := range res {
		out[i] = knowledge.RerankScore{CandidateID: cands[r.Index].CandidateID, Rank: i, Score: r.Score}
	}
	return out, nil
}

func less(a, b Result) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.Index < b.Index
}

var codeRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func classify(err error) (string, jobs.FailureClass) {
	var e *Error
	if errors.As(err, &e) && codeRe.MatchString(e.Code) && e.Class.Valid() {
		return e.Code, e.Class
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout", jobs.ClassTransient
	}
	return "rerank_error", jobs.ClassTransient
}
