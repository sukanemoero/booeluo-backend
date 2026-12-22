// Package provider defines the capability-specific contracts of external
// AI providers (S2): vision recognition, embeddings and reranking. They are
// deliberately narrow instead of one generic "chat" call, so every
// capability carries its own input/output validation.
//
// Rules shared by every capability:
//   - Inputs are application-bound: images are verified derivative bytes
//     (never a URL the provider would fetch), candidate documents carry
//     immutable application IDs, and model output can never choose an ID,
//     URL, path, job or mutation.
//   - Results carry CallInfo: the provider request ID, reported model and
//     upstream, usage and cost exactly as reported (cost as a decimal
//     string, never a float), so budget settlement and audit records use
//     real accounting.
//   - Failures are *Error values with a jobs.FailureClass; see
//     internal/infrastructure/providers for the HTTP mapping.
//
// The package has no infrastructure dependency.
package provider

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/sukanemoero/booeluo-backend/internal/core/jobs"
)

// Image media types accepted for provider transfer.
const (
	MediaJPEG = "image/jpeg"
	MediaPNG  = "image/png"
	MediaWEBP = "image/webp"
)

// Default bounds of transferred images. The preprocessing derivative for
// remote models has a long side of at most 1536 pixels; originals are
// never sent.
const (
	DefaultMaxLongSide    = 1536
	DefaultMaxImageBytes  = 4 << 20
	MaxTextInputBytes     = 8 << 10
	MaxEmbedItems         = 16
	MaxRerankCandidates   = 16
	MaxRerankDocumentText = 2000
	MaxRerankQueryText    = 1000
)

// Image is one verified derivative image to transfer (bytes only; the
// adapter encodes it as a data URL).
type Image struct {
	MediaType string
	Data      []byte
	// SHA256 is the digest of Data recorded in the artifact manifest; the
	// adapter re-verifies it before sending.
	SHA256 [32]byte
	// Width and Height are the derivative's pixel dimensions.
	Width, Height int
}

// Validate checks the image against the transfer bounds.
func (im Image) Validate(maxLongSide, maxBytes int) error {
	switch im.MediaType {
	case MediaJPEG, MediaPNG, MediaWEBP:
	default:
		return fmt.Errorf("%w: image media type %q is not transferable", jobs.ErrInvalidArgument, im.MediaType)
	}
	if len(im.Data) == 0 || len(im.Data) > maxBytes {
		return fmt.Errorf("%w: image size %d outside 1..%d bytes", jobs.ErrInvalidArgument, len(im.Data), maxBytes)
	}
	if im.Width < 1 || im.Height < 1 || max(im.Width, im.Height) > maxLongSide {
		return fmt.Errorf("%w: image %dx%d exceeds the long side bound %d", jobs.ErrInvalidArgument, im.Width, im.Height, maxLongSide)
	}
	if sha256.Sum256(im.Data) != im.SHA256 {
		return fmt.Errorf("%w: image bytes do not match the recorded digest", jobs.ErrInputMismatch)
	}
	return nil
}

// Usage is the provider-reported usage of one request. Cost is the
// decimal string the provider returned ("" when it reported none).
type Usage struct {
	PromptTokens     int64  `json:"prompt_tokens,omitempty"`
	CompletionTokens int64  `json:"completion_tokens,omitempty"`
	TotalTokens      int64  `json:"total_tokens,omitempty"`
	ReasoningTokens  int64  `json:"reasoning_tokens,omitempty"`
	CachedTokens     int64  `json:"cached_tokens,omitempty"`
	ImageTokens      int64  `json:"image_tokens,omitempty"`
	TextTokens       int64  `json:"text_tokens,omitempty"`
	SearchUnits      int64  `json:"search_units,omitempty"`
	Cost             string `json:"cost,omitempty"`
	IsBYOK           bool   `json:"is_byok,omitempty"`
}

// CostReported reports whether the provider returned a cost.
func (u Usage) CostReported() bool { return u.Cost != "" }

// CallInfo is the safe metadata of one provider request.
type CallInfo struct {
	// RequestID is the provider's request/generation ID (sanitized).
	RequestID string
	// Model and Upstream are what the provider reported ("" when absent;
	// OpenRouter embeddings report no upstream).
	Model    string
	Upstream string
	Usage    Usage
	// HTTPStatus is the final HTTP status (0 when no response).
	HTTPStatus int
	Duration   time.Duration
	// FinishReason is the chat finish reason (vision only).
	FinishReason string
}

// Outcome is what is known about a request's execution, which decides
// the budget settlement.
type Outcome string

// Outcomes.
const (
	// OutcomeNotSent: nothing reached the provider (local validation,
	// dial failure). Settle as failed with zero cost.
	OutcomeNotSent Outcome = "not_sent"
	// OutcomeRejected: the provider answered with a definite rejection
	// before inference (4xx such as 400/401/402/403/404/413/429).
	OutcomeRejected Outcome = "rejected"
	// OutcomeCompleted: the provider answered 200 (the result may still
	// fail local validation; it was billed).
	OutcomeCompleted Outcome = "completed"
	// OutcomeUnknown: the request may have executed and been billed
	// (timeout after send, 5xx, lost or unparseable usage).
	OutcomeUnknown Outcome = "unknown"
)

// Error is a classified provider failure. Message is safe to persist and
// show (jobs.SafeMessage applied); Err is for logs only and never carries
// a request or response body.
type Error struct {
	Class      jobs.FailureClass
	Code       string
	Message    string
	HTTPStatus int
	// RetryAfter is the provider's requested minimum delay (capped).
	RetryAfter time.Duration
	Outcome    Outcome
	// Info is the metadata known when the failure happened (usage of a
	// billed but invalid response, request ID).
	Info CallInfo
	Err  error
}

func (e *Error) Error() string {
	s := fmt.Sprintf("provider %s (%s): %s", e.Code, e.Class, e.Message)
	if e.HTTPStatus != 0 {
		s += fmt.Sprintf(" [http %d]", e.HTTPStatus)
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	return s
}

func (e *Error) Unwrap() error { return e.Err }

// Retryable reports whether the failure class allows another attempt.
func (e *Error) Retryable() bool { return e.Class.Category() == jobs.CategoryTransient }

// NewError builds an Error with a safe message.
func NewError(class jobs.FailureClass, code, message string, outcome Outcome, err error) *Error {
	return &Error{Class: class, Code: code, Message: jobs.SafeMessage(message), Outcome: outcome, Err: err}
}

// AsError returns the *Error in err's chain.
func AsError(err error) (*Error, bool) {
	var pe *Error
	ok := errors.As(err, &pe)
	return pe, ok
}

// ---- Vision -------------------------------------------------------------

// TaxonomyVersion is the version of the routing vocabulary below. The
// vocabulary is application data: the model can only choose among it.
const TaxonomyVersion = "vision-taxonomy-v1"

// Vision vocabularies.
var (
	Domains      = []string{"acg", "general", "mixed", "unknown"}
	Media        = []string{"illustration", "photography", "3d", "pixel_art", "mixed", "unknown"}
	Subjects     = []string{"character", "landscape", "architecture", "animal", "object", "text", "other"}
	Compositions = []string{"single_scene", "manga", "collage", "screenshot", "unknown"}
)

// Vision output bounds.
const (
	MaxCaptionRunes = 400
	MaxTags         = 24
	MaxTagRunes     = 48
	MaxSubjects     = 6
)

// VisionRequest is one whole-image recognition request.
type VisionRequest struct {
	Image Image
}

// Classification is the routing classification of an image.
type Classification struct {
	Domain          string              `json:"domain"`
	Medium          string              `json:"medium"`
	Subjects        []string            `json:"subjects"`
	Composition     string              `json:"composition"`
	Understanding   *ImageUnderstanding `json:"understanding,omitempty"`
	SubjectAnalysis *SubjectAnalysis    `json:"subject_analysis,omitempty"`
}

// VisionResult is a validated recognition result.
type VisionResult struct {
	Classification Classification
	Caption        string
	// Tags are normalized general tag candidates (lowercase, underscores).
	Tags []string
	// ContentRating is the validated optional metadata JSON. It is never a
	// native Booru rating. The vision worker binds it to evidence.
	ContentRating     []byte
	ContentRatingTags []string
	// Normalization is set when the model output had to be normalized
	// onto the vocabularies (provenance; nil when it matched exactly).
	Normalization *Normalization
	Info          CallInfo
}

// Recognizer runs vision recognition.
type Recognizer interface {
	Recognize(ctx context.Context, req VisionRequest) (VisionResult, error)
}

// ValidateClassification checks c against the vocabularies. The error
// names the offending field, never the raw model text.
func ValidateClassification(c Classification) error {
	for _, f := range []struct {
		name, v string
		set     []string
	}{{"domain", c.Domain, Domains}, {"medium", c.Medium, Media}, {"composition", c.Composition, Compositions}} {
		if !oneOf(f.v, f.set) {
			return fmt.Errorf("%w: classification field %s is outside the vocabulary", jobs.ErrInvalidArgument, f.name)
		}
	}
	if len(c.Subjects) > MaxSubjects {
		return fmt.Errorf("%w: classification field subjects has too many items", jobs.ErrInvalidArgument)
	}
	seen := map[string]bool{}
	for _, s := range c.Subjects {
		if !oneOf(s, Subjects) || seen[s] {
			return fmt.Errorf("%w: classification field subjects is outside the vocabulary or duplicated", jobs.ErrInvalidArgument)
		}
		seen[s] = true
	}
	if c.Understanding != nil {
		if _, err := NormalizeUnderstanding(*c.Understanding); err != nil {
			return err
		}
	}
	if c.SubjectAnalysis != nil {
		if c.Understanding == nil {
			return badSubject("requires image understanding")
		}
		if _, err := NormalizeSubjectAnalysis(*c.SubjectAnalysis); err != nil {
			return err
		}
	}
	return nil
}

// Normalization bounds of the recorded raw model values.
const (
	MaxRawValueRunes = 64
	MaxRawSubjects   = 2 * MaxSubjects
)

// Normalization records how a model classification was normalized: the
// normalized field names (stable order) and the raw model values of those
// fields, sanitized (printable runes only) and bounded. Raw values are
// untrusted model text kept only for provenance; they never route.
type Normalization struct {
	Fields []string       `json:"fields"`
	Raw    map[string]any `json:"raw"`
	// RawSubjectsTruncated is set when the raw subjects list was longer
	// than MaxRawSubjects (only the first ones are recorded).
	RawSubjectsTruncated bool `json:"raw_subjects_truncated,omitempty"`
}

// Changed reports whether any field was normalized.
func (n Normalization) Changed() bool { return len(n.Fields) > 0 }

// vocabKey canonicalizes a vocabulary value: trimmed, lowercase, spaces and
// hyphens as underscores, repeated underscores collapsed.
func vocabKey(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.Map(func(r rune) rune {
		if r == '-' || unicode.IsSpace(r) {
			return '_'
		}
		return r
	}, s)
	for strings.Contains(s, "__") {
		s = strings.ReplaceAll(s, "__", "_")
	}
	return strings.Trim(s, "_")
}

// SanitizeRaw bounds an untrusted model string for provenance records:
// invalid UTF-8 and non-printable runes are dropped, at most
// MaxRawValueRunes runes are kept.
func SanitizeRaw(s string) string {
	var b strings.Builder
	n := 0
	for _, r := range strings.ToValidUTF8(s, "") {
		if !unicode.IsPrint(r) {
			continue
		}
		if n == MaxRawValueRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}

// NormalizeClassification maps a model classification onto the
// vocabularies tolerantly (upstreams do not all enforce json_schema enums):
// values are canonicalized (vocabKey); an out-of-vocabulary domain, medium
// or composition becomes "unknown" and an out-of-vocabulary subject
// "other"; subjects are deduplicated (first occurrence kept) and cut to
// MaxSubjects. Every changed field is listed with its sanitized raw value.
// The result always passes ValidateClassification.
func NormalizeClassification(c Classification) (Classification, Normalization) {
	n := Normalization{Fields: []string{}, Raw: map[string]any{}}
	one := func(name, v string, set []string) string {
		out := vocabKey(v)
		if !oneOf(out, set) {
			out = "unknown"
		}
		if out != v {
			n.Fields = append(n.Fields, name)
			n.Raw[name] = SanitizeRaw(v)
		}
		return out
	}
	out := Classification{Domain: one("domain", c.Domain, Domains), Medium: one("medium", c.Medium, Media),
		Composition: one("composition", c.Composition, Compositions), Subjects: []string{}}
	seen := map[string]bool{}
	changed := false
	for _, s := range c.Subjects {
		k := vocabKey(s)
		if !oneOf(k, Subjects) {
			k = "other"
		}
		if k != s || seen[k] || len(out.Subjects) == MaxSubjects {
			changed = true
		}
		if seen[k] || len(out.Subjects) == MaxSubjects {
			continue
		}
		seen[k] = true
		out.Subjects = append(out.Subjects, k)
	}
	if changed {
		n.Fields = append(n.Fields, "subjects")
		raw := c.Subjects
		if len(raw) > MaxRawSubjects {
			raw, n.RawSubjectsTruncated = raw[:MaxRawSubjects], true
		}
		rs := make([]string, len(raw))
		for i, s := range raw {
			rs[i] = SanitizeRaw(s)
		}
		n.Raw["subjects"] = rs
	}
	slices.Sort(n.Fields)
	return out, n
}

// ValidateCaption checks a model caption: valid UTF-8, no control
// characters, 1..MaxCaptionRunes runes after trimming.
func ValidateCaption(s string) (string, error) {
	s = strings.TrimSpace(s)
	n := utf8.RuneCountInString(s)
	if !utf8.ValidString(s) || n == 0 || n > MaxCaptionRunes {
		return "", fmt.Errorf("%w: caption must be 1..%d characters", jobs.ErrInvalidArgument, MaxCaptionRunes)
	}
	if strings.IndexFunc(s, unicode.IsControl) >= 0 {
		return "", fmt.Errorf("%w: caption contains control characters", jobs.ErrInvalidArgument)
	}
	return s, nil
}

// NormalizeTag normalizes a model tag candidate (trim, lowercase, inner
// whitespace to underscores) and rejects anything that is not a plain
// tag: control characters, URL/path-like content, Booru metatag syntax.
func NormalizeTag(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.Join(strings.Fields(s), "_")
	n := utf8.RuneCountInString(s)
	bad := func(why string) (string, error) {
		return "", fmt.Errorf("%w: tag %s", jobs.ErrInvalidArgument, why)
	}
	if !utf8.ValidString(s) || n == 0 || n > MaxTagRunes {
		return bad(fmt.Sprintf("must be 1..%d characters", MaxTagRunes))
	}
	for _, r := range s {
		if unicode.IsControl(r) || r == '/' || r == '\\' || r == '*' || r == ',' || r == '"' || r == '<' || r == '>' {
			return bad("contains a forbidden character")
		}
		if !(unicode.IsLetter(r) || unicode.IsNumber(r) || strings.ContainsRune("_-()'.!?&+", r)) {
			return bad("contains a forbidden character")
		}
	}
	// Booru search/metatag syntax and URL schemes are not tags.
	if strings.HasPrefix(s, "-") || strings.HasPrefix(s, "~") || strings.Contains(s, "://") ||
		strings.ContainsRune(s, ':') {
		return bad("looks like a metatag or URL")
	}
	return s, nil
}

func oneOf(s string, set []string) bool {
	for _, v := range set {
		if s == v {
			return true
		}
	}
	return false
}

// ---- Embeddings ---------------------------------------------------------

// EmbedItem is one input of an embedding request: text only, image only
// or mixed (both).
type EmbedItem struct {
	Text  string
	Image *Image
}

// Modality names the item's modality.
func (it EmbedItem) Modality() string {
	switch {
	case it.Image != nil && it.Text != "":
		return "mixed"
	case it.Image != nil:
		return "image"
	case it.Text != "":
		return "text"
	}
	return "empty"
}

// EmbedRequest is a batch of embedding inputs.
type EmbedRequest struct {
	Items []EmbedItem
	// InputType is an optional role hint (e.g. search_query,
	// search_document); recorded in the profile when used.
	InputType string
}

// EmbedResult holds one validated vector per item, in item order.
type EmbedResult struct {
	Vectors [][]float32
	// Dimension is the actual returned dimension (equal for all vectors).
	Dimension int
	Info      CallInfo
}

// Embedder computes embeddings.
type Embedder interface {
	Embed(ctx context.Context, req EmbedRequest) (EmbedResult, error)
}

// ---- Rerank -------------------------------------------------------------

// QueryOrigin states where a rerank query text came from.
type QueryOrigin string

// Query origins.
const (
	// QueryText: the user's own text query.
	QueryText QueryOrigin = "text"
	// QueryCaptionAssisted: an image-origin search whose existing caption
	// (with provenance) is used as the text query. It is not native
	// image-to-image ranking and never visual identity evidence.
	QueryCaptionAssisted QueryOrigin = "caption_assisted"
)

// RerankQuery is the text query.
type RerankQuery struct {
	Text   string
	Origin QueryOrigin
	// CaptionRef is the provenance (observation/snapshot ID) of the
	// caption used by a caption_assisted query; required exactly then.
	CaptionRef string
}

// RerankCandidate is one text document (a caption or tag list) bound to
// an immutable application ID. Documents are TEXT ONLY by owner decision:
// the type has no image field, so no image can reach the reranker.
type RerankCandidate struct {
	ID   string
	Text string
}

// RerankRequest ranks a bounded existing candidate set.
type RerankRequest struct {
	Query      RerankQuery
	Candidates []RerankCandidate
	// TopN bounds the returned results (<= len(Candidates)).
	TopN int
}

// Validate checks the request.
func (r RerankRequest) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: rerank: %s", jobs.ErrInvalidArgument, fmt.Sprintf(format, a...))
	}
	if err := validText(r.Query.Text, MaxRerankQueryText); err != nil {
		return bad("query: %v", err)
	}
	switch r.Query.Origin {
	case QueryText:
		if r.Query.CaptionRef != "" {
			return bad("a text query has no caption reference")
		}
	case QueryCaptionAssisted:
		if r.Query.CaptionRef == "" || !printableID(r.Query.CaptionRef) {
			return bad("a caption_assisted query needs a caption provenance reference")
		}
	default:
		return bad("unknown query origin %q", r.Query.Origin)
	}
	if len(r.Candidates) == 0 || len(r.Candidates) > MaxRerankCandidates {
		return bad("candidate count must be 1..%d", MaxRerankCandidates)
	}
	seen := map[string]bool{}
	for i, c := range r.Candidates {
		if !printableID(c.ID) || seen[c.ID] {
			return bad("candidate %d id is invalid or duplicated", i)
		}
		seen[c.ID] = true
		if err := validText(c.Text, MaxRerankDocumentText); err != nil {
			return bad("candidate %d text: %v", i, err)
		}
	}
	if r.TopN < 1 || r.TopN > len(r.Candidates) {
		return bad("top_n must be 1..%d", len(r.Candidates))
	}
	return nil
}

// ScoreDirection of rerank relevance scores.
const ScoreHigherIsMoreRelevant = "higher_is_more_relevant"

// Ranked is one rerank result bound to its candidate.
type Ranked struct {
	CandidateID string
	// Index is the candidate's position in the request.
	Index int
	// Score is the raw relevance score (not a probability).
	Score float64
	// Rank is 1-based.
	Rank int
}

// RerankResult is the validated ranking.
type RerankResult struct {
	Origin     QueryOrigin
	CaptionRef string
	// ScoreDirection is always ScoreHigherIsMoreRelevant.
	ScoreDirection string
	Ranked         []Ranked
	Info           CallInfo
}

// Reranker ranks candidates.
type Reranker interface {
	Rerank(ctx context.Context, req RerankRequest) (RerankResult, error)
}

func validText(s string, maxBytes int) error {
	if strings.TrimSpace(s) == "" || len(s) > maxBytes || !utf8.ValidString(s) {
		return fmt.Errorf("must be non-empty valid UTF-8 of at most %d bytes", maxBytes)
	}
	if strings.IndexFunc(s, func(r rune) bool { return unicode.IsControl(r) && r != '\n' && r != '\t' }) >= 0 {
		return errors.New("contains control characters")
	}
	return nil
}

func printableID(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
