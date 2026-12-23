package contentrating

import (
	"context"

	"github.com/sukanemoero/booeluo-backend/internal/core/provider"
)

// ContractVersion identifies the independently versioned moderation contract.
// It is not an authorization decision or a canonical Booru rating.
const ContractVersion = "booeluo-content-rating-v1"

// Result contains only bounded moderation labels and safe call metadata.
// No caption, ordinary image classification, or subject analysis is produced.
type Result struct {
	Summary      Summary
	Categories   []string
	DetailReason DetailReason
	Info         provider.CallInfo
}

// Recognizer is the independent image content classification port.
type Recognizer interface {
	Classify(context.Context, provider.Image) (Result, error)
	Estimate(w, h int) string
}
