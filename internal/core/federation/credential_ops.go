package federation

// CredentialOperation records durable idempotency and reconciliation metadata
// for a write-only credential mutation. It NEVER stores raw secret bytes.
type CredentialOperation struct {
	Principal         string
	CredentialName    string
	OperationID       string
	ResourceID        int64
	ExpectedVersion   int
	ReplaceBundle     bool
	IntentFingerprint string
	State             string // pending | committed | failed | ambiguous
	CredentialVersion int
	HasAPIKey         bool
	HasCustomCA       bool
	HasClientMTLS     bool
}
