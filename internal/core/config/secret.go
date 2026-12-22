package config

import "github.com/sukanemoero/booeluo-backend/internal/core/secrets"

// Secret holds a sensitive value; see secrets.Secret. Its formatting,
// logging and marshaling methods never reveal the value; call Reveal only
// where the value is handed to a client library.
type Secret = secrets.Secret

// NewSecret wraps a sensitive value.
func NewSecret(v string) Secret { return secrets.New(v) }
