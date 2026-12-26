package providers

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"strings"
)

// AutoTLSMaterial holds optional per-Connection certificate material fetched
// from Security (OpenBao). There is intentionally no manual TLS mode field or
// InsecureSkipVerify option: TLS behavior is derived strictly from the
// endpoint scheme and supplied material.
type AutoTLSMaterial struct {
	CustomCAPEM    []byte
	ClientCertPEM  []byte
	ClientKeyPEM   []byte
}

// DeriveTLSConfig derives a hardened per-Connection *tls.Config from endpoint
// scheme and optional certificate material.
//   - http://  -> rejects any TLS material; returns nil.
//   - https:// -> MinVersion TLS 1.2, hostname verification always enabled,
//                 system roots unless CustomCAPEM is provided, mTLS when both
//                 ClientCertPEM and ClientKeyPEM are provided.
func DeriveTLSConfig(endpointURL string, mat AutoTLSMaterial) (*tls.Config, string, error) {
	hasCA := len(mat.CustomCAPEM) > 0
	hasCert := len(mat.ClientCertPEM) > 0
	hasKey := len(mat.ClientKeyPEM) > 0

	if hasCert != hasKey {
		return nil, "", errors.New("providers: client certificate and private key must both be provided")
	}

	lower := strings.ToLower(strings.TrimSpace(endpointURL))
	if strings.HasPrefix(lower, "http://") {
		if hasCA || hasCert || hasKey {
			return nil, "", errors.New("providers: TLS material is not allowed for http:// endpoints")
		}
		return nil, "none", nil
	}
	if !strings.HasPrefix(lower, "https://") {
		return nil, "", errors.New("providers: endpoint scheme must be https:// or approved http://")
	}

	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: false,
	}
	mode := "https_system_ca"

	if hasCA {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(mat.CustomCAPEM) {
			return nil, "", errors.New("providers: invalid custom CA certificate PEM")
		}
		cfg.RootCAs = pool
		mode = "https_custom_ca"
	}

	if hasCert && hasKey {
		pair, err := tls.X509KeyPair(mat.ClientCertPEM, mat.ClientKeyPEM)
		if err != nil {
			return nil, "", fmt.Errorf("providers: invalid client certificate/key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
		if hasCA {
			mode = "mtls_custom_ca"
		} else {
			mode = "mtls_system_ca"
		}
	}

	return cfg, mode, nil
}
