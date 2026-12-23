package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/sukanemoero/booeluo-backend/internal/core/secrets"
)

// TLSMaterial is resolved PEM material for one TLS client or server. Each
// part is optional. CAFile, CertFile and KeyFile are set when that part was
// read from its *_file setting (an adapter may hand such paths to a client
// library that reloads them); the PEM content is always present.
type TLSMaterial struct {
	CA   []byte
	Cert []byte
	Key  Secret

	CAFile, CertFile, KeyFile string
}

// Empty reports whether no TLS material is present.
func (m TLSMaterial) Empty() bool { return len(m.CA) == 0 && len(m.Cert) == 0 && m.Key.Empty() }

// FilesOnly reports whether every present part was read from its file
// setting (and at least one part is present).
func (m TLSMaterial) FilesOnly() bool {
	if m.Empty() {
		return false
	}
	return (len(m.CA) == 0 || m.CAFile != "") && (len(m.Cert) == 0 || m.CertFile != "") && (m.Key.Empty() || m.KeyFile != "")
}

// paired reports whether the certificate and key are present together.
func (m TLSMaterial) paired() bool { return (len(m.Cert) == 0) == m.Key.Empty() }

// CertPool returns the CA bundle as a pool, or nil without a CA.
func (m TLSMaterial) CertPool() (*x509.CertPool, error) {
	if len(m.CA) == 0 {
		return nil, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(m.CA) {
		return nil, errors.New("CA bundle contains no PEM certificate")
	}
	return pool, nil
}

// KeyPair returns the certificate and key as a tls.Certificate. ok is false
// without a certificate. Errors never include key material.
func (m TLSMaterial) KeyPair() (cert tls.Certificate, ok bool, err error) {
	if len(m.Cert) == 0 && m.Key.Empty() {
		return tls.Certificate{}, false, nil
	}
	if len(m.Cert) == 0 || m.Key.Empty() {
		return tls.Certificate{}, false, errors.New("certificate and key must be set together")
	}
	c, err := tls.X509KeyPair(m.Cert, []byte(m.Key.Reveal()))
	if err != nil {
		return tls.Certificate{}, false, fmt.Errorf("certificate/key pair: %w", err)
	}
	return c, true, nil
}

// tlsItem names one part of a TLS material set.
type tlsItem struct {
	name   string // setting name, e.g. postgres.sslkey
	file   string
	value  Secret
	env    string // direct value variable (without prefix)
	dirKey string // key in the TLS directory
}

// resolveTLS resolves the CA, certificate and key of one TLS setting group
// (file > TLS directory key > inline value) and checks that the CA parses
// and the certificate matches the key.
func resolveTLS(r *secrets.Resolver, group, dir string, ca, cert, key tlsItem) (TLSMaterial, error) {
	var m TLSMaterial
	if dir != "" {
		// The directory must exist and hold at least one key this group
		// uses. Pairing is checked on the final material (below), so a
		// half-populated directory is fine when a file or inline setting
		// supplies the other half.
		var keys []string
		found := false
		for _, it := range []tlsItem{ca, cert, key} {
			if it.name == "" {
				continue
			}
			keys = append(keys, it.dirKey)
			_, err := secrets.ReadDirKey(dir, it.dirKey, secrets.MaxPEMBytes)
			switch {
			case err == nil:
				found = true
			case errors.Is(err, fs.ErrNotExist):
			default:
				return TLSMaterial{}, fmt.Errorf("%s: %w", group, err)
			}
		}
		if !found {
			note := ""
			if ca.name == "" {
				note = " (" + secrets.TLSKeyCA + " is not used here)"
			}
			return TLSMaterial{}, fmt.Errorf("%s: TLS directory %s contains none of %s%s", group, dir, strings.Join(keys, ", "), note)
		}
	}
	var errs []error
	get := func(it tlsItem) (Secret, string) {
		if it.name == "" {
			return Secret{}, ""
		}
		v, err := r.Resolve(secrets.Source{
			Name: it.name, Value: it.value, Env: envName(it.env), File: it.file,
			Dir: dir, Key: it.dirKey, Optional: true,
		}, secrets.ModePEM)
		if err != nil {
			errs = append(errs, err)
			return Secret{}, ""
		}
		file := ""
		if it.file != "" && !v.Empty() {
			file = it.file
		}
		return v, file
	}
	caV, caFile := get(ca)
	certV, certFile := get(cert)
	keyV, keyFile := get(key)
	if err := errors.Join(errs...); err != nil {
		return TLSMaterial{}, err
	}
	if !caV.Empty() {
		m.CA, m.CAFile = []byte(caV.Reveal()), caFile
	}
	if !certV.Empty() {
		m.Cert, m.CertFile = []byte(certV.Reveal()), certFile
	}
	m.Key, m.KeyFile = keyV, keyFile
	if !m.paired() {
		return TLSMaterial{}, fmt.Errorf("%s: certificate and key must be set together (from file, TLS directory or inline settings)", group)
	}
	if _, err := m.CertPool(); err != nil {
		return TLSMaterial{}, fmt.Errorf("%s: %w", ca.name, err)
	}
	if len(m.Cert) > 0 {
		if _, _, err := m.KeyPair(); err != nil {
			return TLSMaterial{}, fmt.Errorf("%s: %w", group, err)
		}
	}
	return m, nil
}

func envName(suffix string) string {
	if suffix == "" {
		return ""
	}
	return EnvPrefix + suffix
}
