// Package devcert generates short-lived self-signed certificates for local
// development with browser WebTransport.
//
// Chrome only accepts a certificate pinned through serverCertificateHashes if it
// is ECDSA P-256, currently valid, and its validity period (NotAfter-NotBefore)
// is at most 14 days. Certificates are held in memory only and rotated before
// they expire; the TLS config picks up the current one via GetCertificate.
package devcert

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"fmt"
	"math/big"
	"net"
	"sync"
	"time"
)

const (
	// Validity is the total certificate lifetime, kept under Chrome's 14 day cap.
	Validity = 10 * 24 * time.Hour
	// backdate tolerates small clock skew between server and browser.
	// It counts toward Validity, so the total stays at 10 days.
	backdate = time.Hour
	// RotateEvery is how often Run replaces the certificate.
	RotateEvery = 7 * 24 * time.Hour
)

type current struct {
	cert *tls.Certificate
	hash string // base64 (standard, padded) SHA-256 of the DER certificate
}

// Manager holds the current development certificate and rotates it.
type Manager struct {
	hosts []string

	mu  sync.RWMutex
	cur current
}

// New creates a Manager and generates the first certificate for hosts
// (DNS names or IP literals).
func New(hosts ...string) (*Manager, error) {
	if len(hosts) == 0 {
		hosts = []string{"localhost", "127.0.0.1", "::1"}
	}
	m := &Manager{hosts: hosts}
	if err := m.Rotate(); err != nil {
		return nil, err
	}
	return m, nil
}

// Rotate generates a new key and certificate and makes it current.
// Existing TLS sessions are unaffected; new handshakes use the new certificate.
func (m *Manager) Rotate() error {
	c, err := generate(m.hosts, time.Now())
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.cur = c
	m.mu.Unlock()
	return nil
}

// GetCertificate is suitable for tls.Config.GetCertificate.
func (m *Manager) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cur.cert, nil
}

// Hash returns the base64-encoded SHA-256 of the current DER certificate,
// the value a browser passes in serverCertificateHashes.
func (m *Manager) Hash() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cur.hash
}

// Run rotates the certificate every RotateEvery until ctx is cancelled.
// onRotate (optional) is called after each rotation with the new hash or an error.
func (m *Manager) Run(ctx context.Context, onRotate func(hash string, err error)) {
	t := time.NewTicker(RotateEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := m.Rotate()
			if onRotate != nil {
				onRotate(m.Hash(), err)
			}
		}
	}
}

func generate(hosts []string, now time.Time) (current, error) {
	key, keyErr := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if keyErr != nil {
		return current{}, fmt.Errorf("generating P-256 key: %w", keyErr)
	}

	serial, serialErr := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if serialErr != nil {
		return current{}, fmt.Errorf("generating serial: %w", serialErr)
	}

	notBefore := now.Add(-backdate).UTC()
	tmpl := x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: hosts[0]},
		NotBefore:             notBefore,
		NotAfter:              notBefore.Add(Validity),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}

	der, certErr := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if certErr != nil {
		return current{}, fmt.Errorf("creating certificate: %w", certErr)
	}
	leaf, parseErr := x509.ParseCertificate(der)
	if parseErr != nil {
		return current{}, fmt.Errorf("parsing certificate: %w", parseErr)
	}

	sum := sha256.Sum256(der)
	return current{
		cert: &tls.Certificate{
			Certificate: [][]byte{der},
			PrivateKey:  key,
			Leaf:        leaf,
		},
		hash: base64.StdEncoding.EncodeToString(sum[:]),
	}, nil
}
