package devcert

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"testing"
	"time"
)

func TestCertificateMeetsChromeHashRequirements(t *testing.T) {
	m, err := New()
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := m.GetCertificate(nil)
	leaf := cert.Leaf

	pub, ok := leaf.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != elliptic.P256() {
		t.Fatalf("want ECDSA P-256 key, got %T", leaf.PublicKey)
	}
	if d := leaf.NotAfter.Sub(leaf.NotBefore); d > 14*24*time.Hour {
		t.Fatalf("validity %v exceeds 14 days", d)
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		t.Fatalf("certificate not currently valid: %v - %v", leaf.NotBefore, leaf.NotAfter)
	}
	if err := leaf.VerifyHostname("localhost"); err != nil {
		t.Fatal(err)
	}
	if err := leaf.VerifyHostname("127.0.0.1"); err != nil {
		t.Fatal(err)
	}

	sum := sha256.Sum256(cert.Certificate[0])
	if got, want := m.Hash(), base64.StdEncoding.EncodeToString(sum[:]); got != want {
		t.Fatalf("hash = %s, want %s", got, want)
	}
}

func TestRotateChangesCertificate(t *testing.T) {
	m, err := New()
	if err != nil {
		t.Fatal(err)
	}
	before := m.Hash()
	if err := m.Rotate(); err != nil {
		t.Fatal(err)
	}
	if m.Hash() == before {
		t.Fatal("hash unchanged after Rotate")
	}
}
