package sign

import (
	"strings"
	"testing"
	"time"
)

func TestComputeIsStable(t *testing.T) {
	got := Compute("s3cret", 1700000000, []byte(`{"hello":"world"}`))
	if !strings.HasPrefix(got, "sha256=") {
		t.Fatalf("signature should carry the algorithm prefix, got %q", got)
	}
	if got != Compute("s3cret", 1700000000, []byte(`{"hello":"world"}`)) {
		t.Fatal("the same inputs must produce the same signature")
	}
}

func TestVerifyAcceptsAFreshSignature(t *testing.T) {
	now := time.Unix(1700000000, 0)
	body := []byte(`{"id":"evt_1"}`)
	sig := Compute("s3cret", now.Unix(), body)
	if err := Verify("s3cret", sig, "1700000000", body, 5*time.Minute, now); err != nil {
		t.Fatalf("expected the signature to verify, got %v", err)
	}
}

func TestVerifyRejectsATamperedBody(t *testing.T) {
	now := time.Unix(1700000000, 0)
	sig := Compute("s3cret", now.Unix(), []byte(`{"amount":10}`))
	err := Verify("s3cret", sig, "1700000000", []byte(`{"amount":99}`), 5*time.Minute, now)
	if err != ErrMismatch {
		t.Fatalf("expected ErrMismatch, got %v", err)
	}
}

func TestVerifyRejectsAnOldTimestamp(t *testing.T) {
	now := time.Unix(1700000000, 0)
	body := []byte(`{"id":"evt_1"}`)
	sig := Compute("s3cret", now.Add(-10*time.Minute).Unix(), body)
	err := Verify("s3cret", sig, "1699999400", body, 5*time.Minute, now)
	if err != ErrExpired {
		t.Fatalf("expected ErrExpired, got %v", err)
	}
}

func TestVerifyRejectsMissingHeaders(t *testing.T) {
	if err := Verify("s3cret", "", "1700000000", nil, 0, time.Now()); err != ErrMissing {
		t.Fatalf("expected ErrMissing for an empty signature, got %v", err)
	}
	if err := Verify("s3cret", "sha256=00", "not-a-number", nil, 0, time.Now()); err != ErrMissing {
		t.Fatalf("expected ErrMissing for an unparseable timestamp, got %v", err)
	}
}
