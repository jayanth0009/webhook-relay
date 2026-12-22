// Package sign implements the HMAC scheme webhook senders use to prove a
// request came from them: sha256 over "<timestamp>.<body>", hex encoded.
package sign

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"
)

var (
	// ErrMissing means one of the two headers was absent or unparseable.
	ErrMissing = errors.New("missing signature or timestamp header")
	// ErrMismatch means the signature did not match the body.
	ErrMismatch = errors.New("signature does not match the body")
	// ErrExpired means the timestamp is outside the allowed window.
	ErrExpired = errors.New("timestamp outside the allowed window")
)

// Compute returns the signature for a body sent at the given unix timestamp.
func Compute(secret string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.", timestamp)
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Verify checks the signature and the timestamp. A zero tolerance skips the
// freshness check, which only makes sense in tests.
func Verify(secret, signature, timestamp string, body []byte, tolerance time.Duration, now time.Time) error {
	if signature == "" || timestamp == "" {
		return ErrMissing
	}
	ts, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return ErrMissing
	}
	if tolerance > 0 {
		skew := now.Sub(time.Unix(ts, 0))
		if skew > tolerance || skew < -tolerance {
			return ErrExpired
		}
	}
	want := Compute(secret, ts, body)
	if !hmac.Equal([]byte(want), []byte(signature)) {
		return ErrMismatch
	}
	return nil
}
