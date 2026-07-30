package httptask

import (
	"errors"
	"net/http"
	"testing"
)

func TestDecodeNormalizesHTTPTask(t *testing.T) {
	payload, err := Decode([]byte(`{
		"url": "  https://example.com/jobs  ",
		"method": " post ",
		"headers": {"Content-Type": "application/json"},
		"body": "{}"
	}`))
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	if payload.URL != "https://example.com/jobs" {
		t.Fatalf("URL = %q", payload.URL)
	}
	if payload.Method != http.MethodPost {
		t.Fatalf("Method = %q, want POST", payload.Method)
	}
}

func TestDecodeRejectsUnsafeCallerHeaders(t *testing.T) {
	_, err := Decode([]byte(`{
		"url": "https://example.com/jobs",
		"headers": {"Idempotency-Key": "caller-controlled"}
	}`))
	if !errors.Is(err, ErrInvalidPayload) {
		t.Fatalf("Decode() error = %v, want ErrInvalidPayload", err)
	}
}

func TestDecodeRejectsUnknownFields(t *testing.T) {
	_, err := Decode([]byte(`{
		"url": "https://example.com/jobs",
		"unknown": true
	}`))
	if !errors.Is(err, ErrInvalidPayload) {
		t.Fatalf("Decode() error = %v, want ErrInvalidPayload", err)
	}
}
