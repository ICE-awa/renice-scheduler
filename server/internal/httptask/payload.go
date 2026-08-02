package httptask

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	Type                    = "http"
	IdempotencyKeyHeader    = "Idempotency-Key"
	MaxPayloadBytes         = 2 << 20
	MaxRequestBodyBytes     = 1 << 20
	MaxURLBytes             = 2048
	MaxHeaderCount          = 64
	MaxHeaderNameBytes      = 256
	MaxHeaderValueBytes     = 8 << 10
	MaxHeadersCombinedBytes = 32 << 10
)

var ErrInvalidPayload = errors.New("invalid HTTP task")

type Payload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

// Decode performs the same validation when an HTTP task enters the control
// plane and when a Worker executes it. It also normalizes the method and URL.
func Decode(raw []byte) (Payload, error) {
	var payload Payload

	if len(raw) == 0 {
		return payload, fmt.Errorf("%w: payload is required", ErrInvalidPayload)
	}
	if len(raw) > MaxPayloadBytes {
		return payload, fmt.Errorf(
			"%w: payload exceeds %d bytes",
			ErrInvalidPayload,
			MaxPayloadBytes,
		)
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return payload, fmt.Errorf("%w: decode payload: %v", ErrInvalidPayload, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return payload, fmt.Errorf("%w: payload must contain one JSON object", ErrInvalidPayload)
	}

	payload.URL = strings.TrimSpace(payload.URL)
	if err := validateURL(payload.URL); err != nil {
		return payload, err
	}

	method, err := normalizeMethod(payload.Method)
	if err != nil {
		return payload, err
	}
	payload.Method = method

	if len(payload.Body) > MaxRequestBodyBytes {
		return payload, fmt.Errorf(
			"%w: request body exceeds %d bytes",
			ErrInvalidPayload,
			MaxRequestBodyBytes,
		)
	}
	if err := validateHeaders(payload.Headers); err != nil {
		return payload, err
	}

	return payload, nil
}

func validateURL(raw string) error {
	if raw == "" {
		return fmt.Errorf("%w: URL is required", ErrInvalidPayload)
	}
	if len(raw) > MaxURLBytes {
		return fmt.Errorf(
			"%w: URL exceeds %d bytes",
			ErrInvalidPayload,
			MaxURLBytes,
		)
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: malformed URL", ErrInvalidPayload)
	}
	if !strings.EqualFold(parsed.Scheme, "http") &&
		!strings.EqualFold(parsed.Scheme, "https") {
		return fmt.Errorf("%w: URL scheme must be http or https", ErrInvalidPayload)
	}
	if parsed.Host == "" || parsed.Hostname() == "" {
		return fmt.Errorf("%w: URL host is required", ErrInvalidPayload)
	}
	if parsed.User != nil {
		return fmt.Errorf("%w: URL userinfo is not allowed", ErrInvalidPayload)
	}
	if parsed.Fragment != "" {
		return fmt.Errorf("%w: URL fragment is not allowed", ErrInvalidPayload)
	}
	if port := parsed.Port(); port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber <= 0 || portNumber > 65535 {
			return fmt.Errorf("%w: URL port is invalid", ErrInvalidPayload)
		}
	}

	return nil
}

func normalizeMethod(method string) (string, error) {
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" {
		return http.MethodGet, nil
	}

	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions:
		return method, nil
	default:
		return "", fmt.Errorf(
			"%w: unsupported HTTP method %q",
			ErrInvalidPayload,
			method,
		)
	}
}

func validateHeaders(headers map[string]string) error {
	if len(headers) > MaxHeaderCount {
		return fmt.Errorf(
			"%w: header count exceeds %d",
			ErrInvalidPayload,
			MaxHeaderCount,
		)
	}

	totalBytes := 0
	for name, value := range headers {
		if len(name) > MaxHeaderNameBytes || !validHeaderName(name) {
			return fmt.Errorf("%w: invalid HTTP header name %q", ErrInvalidPayload, name)
		}
		if len(value) > MaxHeaderValueBytes || !validHeaderValue(value) {
			return fmt.Errorf("%w: invalid value for HTTP header %q", ErrInvalidPayload, name)
		}
		if forbiddenHeader(name) {
			return fmt.Errorf("%w: HTTP header %q is not allowed", ErrInvalidPayload, name)
		}

		totalBytes += len(name) + len(value)
		if totalBytes > MaxHeadersCombinedBytes {
			return fmt.Errorf(
				"%w: combined HTTP headers exceed %d bytes",
				ErrInvalidPayload,
				MaxHeadersCombinedBytes,
			)
		}
	}

	return nil
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}

	for i := 0; i < len(name); i++ {
		character := name[i]
		if character >= 'a' && character <= 'z' ||
			character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' ||
			strings.ContainsRune("!#$%&'*+-.^_`|~", rune(character)) {
			continue
		}
		return false
	}

	return true
}

func validHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		character := value[i]
		if character == '\t' || character >= 0x20 && character != 0x7f {
			continue
		}
		return false
	}
	return true
}

func forbiddenHeader(name string) bool {
	switch strings.ToLower(name) {
	case "host",
		"connection",
		"content-length",
		"idempotency-key",
		"keep-alive",
		"proxy-connection",
		"te",
		"trailer",
		"transfer-encoding",
		"upgrade":
		return true
	default:
		return false
	}
}
