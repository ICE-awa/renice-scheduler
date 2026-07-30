package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
)

const (
	httpTaskType                = "http"
	httpIdempotencyKeyHeader    = "Idempotency-Key"
	maxHTTPTaskPayloadBytes     = 2 << 20
	maxHTTPRequestBodyBytes     = 1 << 20
	maxHTTPResponseBodyBytes    = 64 << 10
	maxHTTPURLBytes             = 2048
	maxHTTPHeaderCount          = 64
	maxHTTPHeaderNameBytes      = 256
	maxHTTPHeaderValueBytes     = 8 << 10
	maxHTTPHeadersCombinedBytes = 32 << 10
)

var (
	ErrInvalidHTTPTask       = errors.New("invalid HTTP task")
	ErrUnsafeHTTPDestination = errors.New("unsafe HTTP destination")

	// IsGlobalUnicast 会放行 benchmark、documentation、reserved 等特殊用途地址。
	// 这些地址可能被本地代理或 fake-IP 网络接管，因此不能视为安全的公网目标。
	blockedSpecialUseNetworks = []*net.IPNet{
		mustParseCIDR("0.0.0.0/8"),
		mustParseCIDR("100.64.0.0/10"),
		mustParseCIDR("192.0.0.0/24"),
		mustParseCIDR("192.0.2.0/24"),
		mustParseCIDR("192.88.99.0/24"),
		mustParseCIDR("198.18.0.0/15"),
		mustParseCIDR("198.51.100.0/24"),
		mustParseCIDR("203.0.113.0/24"),
		mustParseCIDR("240.0.0.0/4"),
		mustParseCIDR("64:ff9b::/96"),
		mustParseCIDR("64:ff9b:1::/48"),
		mustParseCIDR("100::/64"),
		mustParseCIDR("2001::/23"),
		mustParseCIDR("2001:db8::/32"),
		mustParseCIDR("2002::/16"),
		mustParseCIDR("3fff::/20"),
		mustParseCIDR("5f00::/16"),
	}
	metadataIPs = []net.IP{
		net.ParseIP("169.254.169.254"),
		net.ParseIP("100.100.100.200"),
		net.ParseIP("168.63.129.16"),
		net.ParseIP("fd00:ec2::254"),
	}
)

type HTTPTaskPayload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    string            `json:"body,omitempty"`
}

type HTTPTaskOutput struct {
	StatusCode  int    `json:"status_code"`
	ContentType string `json:"content_type,omitempty"`
	BodyBase64  string `json:"body_base64"`
	Truncated   bool   `json:"truncated"`
}

type HTTPExecutor struct {
	client *http.Client
}

type ipResolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

type publicDialer struct {
	resolver ipResolver
	dialer   *net.Dialer
}

func NewHTTPExecutor() *HTTPExecutor {
	return newHTTPExecutor(newPublicHTTPClient())
}

func newHTTPExecutor(client *http.Client) *HTTPExecutor {
	return &HTTPExecutor{client: client}
}

func newPublicHTTPClient() *http.Client {
	dialer := &publicDialer{
		resolver: net.DefaultResolver,
		dialer: &net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		},
	}

	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           100,
		MaxIdleConnsPerHost:    10,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    10 * time.Second,
		ExpectContinueTimeout:  time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	}

	return &http.Client{
		Transport: transport,
		CheckRedirect: func(
			req *http.Request,
			via []*http.Request,
		) error {
			return http.ErrUseLastResponse
		},
	}
}

func (e *HTTPExecutor) Execute(
	ctx context.Context,
	assignment *workerv1.TaskAssignment,
) *workerv1.TaskResult {
	if assignment == nil {
		return newHTTPTaskResult(
			nil,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			"assignment is required",
		)
	}
	if assignment.TaskType != httpTaskType {
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			fmt.Sprintf("unsupported task type %q", assignment.TaskType),
		)
	}

	payload, err := decodeHTTPTaskPayload(assignment.Payload)
	if err != nil {
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			err.Error(),
		)
	}

	request, err := http.NewRequestWithContext(
		ctx,
		payload.Method,
		payload.URL,
		strings.NewReader(payload.Body),
	)
	if err != nil {
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			fmt.Sprintf("%v: build request", ErrInvalidHTTPTask),
		)
	}
	for name, value := range payload.Headers {
		request.Header.Set(name, value)
	}
	// 同一次 execution 的所有 attempt 共用该键，让支持幂等的下游去重重试请求。
	request.Header.Set(httpIdempotencyKeyHeader, assignment.ExecutionId)

	if e.client == nil {
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			"HTTP client is not configured",
		)
	}

	response, err := e.client.Do(request)
	if err != nil {
		return resultFromHTTPRequestError(assignment, ctx, err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(io.LimitReader(
		response.Body,
		maxHTTPResponseBodyBytes+1,
	))
	if err != nil {
		return resultFromHTTPRequestError(assignment, ctx, err)
	}

	truncated := len(body) > maxHTTPResponseBodyBytes
	if truncated {
		body = body[:maxHTTPResponseBodyBytes]
	}

	output, err := json.Marshal(HTTPTaskOutput{
		StatusCode:  response.StatusCode,
		ContentType: response.Header.Get("Content-Type"),
		BodyBase64:  base64.StdEncoding.EncodeToString(body),
		Truncated:   truncated,
	})
	if err != nil {
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			fmt.Sprintf("encode HTTP task output: %v", err),
		)
	}

	status, disposition, errorMessage := classifyHTTPStatus(response.StatusCode)
	return newHTTPTaskResult(
		assignment,
		status,
		disposition,
		output,
		errorMessage,
	)
}

func decodeHTTPTaskPayload(raw []byte) (HTTPTaskPayload, error) {
	var payload HTTPTaskPayload

	if len(raw) == 0 {
		return payload, fmt.Errorf("%w: payload is required", ErrInvalidHTTPTask)
	}
	if len(raw) > maxHTTPTaskPayloadBytes {
		return payload, fmt.Errorf(
			"%w: payload exceeds %d bytes",
			ErrInvalidHTTPTask,
			maxHTTPTaskPayloadBytes,
		)
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return payload, fmt.Errorf("%w: decode payload: %v", ErrInvalidHTTPTask, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return payload, fmt.Errorf("%w: payload must contain one JSON object", ErrInvalidHTTPTask)
	}

	payload.URL = strings.TrimSpace(payload.URL)
	if err := validateHTTPTaskURL(payload.URL); err != nil {
		return payload, err
	}

	method, err := normalizeHTTPMethod(payload.Method)
	if err != nil {
		return payload, err
	}
	payload.Method = method

	if len(payload.Body) > maxHTTPRequestBodyBytes {
		return payload, fmt.Errorf(
			"%w: request body exceeds %d bytes",
			ErrInvalidHTTPTask,
			maxHTTPRequestBodyBytes,
		)
	}
	if err := validateHTTPHeaders(payload.Headers); err != nil {
		return payload, err
	}

	return payload, nil
}

func validateHTTPTaskURL(raw string) error {
	if raw == "" {
		return fmt.Errorf("%w: URL is required", ErrInvalidHTTPTask)
	}
	if len(raw) > maxHTTPURLBytes {
		return fmt.Errorf(
			"%w: URL exceeds %d bytes",
			ErrInvalidHTTPTask,
			maxHTTPURLBytes,
		)
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: malformed URL", ErrInvalidHTTPTask)
	}
	if !strings.EqualFold(parsed.Scheme, "http") &&
		!strings.EqualFold(parsed.Scheme, "https") {
		return fmt.Errorf("%w: URL scheme must be http or https", ErrInvalidHTTPTask)
	}
	if parsed.Host == "" || parsed.Hostname() == "" {
		return fmt.Errorf("%w: URL host is required", ErrInvalidHTTPTask)
	}
	if parsed.User != nil {
		return fmt.Errorf("%w: URL userinfo is not allowed", ErrInvalidHTTPTask)
	}
	if parsed.Fragment != "" {
		return fmt.Errorf("%w: URL fragment is not allowed", ErrInvalidHTTPTask)
	}
	if port := parsed.Port(); port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber <= 0 || portNumber > 65535 {
			return fmt.Errorf("%w: URL port is invalid", ErrInvalidHTTPTask)
		}
	}

	return nil
}

func normalizeHTTPMethod(method string) (string, error) {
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
			ErrInvalidHTTPTask,
			method,
		)
	}
}

func validateHTTPHeaders(headers map[string]string) error {
	if len(headers) > maxHTTPHeaderCount {
		return fmt.Errorf(
			"%w: header count exceeds %d",
			ErrInvalidHTTPTask,
			maxHTTPHeaderCount,
		)
	}

	totalBytes := 0
	for name, value := range headers {
		if len(name) > maxHTTPHeaderNameBytes || !validHTTPHeaderName(name) {
			return fmt.Errorf("%w: invalid HTTP header name %q", ErrInvalidHTTPTask, name)
		}
		if len(value) > maxHTTPHeaderValueBytes ||
			!validHTTPHeaderValue(value) {
			return fmt.Errorf("%w: invalid value for HTTP header %q", ErrInvalidHTTPTask, name)
		}
		if forbiddenHTTPHeader(name) {
			return fmt.Errorf("%w: HTTP header %q is not allowed", ErrInvalidHTTPTask, name)
		}

		totalBytes += len(name) + len(value)
		if totalBytes > maxHTTPHeadersCombinedBytes {
			return fmt.Errorf(
				"%w: combined HTTP headers exceed %d bytes",
				ErrInvalidHTTPTask,
				maxHTTPHeadersCombinedBytes,
			)
		}
	}

	return nil
}

func validHTTPHeaderName(name string) bool {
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

func validHTTPHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		character := value[i]
		if character == '\t' || character >= 0x20 && character != 0x7f {
			continue
		}
		return false
	}
	return true
}

func forbiddenHTTPHeader(name string) bool {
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

func classifyHTTPStatus(
	statusCode int,
) (
	workerv1.TaskResultStatus,
	workerv1.FailureDisposition,
	string,
) {
	if statusCode >= http.StatusOK && statusCode < http.StatusMultipleChoices {
		return workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
			""
	}

	disposition := workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT
	if statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooManyRequests ||
		statusCode >= http.StatusInternalServerError {
		disposition = workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE
	}

	return workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		disposition,
		fmt.Sprintf("HTTP request returned status %d", statusCode)
}

func resultFromHTTPRequestError(
	assignment *workerv1.TaskAssignment,
	ctx context.Context,
	err error,
) *workerv1.TaskResult {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
			nil,
			context.DeadlineExceeded.Error(),
		)

	case errors.Is(ctx.Err(), context.Canceled):
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
			nil,
			context.Canceled.Error(),
		)

	case errors.Is(err, ErrUnsafeHTTPDestination):
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			nil,
			unwrapURLError(err).Error(),
		)

	default:
		return newHTTPTaskResult(
			assignment,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
			nil,
			"HTTP request failed: "+unwrapURLError(err).Error(),
		)
	}
}

func unwrapURLError(err error) error {
	var urlError *url.Error
	if errors.As(err, &urlError) && urlError.Err != nil {
		return urlError.Err
	}
	return err
}

func newHTTPTaskResult(
	assignment *workerv1.TaskAssignment,
	status workerv1.TaskResultStatus,
	disposition workerv1.FailureDisposition,
	output []byte,
	errorMessage string,
) *workerv1.TaskResult {
	result := &workerv1.TaskResult{
		Status:             status,
		FailureDisposition: disposition,
		Output:             output,
		Error:              errorMessage,
	}

	if assignment != nil {
		result.ExecutionId = assignment.ExecutionId
		result.AttemptId = assignment.AttemptId
		result.FencingToken = assignment.FencingToken
	}

	return result
}

func (d *publicDialer) DialContext(
	ctx context.Context,
	network string,
	address string,
) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid dial address", ErrUnsafeHTTPDestination)
	}

	addresses, err := resolvePublicHost(ctx, d.resolver, host)
	if err != nil {
		return nil, err
	}

	var lastErr error
	for _, resolved := range addresses {
		if network == "tcp4" && resolved.IP.To4() == nil {
			continue
		}
		if network == "tcp6" && resolved.IP.To4() != nil {
			continue
		}

		conn, err := d.dialer.DialContext(
			ctx,
			network,
			net.JoinHostPort(resolved.IP.String(), port),
		)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}

	if lastErr == nil {
		lastErr = errors.New("no compatible public IP address")
	}
	return nil, fmt.Errorf("dial public destination %q: %w", host, lastErr)
}

func resolvePublicHost(
	ctx context.Context,
	resolver ipResolver,
	host string,
) ([]net.IPAddr, error) {
	normalizedHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if normalizedHost == "" {
		return nil, fmt.Errorf("%w: host is required", ErrUnsafeHTTPDestination)
	}
	if normalizedHost == "localhost" ||
		strings.HasSuffix(normalizedHost, ".localhost") ||
		normalizedHost == "metadata.google.internal" ||
		strings.HasSuffix(normalizedHost, ".metadata.google.internal") {
		return nil, fmt.Errorf(
			"%w: host %q is blocked",
			ErrUnsafeHTTPDestination,
			host,
		)
	}

	if ip := net.ParseIP(normalizedHost); ip != nil {
		if err := validatePublicIP(ip); err != nil {
			return nil, err
		}
		return []net.IPAddr{{IP: ip}}, nil
	}

	addresses, err := resolver.LookupIPAddr(ctx, normalizedHost)
	if err != nil {
		return nil, fmt.Errorf("resolve host %q: %w", normalizedHost, err)
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("resolve host %q: no IP addresses", normalizedHost)
	}

	for _, address := range addresses {
		if address.Zone != "" {
			return nil, fmt.Errorf(
				"%w: scoped IP %q is blocked",
				ErrUnsafeHTTPDestination,
				address.String(),
			)
		}
		if err := validatePublicIP(address.IP); err != nil {
			return nil, fmt.Errorf("host %q: %w", normalizedHost, err)
		}
	}

	return addresses, nil
}

func validatePublicIP(ip net.IP) error {
	if ip == nil {
		return fmt.Errorf("%w: IP address is required", ErrUnsafeHTTPDestination)
	}

	if !ip.IsGlobalUnicast() ||
		ip.IsPrivate() ||
		ip.IsLoopback() ||
		ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsInterfaceLocalMulticast() ||
		ip.IsMulticast() ||
		isBlockedSpecialUseIP(ip) ||
		isMetadataIP(ip) {
		return fmt.Errorf(
			"%w: IP %q is blocked",
			ErrUnsafeHTTPDestination,
			ip.String(),
		)
	}

	return nil
}

func isBlockedSpecialUseIP(ip net.IP) bool {
	// 将 IPv4-mapped IPv6（例如 ::ffff:192.0.2.1）统一按 IPv4 检查，
	// 避免因为 IP 字节表示不同而绕过 IPv4 CIDR 规则。
	if ipv4 := ip.To4(); ipv4 != nil {
		ip = ipv4
	}

	for _, network := range blockedSpecialUseNetworks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

func isMetadataIP(ip net.IP) bool {
	for _, metadataIP := range metadataIPs {
		if metadataIP != nil && metadataIP.Equal(ip) {
			return true
		}
	}
	return false
}

func mustParseCIDR(raw string) *net.IPNet {
	_, network, err := net.ParseCIDR(raw)
	if err != nil {
		panic(err)
	}
	return network
}
