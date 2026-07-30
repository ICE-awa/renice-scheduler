package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workerv1 "github.com/ICE-awa/renice-scheduler/gen/worker/v1"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type staticIPResolver struct {
	addresses []net.IPAddr
	err       error
	calls     atomic.Int32
}

func (r *staticIPResolver) LookupIPAddr(
	ctx context.Context,
	host string,
) ([]net.IPAddr, error) {
	r.calls.Add(1)
	if r.err != nil {
		return nil, r.err
	}
	return append([]net.IPAddr(nil), r.addresses...), nil
}

type receivedHTTPRequest struct {
	method         string
	header         string
	idempotencyKey string
	body           string
}

func newLocalHTTPExecutor(t *testing.T) *HTTPExecutor {
	t.Helper()

	client := newPublicHTTPClient()
	// 功能测试使用 httptest 的回环地址，因此只替换生产 SSRF Transport。
	// CheckRedirect 仍沿用生产配置，确保重定向测试覆盖真实策略。
	client.Transport = &http.Transport{}
	t.Cleanup(client.CloseIdleConnections)

	return newHTTPExecutor(client)
}

func newHTTPExecutorAssignment(
	t *testing.T,
	payload HTTPTaskPayload,
) *workerv1.TaskAssignment {
	t.Helper()

	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	return &workerv1.TaskAssignment{
		TaskId:       "task-http",
		ExecutionId:  "execution-http",
		AttemptId:    "attempt-http",
		FencingToken: 101,
		TaskType:     httpTaskType,
		Payload:      raw,
	}
}

func decodeHTTPTaskOutput(
	t *testing.T,
	result *workerv1.TaskResult,
) HTTPTaskOutput {
	t.Helper()

	var output HTTPTaskOutput
	if err := json.Unmarshal(result.Output, &output); err != nil {
		t.Fatalf("json.Unmarshal(result.Output) error = %v", err)
	}
	return output
}

func decodeHTTPTaskOutputBody(
	t *testing.T,
	output HTTPTaskOutput,
) []byte {
	t.Helper()

	body, err := base64.StdEncoding.DecodeString(output.BodyBase64)
	if err != nil {
		t.Fatalf("base64.DecodeString(output.BodyBase64) error = %v", err)
	}
	return body
}

func assertHTTPTaskResult(
	t *testing.T,
	result *workerv1.TaskResult,
	status workerv1.TaskResultStatus,
	disposition workerv1.FailureDisposition,
) {
	t.Helper()

	if result == nil {
		t.Fatal("Execute() result is nil")
	}
	if result.Status != status {
		t.Fatalf("result status = %v, want %v", result.Status, status)
	}
	if result.FailureDisposition != disposition {
		t.Fatalf(
			"result failure disposition = %v, want %v",
			result.FailureDisposition,
			disposition,
		)
	}
}

func TestHTTPExecutorCompletesSuccessfulRequest(t *testing.T) {
	received := make(chan receivedHTTPRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(
		func(response http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				http.Error(response, err.Error(), http.StatusInternalServerError)
				return
			}

			received <- receivedHTTPRequest{
				method:         request.Method,
				header:         request.Header.Get("X-Test-Header"),
				idempotencyKey: request.Header.Get(httpIdempotencyKeyHeader),
				body:           string(body),
			}
			response.Header().Set("Content-Type", "application/json")
			response.WriteHeader(http.StatusCreated)
			_, _ = response.Write([]byte(`{"accepted":true}`))
		},
	))
	defer server.Close()

	assignment := newHTTPExecutorAssignment(t, HTTPTaskPayload{
		URL:    server.URL,
		Method: http.MethodPost,
		Headers: map[string]string{
			"X-Test-Header": "worker",
		},
		Body: "request body",
	})

	result := newLocalHTTPExecutor(t).Execute(
		context.Background(),
		assignment,
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
	)

	request := <-received
	if request.method != http.MethodPost ||
		request.header != "worker" ||
		request.idempotencyKey != assignment.ExecutionId ||
		request.body != "request body" {
		t.Fatalf("unexpected received request: %+v", request)
	}

	output := decodeHTTPTaskOutput(t, result)
	outputBody := decodeHTTPTaskOutputBody(t, output)
	if output.StatusCode != http.StatusCreated ||
		output.ContentType != "application/json" ||
		string(outputBody) != `{"accepted":true}` ||
		output.Truncated {
		t.Fatalf("unexpected HTTP task output: %+v", output)
	}
}

func TestHTTPExecutorUsesStableIdempotencyKeyAcrossAttempts(t *testing.T) {
	receivedKeys := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(
		func(response http.ResponseWriter, request *http.Request) {
			receivedKeys <- request.Header.Get(httpIdempotencyKeyHeader)
			response.WriteHeader(http.StatusOK)
		},
	))
	defer server.Close()

	first := newHTTPExecutorAssignment(t, HTTPTaskPayload{URL: server.URL})
	second := newHTTPExecutorAssignment(t, HTTPTaskPayload{URL: server.URL})
	second.AttemptId = "attempt-http-retry"
	second.FencingToken++

	executor := newLocalHTTPExecutor(t)
	for _, assignment := range []*workerv1.TaskAssignment{first, second} {
		result := executor.Execute(context.Background(), assignment)
		assertHTTPTaskResult(
			t,
			result,
			workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
			workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		)
	}

	firstKey := <-receivedKeys
	secondKey := <-receivedKeys
	if firstKey != first.ExecutionId || secondKey != first.ExecutionId {
		t.Fatalf(
			"idempotency keys = (%q, %q), want %q",
			firstKey,
			secondKey,
			first.ExecutionId,
		)
	}
}

func TestHTTPExecutorClassifiesHTTPStatuses(t *testing.T) {
	testCases := []struct {
		name        string
		statusCode  int
		status      workerv1.TaskResultStatus
		disposition workerv1.FailureDisposition
	}{
		{
			name:        "bad request is permanent",
			statusCode:  http.StatusBadRequest,
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
		},
		{
			name:        "request timeout is retryable",
			statusCode:  http.StatusRequestTimeout,
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		},
		{
			name:        "too many requests is retryable",
			statusCode:  http.StatusTooManyRequests,
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		},
		{
			name:        "service unavailable is retryable",
			statusCode:  http.StatusServiceUnavailable,
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(
				func(response http.ResponseWriter, request *http.Request) {
					response.WriteHeader(testCase.statusCode)
					_, _ = response.Write([]byte("response body"))
				},
			))
			defer server.Close()

			result := newLocalHTTPExecutor(t).Execute(
				context.Background(),
				newHTTPExecutorAssignment(t, HTTPTaskPayload{
					URL: server.URL,
				}),
			)
			assertHTTPTaskResult(
				t,
				result,
				testCase.status,
				testCase.disposition,
			)

			output := decodeHTTPTaskOutput(t, result)
			if output.StatusCode != testCase.statusCode {
				t.Fatalf(
					"output status code = %d, want %d",
					output.StatusCode,
					testCase.statusCode,
				)
			}
		})
	}
}

func TestHTTPExecutorDoesNotFollowRedirect(t *testing.T) {
	var targetHits atomic.Int32

	server := httptest.NewServer(http.HandlerFunc(
		func(response http.ResponseWriter, request *http.Request) {
			switch request.URL.Path {
			case "/start":
				http.Redirect(
					response,
					request,
					"/target",
					http.StatusFound,
				)
			case "/target":
				targetHits.Add(1)
				response.WriteHeader(http.StatusOK)
			default:
				http.NotFound(response, request)
			}
		},
	))
	defer server.Close()

	result := newLocalHTTPExecutor(t).Execute(
		context.Background(),
		newHTTPExecutorAssignment(t, HTTPTaskPayload{
			URL: server.URL + "/start",
		}),
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
	)
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target hits = %d, want 0", targetHits.Load())
	}

	output := decodeHTTPTaskOutput(t, result)
	if output.StatusCode != http.StatusFound {
		t.Fatalf("output status code = %d, want 302", output.StatusCode)
	}
}

func TestHTTPExecutorTruncatesResponseBody(t *testing.T) {
	responseBody := bytes.Repeat(
		[]byte("x"),
		maxHTTPResponseBodyBytes+128,
	)
	server := httptest.NewServer(http.HandlerFunc(
		func(response http.ResponseWriter, request *http.Request) {
			_, _ = response.Write(responseBody)
		},
	))
	defer server.Close()

	result := newLocalHTTPExecutor(t).Execute(
		context.Background(),
		newHTTPExecutorAssignment(t, HTTPTaskPayload{
			URL: server.URL,
		}),
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
	)

	output := decodeHTTPTaskOutput(t, result)
	outputBody := decodeHTTPTaskOutputBody(t, output)
	if !output.Truncated {
		t.Fatal("output Truncated = false, want true")
	}
	if len(outputBody) != maxHTTPResponseBodyBytes {
		t.Fatalf(
			"output body bytes = %d, want %d",
			len(outputBody),
			maxHTTPResponseBodyBytes,
		)
	}
}

func TestHTTPExecutorPreservesBinaryResponseBody(t *testing.T) {
	responseBody := []byte{0x00, 0xff, 0xfe, 0x80, 'a', 'b'}
	server := httptest.NewServer(http.HandlerFunc(
		func(response http.ResponseWriter, request *http.Request) {
			response.Header().Set("Content-Type", "application/octet-stream")
			_, _ = response.Write(responseBody)
		},
	))
	defer server.Close()

	result := newLocalHTTPExecutor(t).Execute(
		context.Background(),
		newHTTPExecutorAssignment(t, HTTPTaskPayload{URL: server.URL}),
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_COMPLETED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
	)

	output := decodeHTTPTaskOutput(t, result)
	if body := decodeHTTPTaskOutputBody(t, output); !bytes.Equal(body, responseBody) {
		t.Fatalf("output body = %v, want %v", body, responseBody)
	}
}

func TestHTTPExecutorRejectsInvalidAssignments(t *testing.T) {
	largeBodyPayload, err := json.Marshal(HTTPTaskPayload{
		URL:  "https://example.com",
		Body: strings.Repeat("x", maxHTTPRequestBodyBytes+1),
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	invalidHeaderValuePayload, err := json.Marshal(HTTPTaskPayload{
		URL: "https://example.com",
		Headers: map[string]string{
			"X-Test": "\x01",
		},
	})
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	testCases := []struct {
		name       string
		taskType   string
		rawPayload []byte
	}{
		{
			name:       "malformed JSON",
			taskType:   httpTaskType,
			rawPayload: []byte("{"),
		},
		{
			name:       "unknown field",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https://example.com","unknown":true}`),
		},
		{
			name:       "missing host",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https:///path"}`),
		},
		{
			name:       "URL userinfo",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https://user:pass@example.com"}`),
		},
		{
			name:       "unsupported method",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https://example.com","method":"TRACE"}`),
		},
		{
			name:       "forbidden host header",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https://example.com","headers":{"Host":"internal"}}`),
		},
		{
			name:       "reserved idempotency key header",
			taskType:   httpTaskType,
			rawPayload: []byte(`{"url":"https://example.com","headers":{"Idempotency-Key":"caller-value"}}`),
		},
		{
			name:       "invalid header control character",
			taskType:   httpTaskType,
			rawPayload: invalidHeaderValuePayload,
		},
		{
			name:       "request body too large",
			taskType:   httpTaskType,
			rawPayload: largeBodyPayload,
		},
		{
			name:       "unsupported task type",
			taskType:   "shell",
			rawPayload: []byte(`{"url":"https://example.com"}`),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var calls atomic.Int32
			executor := newHTTPExecutor(&http.Client{
				Transport: roundTripperFunc(
					func(request *http.Request) (*http.Response, error) {
						calls.Add(1)
						return nil, errors.New("request must not be sent")
					},
				),
			})

			result := executor.Execute(
				context.Background(),
				&workerv1.TaskAssignment{
					ExecutionId:  "execution-invalid",
					AttemptId:    "attempt-invalid",
					FencingToken: 202,
					TaskType:     testCase.taskType,
					Payload:      testCase.rawPayload,
				},
			)
			assertHTTPTaskResult(
				t,
				result,
				workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			)
			if calls.Load() != 0 {
				t.Fatalf("HTTP client calls = %d, want 0", calls.Load())
			}
		})
	}
}

func TestHTTPExecutorClassifiesContextAndNetworkErrors(t *testing.T) {
	testCases := []struct {
		name        string
		newContext  func() (context.Context, context.CancelFunc)
		transport   roundTripperFunc
		status      workerv1.TaskResultStatus
		disposition workerv1.FailureDisposition
	}{
		{
			name: "deadline becomes retryable timeout",
			newContext: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 20*time.Millisecond)
			},
			transport: func(request *http.Request) (*http.Response, error) {
				<-request.Context().Done()
				return nil, request.Context().Err()
			},
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_TIMEOUT,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		},
		{
			name: "cancellation stays cancelled",
			newContext: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, func() {}
			},
			transport: func(request *http.Request) (*http.Response, error) {
				return nil, request.Context().Err()
			},
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_CANCELLED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_UNSPECIFIED,
		},
		{
			name: "network failure is retryable",
			newContext: func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.Background())
			},
			transport: func(request *http.Request) (*http.Response, error) {
				return nil, errors.New("connection reset")
			},
			status:      workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
			disposition: workerv1.FailureDisposition_FAILURE_DISPOSITION_RETRYABLE,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, cancel := testCase.newContext()
			defer cancel()

			executor := newHTTPExecutor(&http.Client{
				Transport: testCase.transport,
			})
			result := executor.Execute(
				ctx,
				newHTTPExecutorAssignment(t, HTTPTaskPayload{
					URL: "https://example.com",
				}),
			)
			assertHTTPTaskResult(
				t,
				result,
				testCase.status,
				testCase.disposition,
			)
		})
	}
}

func TestHTTPExecutorBlocksPrivateAndMetadataDestinations(t *testing.T) {
	testCases := []string{
		"http://127.0.0.1:8080",
		"http://[::1]:8080",
		"http://10.0.0.1",
		"http://100.64.0.1",
		"http://169.254.169.254",
		"http://100.100.100.200",
		"http://168.63.129.16",
		"http://localhost:8080",
		"http://service.localhost:8080",
		"http://metadata.google.internal",
	}

	for _, target := range testCases {
		t.Run(target, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(
				context.Background(),
				time.Second,
			)
			defer cancel()

			result := NewHTTPExecutor().Execute(
				ctx,
				newHTTPExecutorAssignment(t, HTTPTaskPayload{
					URL: target,
				}),
			)
			assertHTTPTaskResult(
				t,
				result,
				workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
				workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
			)
			if !strings.Contains(result.Error, ErrUnsafeHTTPDestination.Error()) {
				t.Fatalf(
					"result error = %q, want unsafe destination",
					result.Error,
				)
			}
		})
	}
}

func TestHTTPExecutorRedactsURLQueryFromUnsafeDestinationError(t *testing.T) {
	const secret = "query-secret-must-not-be-persisted"

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	result := NewHTTPExecutor().Execute(
		ctx,
		newHTTPExecutorAssignment(t, HTTPTaskPayload{
			URL: "http://127.0.0.1/private?token=" + secret,
		}),
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
	)
	if strings.Contains(result.Error, secret) ||
		strings.Contains(result.Error, "token=") {
		t.Fatalf("result error leaks URL query: %q", result.Error)
	}
	if !strings.Contains(result.Error, ErrUnsafeHTTPDestination.Error()) {
		t.Fatalf("result error = %q, want unsafe destination", result.Error)
	}
}

func TestHTTPExecutorRedactsMalformedURLFromValidationError(t *testing.T) {
	const secret = "malformed-url-secret"

	result := newHTTPExecutor(&http.Client{
		Transport: roundTripperFunc(
			func(request *http.Request) (*http.Response, error) {
				return nil, errors.New("request must not be sent")
			},
		),
	}).Execute(
		context.Background(),
		newHTTPExecutorAssignment(t, HTTPTaskPayload{
			URL: "https://example.com/%zz?token=" + secret,
		}),
	)
	assertHTTPTaskResult(
		t,
		result,
		workerv1.TaskResultStatus_TASK_RESULT_STATUS_FAILED,
		workerv1.FailureDisposition_FAILURE_DISPOSITION_PERMANENT,
	)
	if strings.Contains(result.Error, secret) ||
		strings.Contains(result.Error, "token=") {
		t.Fatalf("result error leaks malformed URL: %q", result.Error)
	}
}

func TestValidatePublicIP(t *testing.T) {
	testCases := []struct {
		name    string
		ip      string
		blocked bool
	}{
		{name: "public IPv4", ip: "8.8.8.8"},
		{name: "public IPv6", ip: "2606:4700:4700::1111"},
		{name: "loopback", ip: "127.0.0.1", blocked: true},
		{name: "private", ip: "192.168.1.1", blocked: true},
		{name: "link local", ip: "169.254.10.1", blocked: true},
		{name: "CGNAT", ip: "100.64.0.1", blocked: true},
		{name: "this network", ip: "0.0.0.1", blocked: true},
		{name: "protocol assignment", ip: "192.0.0.1", blocked: true},
		{name: "documentation IPv4", ip: "192.0.2.1", blocked: true},
		{name: "benchmark IPv4", ip: "198.18.0.1", blocked: true},
		{name: "reserved IPv4", ip: "240.0.0.1", blocked: true},
		{name: "IPv4-mapped special use", ip: "::ffff:198.18.0.1", blocked: true},
		{name: "NAT64 well-known prefix", ip: "64:ff9b::7f00:1", blocked: true},
		{name: "discard-only IPv6", ip: "100::1", blocked: true},
		{name: "benchmark IPv6", ip: "2001:2::1", blocked: true},
		{name: "documentation IPv6", ip: "2001:db8::1", blocked: true},
		{name: "6to4", ip: "2002:7f00:1::", blocked: true},
		{name: "metadata", ip: "168.63.129.16", blocked: true},
		{name: "unspecified", ip: "0.0.0.0", blocked: true},
		{name: "multicast", ip: "224.0.0.1", blocked: true},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := validatePublicIP(net.ParseIP(testCase.ip))
			if testCase.blocked && !errors.Is(err, ErrUnsafeHTTPDestination) {
				t.Fatalf("validatePublicIP(%q) error = %v, want blocked", testCase.ip, err)
			}
			if !testCase.blocked && err != nil {
				t.Fatalf("validatePublicIP(%q) error = %v, want nil", testCase.ip, err)
			}
		})
	}
}

func TestResolvePublicHostRejectsMixedDNSAnswers(t *testing.T) {
	resolver := &staticIPResolver{
		addresses: []net.IPAddr{
			{IP: net.ParseIP("8.8.8.8")},
			{IP: net.ParseIP("10.0.0.1")},
		},
	}

	_, err := resolvePublicHost(
		context.Background(),
		resolver,
		"mixed.example",
	)
	if !errors.Is(err, ErrUnsafeHTTPDestination) {
		t.Fatalf("resolvePublicHost() error = %v, want unsafe destination", err)
	}
	if resolver.calls.Load() != 1 {
		t.Fatalf("resolver calls = %d, want 1", resolver.calls.Load())
	}
}

func TestResolvePublicHostBlocksMetadataNameBeforeDNS(t *testing.T) {
	resolver := &staticIPResolver{
		addresses: []net.IPAddr{{IP: net.ParseIP("8.8.8.8")}},
	}

	_, err := resolvePublicHost(
		context.Background(),
		resolver,
		"metadata.google.internal",
	)
	if !errors.Is(err, ErrUnsafeHTTPDestination) {
		t.Fatalf("resolvePublicHost() error = %v, want unsafe destination", err)
	}
	if resolver.calls.Load() != 0 {
		t.Fatalf("resolver calls = %d, want 0", resolver.calls.Load())
	}
}
