package task

import "testing"

func TestExecutionTrasition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		from    Status
		to      Status
		wantErr bool
	}{
		{
			name: "pending->scheduled",
			from: StatusPending,
			to:   StatusScheduled,
		},
		{
			name: "scheduled->running",
			from: StatusScheduled,
			to:   StatusRunning,
		},
		{
			name: "running->success",
			from: StatusRunning,
			to:   StatusSuccess,
		},
		{
			name: "running->failed",
			from: StatusRunning,
			to:   StatusFailed,
		},
		{
			name: "running->timeout",
			from: StatusRunning,
			to:   StatusTimeout,
		},
		{
			name: "running->cancelled",
			from: StatusRunning,
			to:   StatusCancelled,
		},
		{
			name:    "pending cannot become success",
			from:    StatusPending,
			to:      StatusSuccess,
			wantErr: true,
		},
		{
			name:    "failed cannot become scheduled because retry is temporarily unavailable",
			from:    StatusFailed,
			to:      StatusScheduled,
			wantErr: true,
		},
		{
			name:    "timeout cannot become running",
			from:    StatusTimeout,
			to:      StatusRunning,
			wantErr: true,
		},
		{
			name:    "cancelled cannot become running",
			from:    StatusCancelled,
			to:      StatusRunning,
			wantErr: true,
		},
		{
			name:    "success cannot become running",
			from:    StatusSuccess,
			to:      StatusRunning,
			wantErr: true,
		},
		{
			name:    "unknown status cannot become any status",
			from:    "unknown",
			to:      StatusPending,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			execution := &Execution{
				ID:      "execution-1",
				TaskID:  "task-1",
				Attempt: 1,
				Status:  tt.from,
			}

			err := execution.Transition(tt.to)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("Transition(%q) returned nil error; want error", tt.to)
				}
				if execution.Status != tt.from {
					t.Fatalf("status after rejected transition = %q; want %q", execution.Status, tt.from)
				}
				return
			}

			if err != nil {
				t.Fatalf("Transition(%q) returned unexpected error: %v", tt.to, err)
			}
			if execution.Status != tt.to {
				t.Fatalf("status after transition = %q; want %q", execution.Status, tt.to)
			}
		})

	}
}

func TestShouldRetryWorkerResult(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		status      Status
		retryable   bool
		attemptNo   int
		maxAttempts int
		want        bool
	}{
		{
			name:        "failed result with retry budget",
			status:      StatusFailed,
			retryable:   true,
			attemptNo:   1,
			maxAttempts: 3,
			want:        true,
		},
		{
			name:        "timeout result with retry budget",
			status:      StatusTimeout,
			retryable:   true,
			attemptNo:   2,
			maxAttempts: 3,
			want:        true,
		},
		{
			name:        "failed result exhausts retry budget",
			status:      StatusFailed,
			retryable:   true,
			attemptNo:   3,
			maxAttempts: 3,
		},
		{
			name:        "timeout result exceeds retry budget",
			status:      StatusTimeout,
			retryable:   true,
			attemptNo:   4,
			maxAttempts: 3,
		},
		{
			name:        "permanent failure is terminal despite retry budget",
			status:      StatusFailed,
			attemptNo:   1,
			maxAttempts: 3,
		},
		{
			name:        "successful result is terminal",
			status:      StatusSuccess,
			attemptNo:   1,
			maxAttempts: 3,
		},
		{
			name:        "cancelled result is terminal",
			status:      StatusCancelled,
			attemptNo:   1,
			maxAttempts: 3,
		},
		{
			name:        "zero attempt number is invalid",
			status:      StatusFailed,
			attemptNo:   0,
			maxAttempts: 3,
		},
		{
			name:        "zero max attempts is invalid",
			status:      StatusFailed,
			attemptNo:   1,
			maxAttempts: 0,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			got := shouldRetryWorkerResult(
				testCase.status,
				testCase.retryable,
				testCase.attemptNo,
				testCase.maxAttempts,
			)
			if got != testCase.want {
				t.Fatalf(
					"shouldRetryWorkerResult(%q, %t, %d, %d) = %t, want %t",
					testCase.status,
					testCase.retryable,
					testCase.attemptNo,
					testCase.maxAttempts,
					got,
					testCase.want,
				)
			}
		})
	}
}
