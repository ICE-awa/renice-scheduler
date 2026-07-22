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
