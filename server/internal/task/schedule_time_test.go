package task

import (
	"testing"
	"time"
)

func TestNextCronRunSkipsNonexistentSpringForwardTime(t *testing.T) {
	// 2026-03-08 02:00:00 后，纽约会直接跳到 03:00:00。
	// 因此当天的 02:30 不存在，Cron 应跳到下一天，而不是伪造一次触发。
	after := time.Date(2026, time.March, 7, 7, 30, 0, 0, time.UTC)

	got, err := nextCronRun("30 2 * * *", "America/New_York", after)
	if err != nil {
		t.Fatalf("nextCronRun() error = %v", err)
	}

	want := time.Date(2026, time.March, 9, 6, 30, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("nextCronRun() = %v, want %v", got, want)
	}
}

func TestNextCronRunReturnsBothFallBackOccurrences(t *testing.T) {
	// 2026-11-01 01:30 在纽约会出现两次：先是 EDT，再是 EST。
	// 两个 UTC 时刻不同，因此应被视为两个独立的 Cron fire。
	beforeFirst := time.Date(2026, time.November, 1, 5, 29, 0, 0, time.UTC)

	first, err := nextCronRun("30 1 * * *", "America/New_York", beforeFirst)
	if err != nil {
		t.Fatalf("first nextCronRun() error = %v", err)
	}
	wantFirst := time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC)
	if !first.Equal(wantFirst) {
		t.Fatalf("first nextCronRun() = %v, want %v", first, wantFirst)
	}

	second, err := nextCronRun("30 1 * * *", "America/New_York", first)
	if err != nil {
		t.Fatalf("second nextCronRun() error = %v", err)
	}
	wantSecond := time.Date(2026, time.November, 1, 6, 30, 0, 0, time.UTC)
	if !second.Equal(wantSecond) {
		t.Fatalf("second nextCronRun() = %v, want %v", second, wantSecond)
	}
}

func TestNextCronRunUsesExclusiveFireBoundary(t *testing.T) {
	fireAt := time.Date(2026, time.July, 30, 1, 0, 0, 0, time.UTC)
	testCases := []struct {
		name  string
		after time.Time
		want  time.Time
	}{
		{
			name:  "one nanosecond before fire",
			after: fireAt.Add(-time.Nanosecond),
			want:  fireAt,
		},
		{
			name:  "exactly at fire",
			after: fireAt,
			want:  fireAt.Add(24 * time.Hour),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := nextCronRun("0 9 * * *", "Asia/Shanghai", testCase.after)
			if err != nil {
				t.Fatalf("nextCronRun() error = %v", err)
			}
			if !got.Equal(testCase.want) {
				t.Fatalf("nextCronRun() = %v, want %v", got, testCase.want)
			}
		})
	}
}
