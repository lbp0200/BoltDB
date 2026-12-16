package testutil

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestPollReturnsWhenConditionBecomesTrue(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	ok := Poll(t.Context(), time.Second, func() bool {
		return calls.Add(1) >= 3
	})
	if !ok {
		t.Fatal("Poll did not observe condition becoming true")
	}
}

func TestPollRespectsTimeout(t *testing.T) {
	t.Parallel()
	ok := Poll(t.Context(), 30*time.Millisecond, func() bool { return false })
	if ok {
		t.Fatal("Poll returned true after timeout")
	}
}

func TestPollUsesContextDeadline(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		Poll(ctx, time.Minute, func() bool { return false })
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Poll did not return after context cancellation")
	}
}
