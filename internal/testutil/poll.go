package testutil

import (
	"context"
	"time"
)

// Poll calls condition until it returns true, the context is canceled, or
// timeout expires. It is intended for tests that must wait for asynchronous
// server state instead of using a single fixed time.Sleep.
func Poll(ctx context.Context, timeout time.Duration, condition func() bool) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}
