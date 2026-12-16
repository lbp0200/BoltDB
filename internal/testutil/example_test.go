package testutil_test

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

func ExamplePoll() {
	var ready atomic.Bool
	go func() {
		time.Sleep(20 * time.Millisecond)
		ready.Store(true)
	}()
	if !testutil.Poll(context.Background(), time.Second, func() bool { return ready.Load() }) {
		panic("condition did not become true")
	}
	// Output:
}
