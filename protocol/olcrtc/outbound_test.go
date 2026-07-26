package olcrtc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// ai-generated: a failed carrier batch is retried without replacing the outbound.
func TestSuperviseOutboundCarrierRetries(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	var reports atomic.Int32
	done := make(chan struct{})
	go func() {
		superviseOutboundCarrier(ctx, func(context.Context) error {
			if runs.Add(1) == 2 {
				cancel()
			}
			return errors.New("carrier failed")
		}, func(error) {
			reports.Add(1)
		})
		close(done)
	}()
	<-done
	if got := runs.Load(); got != 2 {
		t.Fatalf("run count = %d, want 2", got)
	}
	if got := reports.Load(); got != 1 {
		t.Fatalf("report count = %d, want 1", got)
	}
}

// ai-generated: the ordered bootstrap carrier becomes supervised after its first batch exits.
func TestSuperviseRotationBootstrapCarrierContinuesAfterRunOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bootstrapErr := errors.New("bootstrap carrier failed")
	restarted := make(chan struct{})
	var reports atomic.Int32
	done := superviseRotationBootstrapCarrier(ctx, func(context.Context) error {
		return bootstrapErr
	}, func(context.Context) error {
		close(restarted)
		cancel()
		return nil
	}, func(error) {
		reports.Add(1)
	})
	if err := <-done; !errors.Is(err, bootstrapErr) {
		t.Fatalf("bootstrap error = %v, want %v", err, bootstrapErr)
	}
	select {
	case <-restarted:
	case <-time.After(3 * time.Second):
		t.Fatal("bootstrap carrier was not restarted")
	}
	if got := reports.Load(); got != 1 {
		t.Fatalf("report count = %d, want 1", got)
	}
}

// ai-generated: callers queued behind cold start leave promptly when their Dial context expires.
func TestAcquireBootstrapRespectsContext(t *testing.T) {
	t.Parallel()
	h := &Outbound{bootstrapGate: make(chan struct{}, 1)}
	h.bootstrapGate <- struct{}{}
	if err := h.acquireBootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := h.acquireBootstrap(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("expired acquire took %s", elapsed)
	}
	h.releaseBootstrap()
}

// ai-generated: negative cooldown delays another batch instead of returning an immediate failure.
func TestWaitUntilDelaysAndRespectsContext(t *testing.T) {
	t.Parallel()
	started := time.Now()
	if err := waitUntil(context.Background(), started.Add(40*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed < 30*time.Millisecond {
		t.Fatalf("cooldown returned after %s", elapsed)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := waitUntil(ctx, time.Now().Add(time.Second)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait error = %v", err)
	}
}
