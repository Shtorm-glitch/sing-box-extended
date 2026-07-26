package olcrtc

import (
	"sync/atomic"
	"testing"
	"time"
)

// ai-generated: verify endpoint switch preserves old streams and rejects new old-carrier dials.
func TestEndpointCarrierManagerDrain(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	var oldClosed atomic.Int32
	var nextClosed atomic.Int32
	old, err := manager.installInitial(7, "keny_new", func() { oldClosed.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	next, err := manager.prepare(7, "interview", func() { nextClosed.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	manager.streamOpen(old)
	manager.markReady(next)
	if !manager.allowHandshake(next) {
		t.Fatal("prepared carrier rejects handshake")
	}
	if err = manager.activatePrepared(time.Now().Add(time.Minute), false); err != nil {
		t.Fatal(err)
	}
	if manager.allowNew(old) {
		t.Fatal("draining carrier accepts new streams")
	}
	if manager.allowHandshake(old) {
		t.Fatal("draining carrier accepts handshake")
	}
	if !manager.allowNew(next) {
		t.Fatal("new active carrier rejects new streams")
	}
	if oldClosed.Load() != 0 {
		t.Fatal("old carrier closed with active stream")
	}
	manager.streamClose(old)
	if oldClosed.Load() != 1 {
		t.Fatalf("old close count = %d", oldClosed.Load())
	}
	manager.close()
	if nextClosed.Load() != 1 {
		t.Fatalf("next close count = %d", nextClosed.Load())
	}
}

// ai-generated: verify endpoint switch waits for peer readiness.
func TestEndpointCarrierManagerReadiness(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	if _, err := manager.installInitial(7, "keny_new", nil); err != nil {
		t.Fatal(err)
	}
	next, err := manager.prepare(7, "interview", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.activatePrepared(time.Now().Add(time.Minute), false); err != errCarrierManagerNotReady {
		t.Fatalf("activation before readiness error = %v", err)
	}
	manager.markReady(next)
	if err = manager.activatePrepared(time.Now().Add(time.Minute), false); err != nil {
		t.Fatal(err)
	}
	manager.close()
}

// ai-generated: verify endpoint hard deadline closes the old carrier with active streams.
func TestEndpointCarrierManagerForcedDeadline(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	var oldClosed atomic.Int32
	old, err := manager.installInitial(7, "keny_new", func() { oldClosed.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err = manager.prepare(7, "interview", nil); err != nil {
		t.Fatal(err)
	}
	manager.streamOpen(old)
	if err = manager.activatePrepared(time.Now(), true); err != nil {
		t.Fatal(err)
	}
	if oldClosed.Load() != 1 {
		t.Fatalf("old close count = %d", oldClosed.Load())
	}
	manager.streamClose(old)
	if oldClosed.Load() != 1 {
		t.Fatalf("old carrier closed twice: %d", oldClosed.Load())
	}
	manager.close()
}

// ai-generated: verify endpoint manager never owns a third carrier.
func TestEndpointCarrierManagerBoundsCarrierCount(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	if _, err := manager.installInitial(7, "keny_new", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.prepare(7, "interview", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.prepare(7, "third", nil); err != errCarrierAlreadyPrepared {
		t.Fatalf("third carrier error = %v", err)
	}
	manager.close()
}
