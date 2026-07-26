package olcrtc

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ai-generated: in-memory carrier dialer for ownership and routing tests.
type fakeCarrierDialer struct {
	mu    sync.Mutex
	calls int
	peers []net.Conn
	ready atomic.Bool
}

// ai-generated: return one end of an in-memory connection and retain its peer.
func (d *fakeCarrierDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	local, peer := net.Pipe()
	d.mu.Lock()
	d.calls++
	d.peers = append(d.peers, peer)
	d.mu.Unlock()
	return local, nil
}

// ai-generated: report controllable carrier readiness for switch tests.
func (d *fakeCarrierDialer) Ready() bool {
	return d.ready.Load()
}

// ai-generated: construct a ready fake carrier.
func newReadyFakeCarrier() *fakeCarrierDialer {
	carrier := &fakeCarrierDialer{}
	carrier.ready.Store(true)
	return carrier
}

// ai-generated: return the number of streams routed through this fake carrier.
func (d *fakeCarrierDialer) callCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

// ai-generated: close retained in-memory peers after a test.
func (d *fakeCarrierDialer) closePeers() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, peer := range d.peers {
		_ = peer.Close()
	}
}

// ai-generated: verify new streams switch while existing streams keep old ownership.
func TestOutboundCarrierManagerMakeBeforeBreak(t *testing.T) {
	t.Parallel()
	manager := newOutboundCarrierManager()
	oldDialer := newReadyFakeCarrier()
	newDialer := newReadyFakeCarrier()
	defer oldDialer.closePeers()
	defer newDialer.closePeers()
	var oldClosed atomic.Int32
	var newClosed atomic.Int32
	if err := manager.installInitial("keny_new", oldDialer, func() { oldClosed.Add(1) }); err != nil {
		t.Fatal(err)
	}
	oldConn, err := manager.dialContext(context.Background(), "tcp", "old:443")
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.prepare("interview", newDialer, func() { newClosed.Add(1) }); err != nil {
		t.Fatal(err)
	}
	beforeSwitch, err := manager.dialContext(context.Background(), "tcp", "before:443")
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.activatePrepared(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	newConn, err := manager.dialContext(context.Background(), "tcp", "new:443")
	if err != nil {
		t.Fatal(err)
	}
	if oldDialer.callCount() != 2 || newDialer.callCount() != 1 {
		t.Fatalf("old calls = %d, new calls = %d", oldDialer.callCount(), newDialer.callCount())
	}
	if oldClosed.Load() != 0 {
		t.Fatal("old carrier closed with active streams")
	}
	_ = oldConn.Close()
	if oldClosed.Load() != 0 {
		t.Fatal("old carrier closed before its final stream")
	}
	_ = beforeSwitch.Close()
	if oldClosed.Load() != 1 {
		t.Fatalf("old close count = %d", oldClosed.Load())
	}
	_ = newConn.Close()
	manager.close()
	if newClosed.Load() != 1 {
		t.Fatalf("new close count = %d", newClosed.Load())
	}
}

// ai-generated: verify the hard deadline cancels a carrier with open streams.
func TestOutboundCarrierManagerForcedDeadline(t *testing.T) {
	t.Parallel()
	manager := newOutboundCarrierManager()
	oldDialer := newReadyFakeCarrier()
	newDialer := newReadyFakeCarrier()
	defer oldDialer.closePeers()
	defer newDialer.closePeers()
	closed := make(chan struct{})
	if err := manager.installInitial("keny_new", oldDialer, func() { close(closed) }); err != nil {
		t.Fatal(err)
	}
	conn, err := manager.dialContext(context.Background(), "tcp", "old:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err = manager.prepare("interview", newDialer, nil); err != nil {
		t.Fatal(err)
	}
	if err = manager.activatePrepared(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("old carrier was not closed at deadline")
	}
	manager.close()
}

// ai-generated: verify only one prepared and one draining carrier can exist.
func TestOutboundCarrierManagerBoundsCarrierCount(t *testing.T) {
	t.Parallel()
	manager := newOutboundCarrierManager()
	first := newReadyFakeCarrier()
	second := newReadyFakeCarrier()
	third := newReadyFakeCarrier()
	defer first.closePeers()
	defer second.closePeers()
	defer third.closePeers()
	if err := manager.installInitial("keny_new", first, nil); err != nil {
		t.Fatal(err)
	}
	if err := manager.prepare("interview", second, nil); err != nil {
		t.Fatal(err)
	}
	if err := manager.prepare("third", third, nil); err != errCarrierAlreadyPrepared {
		t.Fatalf("second prepare error = %v", err)
	}
	conn, err := manager.dialContext(context.Background(), "tcp", "old:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err = manager.activatePrepared(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err = manager.prepare("third", third, nil); err != errCarrierManagerNotReady {
		t.Fatalf("prepare while draining error = %v", err)
	}
	manager.close()
}

// ai-generated: verify prepared carrier cannot become active before readiness.
func TestOutboundCarrierManagerRequiresPreparedReadiness(t *testing.T) {
	t.Parallel()
	manager := newOutboundCarrierManager()
	active := newReadyFakeCarrier()
	prepared := &fakeCarrierDialer{}
	defer active.closePeers()
	defer prepared.closePeers()
	if err := manager.installInitial("keny_new", active, nil); err != nil {
		t.Fatal(err)
	}
	if err := manager.prepare("interview", prepared, nil); err != nil {
		t.Fatal(err)
	}
	if err := manager.activatePrepared(time.Now().Add(time.Minute)); err != errCarrierManagerNotReady {
		t.Fatalf("activation before readiness error = %v", err)
	}
	prepared.ready.Store(true)
	if err := manager.activatePrepared(time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	manager.close()
}

// ai-generated: a fast server rejection reroutes new streams without closing existing old-room TCP.
func TestOutboundCarrierManagerRetireRejectedActive(t *testing.T) {
	manager := newOutboundCarrierManager()
	old := newReadyFakeCarrier()
	defer old.closePeers()
	closed := make(chan struct{}, 1)
	if err := manager.installInitial("old", old, func() { closed <- struct{}{} }); err != nil {
		t.Fatal(err)
	}
	oldConn, err := manager.dialContext(context.Background(), "tcp", "old:443")
	if err != nil {
		t.Fatal(err)
	}
	if !manager.retireRejectedActive("old", time.Now().Add(time.Minute)) {
		t.Fatal("active carrier was not retired")
	}
	select {
	case <-closed:
		t.Fatal("existing old-room stream was closed during recovery")
	default:
	}
	if err = manager.installInitial("new", newReadyFakeCarrier(), nil); err != nil {
		t.Fatal(err)
	}
	if manager.activeRoom() != "new" {
		t.Fatalf("active room = %q", manager.activeRoom())
	}
	if err = oldConn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("retired carrier remained open after its last stream closed")
	}
}
