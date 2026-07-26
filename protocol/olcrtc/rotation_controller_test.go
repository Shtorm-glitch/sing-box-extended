package olcrtc

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// ai-generated: construct a controller with an installed initial fake carrier.
func newTestRotationController(
	t *testing.T,
	nextReady bool,
) (*rotationController, *fakeCarrierDialer, *fakeCarrierDialer, *atomic.Int32) {
	t.Helper()
	manager := newOutboundCarrierManager()
	active := newReadyFakeCarrier()
	next := &fakeCarrierDialer{}
	next.ready.Store(nextReady)
	t.Cleanup(active.closePeers)
	t.Cleanup(next.closePeers)
	t.Cleanup(manager.close)
	if err := manager.installInitial("keny_new", active, nil); err != nil {
		t.Fatal(err)
	}
	created := &atomic.Int32{}
	rotation := *validRotatingOptions().Rotation
	controller := &rotationController{
		manager:  manager,
		rotation: rotation,
		machine:  newRotationMachine("keny_new"),
		create: func(_ context.Context, name, room string) (carrierDialer, context.CancelFunc, error) {
			created.Add(1)
			if name != "interview" || room != "interview_slug" {
				t.Fatalf("created name = %q, room = %q", name, room)
			}
			return next, func() {}, nil
		},
	}
	return controller, active, next, created
}

// ai-generated: verify preparation timing, readiness, and new-stream routing.
func TestRotationControllerPrepareAndSwitch(t *testing.T) {
	t.Parallel()
	controller, active, next, created := newTestRotationController(t, true)
	state := validRotationState()
	if err := controller.step(context.Background(), state, state.PrepareAt.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 0 {
		t.Fatal("carrier prepared before prepare_at")
	}
	if err := controller.step(context.Background(), state, state.PrepareAt); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 1 || !controller.manager.hasPrepared() {
		t.Fatalf("created = %d, prepared = %v", created.Load(), controller.manager.hasPrepared())
	}
	if err := controller.step(context.Background(), state, state.SwitchWindowStart); err != nil {
		t.Fatal(err)
	}
	conn, err := controller.manager.dialContext(context.Background(), "tcp", "new:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if active.callCount() != 0 || next.callCount() != 1 {
		t.Fatalf("active calls = %d, next calls = %d", active.callCount(), next.callCount())
	}
}

// ai-generated: verify repeated and stale epochs do not create extra carriers.
func TestRotationControllerIgnoresRepeatedAndStaleEpochs(t *testing.T) {
	t.Parallel()
	controller, _, _, created := newTestRotationController(t, true)
	state := validRotationState()
	if err := controller.step(context.Background(), state, state.PrepareAt); err != nil {
		t.Fatal(err)
	}
	if err := controller.step(context.Background(), state, state.PrepareAt); err != nil {
		t.Fatal(err)
	}
	stale := state
	stale.Epoch--
	if err := controller.step(context.Background(), stale, state.PrepareAt); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 1 {
		t.Fatalf("created carriers = %d", created.Load())
	}
}

// ai-generated: verify hard deadline switches even when the prepared carrier is not ready.
func TestRotationControllerForcedDeadline(t *testing.T) {
	t.Parallel()
	controller, active, next, _ := newTestRotationController(t, false)
	state := validRotationState()
	var activeClosed atomic.Int32
	controller.manager.close()
	controller.manager = newOutboundCarrierManager()
	t.Cleanup(controller.manager.close)
	if err := controller.manager.installInitial("keny_new", active, func() { activeClosed.Add(1) }); err != nil {
		t.Fatal(err)
	}
	oldConn, err := controller.manager.dialContext(context.Background(), "tcp", "old:443")
	if err != nil {
		t.Fatal(err)
	}
	defer oldConn.Close()
	if err = controller.step(context.Background(), state, state.DrainDeadline); err != nil {
		t.Fatal(err)
	}
	if activeClosed.Load() != 1 {
		t.Fatalf("active close count = %d", activeClosed.Load())
	}
	conn, err := controller.manager.dialContext(context.Background(), "tcp", "new:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if next.callCount() != 1 {
		t.Fatalf("next calls = %d", next.callCount())
	}
}
