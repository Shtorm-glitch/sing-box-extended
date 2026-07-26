package olcrtc

import (
	"context"
	"sync/atomic"
	"testing"
)

// ai-generated: verify endpoint controller prepares and readiness-gates server switch.
func TestEndpointRotationControllerPrepareAndSwitch(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	t.Cleanup(manager.close)
	if _, err := manager.installInitial(7, "keny_new", nil); err != nil {
		t.Fatal(err)
	}
	var created atomic.Int32
	controller := &endpointRotationController{
		manager:  manager,
		rotation: *validRotatingOptions().Rotation,
		machine:  newRotationMachine("keny_new"),
		create: func(_ context.Context, epoch uint64, name, room string) error {
			created.Add(1)
			slot, err := manager.prepare(epoch, name, nil)
			if err != nil {
				return err
			}
			if room != "interview_slug" {
				t.Fatalf("room URL = %q", room)
			}
			manager.markReady(slot)
			return nil
		},
	}
	state := validRotationState()
	if err := controller.step(context.Background(), state, state.PrepareAt); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 1 || !manager.hasPrepared() {
		t.Fatalf("created = %d, prepared = %v", created.Load(), manager.hasPrepared())
	}
	if err := controller.step(context.Background(), state, state.SwitchWindowStart); err != nil {
		t.Fatal(err)
	}
	if manager.hasPrepared() {
		t.Fatal("prepared carrier remained after switch")
	}
}

// ai-generated: verify endpoint controller ignores repeated and stale epochs.
func TestEndpointRotationControllerIgnoresOldEpochs(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	t.Cleanup(manager.close)
	if _, err := manager.installInitial(7, "keny_new", nil); err != nil {
		t.Fatal(err)
	}
	var created atomic.Int32
	controller := &endpointRotationController{
		manager:  manager,
		rotation: *validRotatingOptions().Rotation,
		machine:  newRotationMachine("keny_new"),
		create: func(_ context.Context, epoch uint64, name, _ string) error {
			created.Add(1)
			_, err := manager.prepare(epoch, name, nil)
			return err
		},
	}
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
