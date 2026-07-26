package olcrtc

import (
	"errors"
	"testing"
	"time"
)

// ai-generated: create a deterministic valid rotation state for unit tests.
func validRotationState() rotationState {
	issued := time.Date(2026, 7, 15, 12, 0, 0, 0, time.UTC)
	return rotationState{
		Version: 1, Epoch: 7, ActiveRoom: "keny_new", NextRoom: "interview",
		IssuedAt: issued, PrepareAt: issued.Add(time.Minute),
		SwitchWindowStart: issued.Add(2 * time.Minute),
		SwitchWindowEnd:   issued.Add(3 * time.Minute),
		DrainDeadline:     issued.Add(4 * time.Minute),
	}
}

// ai-generated: verify the normal make-before-break transition sequence.
func TestRotationMachineSequence(t *testing.T) {
	t.Parallel()
	state := validRotationState()
	machine := newRotationMachine(state.ActiveRoom)
	if err := machine.apply(state); err != nil {
		t.Fatal(err)
	}
	if got := machine.advance(state.PrepareAt, false); got != rotationPreparingNext {
		t.Fatalf("phase before readiness = %s", got)
	}
	if got := machine.advance(state.PrepareAt, true); got != rotationDualActive {
		t.Fatalf("phase after readiness = %s", got)
	}
	if got := machine.advance(state.SwitchWindowStart, true); got != rotationDraining {
		t.Fatalf("phase at switch = %s", got)
	}
	machine.drainComplete()
	if machine.phase != rotationSingleActive || machine.activeRoom != state.NextRoom {
		t.Fatalf("completed machine = %+v", machine)
	}
}

// ai-generated: verify repeated epochs are idempotent and stale epochs are rejected.
func TestRotationMachineEpochHandling(t *testing.T) {
	t.Parallel()
	state := validRotationState()
	machine := newRotationMachine(state.ActiveRoom)
	if err := machine.apply(state); err != nil {
		t.Fatal(err)
	}
	if err := machine.apply(state); err != nil {
		t.Fatalf("repeated epoch error = %v", err)
	}
	stale := state
	stale.Epoch--
	if err := machine.apply(stale); !errors.Is(err, errRotationEpochStale) {
		t.Fatalf("stale epoch error = %v", err)
	}
}

// ai-generated: verify invalid time windows are rejected.
func TestRotationStateRejectsInvalidWindow(t *testing.T) {
	t.Parallel()
	state := validRotationState()
	state.SwitchWindowEnd = state.SwitchWindowStart.Add(-time.Second)
	if err := state.validate(); !errors.Is(err, errRotationStateInvalid) {
		t.Fatalf("validation error = %v", err)
	}
}

// ai-generated: verify readiness gates switching until the hard deadline.
func TestRotationMachineReadinessAndForcedDeadline(t *testing.T) {
	t.Parallel()
	state := validRotationState()
	machine := newRotationMachine(state.ActiveRoom)
	if err := machine.apply(state); err != nil {
		t.Fatal(err)
	}
	if got := machine.advance(state.SwitchWindowEnd, false); got != rotationPreparingNext {
		t.Fatalf("phase without readiness = %s", got)
	}
	if got := machine.advance(state.DrainDeadline, false); got != rotationSingleActive {
		t.Fatalf("phase at deadline = %s", got)
	}
	if machine.activeRoom != state.NextRoom || machine.nextRoom != "" {
		t.Fatalf("forced machine = %+v", machine)
	}
}
