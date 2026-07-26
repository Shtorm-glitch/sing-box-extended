package olcrtc

import (
	"context"
	"testing"
	"time"
)

// ai-generated: verify owner loss prepares the next room and drains for the agreed lower bound.
func TestEndpointAutonomousControllerSwitchesAfterReady(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	initial, err := manager.installInitial(0, "first", func() {})
	if err != nil {
		t.Fatal(err)
	}
	presence := make(chan endpointPresenceEvent, 8)
	carrier := make(chan endpointCarrierEvent, 4)
	created := make(chan *endpointCarrierSlot, 1)
	states := make(chan rotationState, 1)
	rotation := *validRotatingOptions().Rotation
	rotation.StateURL = ""
	rotation.Rooms[0].Name = "first"
	rotation.Rooms[1].Name = "second"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	controller := &endpointAutonomousController{
		manager: manager, rotation: rotation, presence: presence, carrier: carrier,
		create: func(_ context.Context, epoch uint64, room, _ string) error {
			slot, createErr := manager.prepare(epoch, room, func() {})
			if createErr == nil {
				created <- slot
			}
			return createErr
		},
		setState: func(state rotationState) { states <- state },
		random: func(minimum, _ time.Duration) time.Duration {
			if minimum == 5*time.Second {
				return time.Millisecond
			}
			return minimum
		},
		now:          func() time.Time { return time.Unix(100, 0) },
		initialEpoch: 1,
	}
	go controller.run(ctx, initial)

	presence <- endpointPresenceEvent{slot: initial, identity: "owner", name: "owner", owner: true, present: true}
	presence <- endpointPresenceEvent{slot: initial, identity: "owner", name: "owner", owner: true, present: false}
	var next *endpointCarrierSlot
	select {
	case next = <-created:
	case <-time.After(time.Second):
		t.Fatal("next room was not prepared")
	}
	manager.markReady(next)
	carrier <- endpointCarrierEvent{slot: next, ready: true}
	select {
	case state := <-states:
		if state.ActiveRoom != "first" || state.NextRoom != "second" {
			t.Fatalf("state rooms = %s -> %s", state.ActiveRoom, state.NextRoom)
		}
		if got := state.DrainDeadline.Sub(state.IssuedAt); got != 12*time.Minute {
			t.Fatalf("drain duration = %s", got)
		}
		if !manager.allowNew(next) || manager.allowNew(initial) {
			t.Fatal("carrier ownership did not switch")
		}
	case <-time.After(time.Second):
		t.Fatal("rotation state was not published")
	}
}

// ai-generated: verify a returning owner cancels an in-flight room probe.
func TestEndpointAutonomousControllerCancelsProbeWhenOwnerReturns(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	initial, err := manager.installInitial(0, "first", func() {})
	if err != nil {
		t.Fatal(err)
	}
	presence := make(chan endpointPresenceEvent, 8)
	carrier := make(chan endpointCarrierEvent, 4)
	created := make(chan *endpointCarrierSlot, 1)
	rotation := *validRotatingOptions().Rotation
	rotation.StateURL = ""
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	controller := &endpointAutonomousController{
		manager: manager, rotation: rotation, presence: presence, carrier: carrier,
		create: func(_ context.Context, epoch uint64, room, _ string) error {
			slot, createErr := manager.prepare(epoch, room, func() {})
			if createErr == nil {
				created <- slot
			}
			return createErr
		},
		setState:     func(rotationState) { t.Error("unexpected switch") },
		random:       func(time.Duration, time.Duration) time.Duration { return time.Millisecond },
		now:          time.Now,
		initialEpoch: 1,
	}
	go controller.run(ctx, initial)
	presence <- endpointPresenceEvent{slot: initial, identity: "owner", name: "owner", owner: true, present: true}
	presence <- endpointPresenceEvent{slot: initial, identity: "owner", name: "owner", owner: true, present: false}
	select {
	case <-created:
	case <-time.After(time.Second):
		t.Fatal("next room was not prepared")
	}
	presence <- endpointPresenceEvent{slot: initial, identity: "owner", name: "owner", owner: true, present: true}
	time.Sleep(10 * time.Millisecond)
	if manager.hasPrepared() {
		t.Fatal("prepared carrier remained after owner returned")
	}
}
