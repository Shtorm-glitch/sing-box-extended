package olcrtc

import (
	"context"
	"errors"
	"time"

	"github.com/sagernet/sing-box/option"
)

// ai-generated: create and start one prepared endpoint carrier.
type endpointCarrierFactory func(context.Context, uint64, string, string) error

// ai-generated: coordinate external epochs with endpoint server carriers.
type endpointRotationController struct {
	manager      *endpointCarrierManager
	rotation     option.OLCRTCRotationOptions
	machine      rotationMachine
	fetch        rotationStateFetcher
	create       endpointCarrierFactory
	pollInterval time.Duration
	onError      func(error)
	onTransition func(rotationPhase, uint64, string, string)
}

// ai-generated: poll external state until the endpoint context is cancelled.
func (c *endpointRotationController) run(ctx context.Context) {
	c.refresh(ctx, time.Now())
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			c.refresh(ctx, now)
		}
	}
}

// ai-generated: fetch and apply one endpoint rotation state snapshot.
func (c *endpointRotationController) refresh(ctx context.Context, now time.Time) {
	state, err := c.fetch(ctx)
	if err == nil {
		err = c.step(ctx, state, now)
	}
	if err != nil && c.onError != nil {
		c.onError(err)
	}
}

// ai-generated: advance endpoint preparation, readiness, switch, and deadline.
func (c *endpointRotationController) step(ctx context.Context, state rotationState, now time.Time) error {
	previousPhase := c.machine.phase
	previousEpoch := c.machine.epoch
	defer c.reportTransition(previousPhase, previousEpoch)
	if err := c.machine.apply(state); err != nil {
		if errors.Is(err, errRotationEpochStale) {
			return nil
		}
		return err
	}
	if state.Epoch == previousEpoch && c.machine.phase == rotationSingleActive &&
		c.machine.activeRoom == state.NextRoom {
		return nil
	}
	if c.machine.phase == rotationDraining {
		c.machine.advance(now, true)
		return nil
	}
	if now.Before(state.PrepareAt) {
		c.machine.advance(now, false)
		return nil
	}
	if !c.manager.hasPrepared() {
		rooms := rotationRoomMap(c.rotation)
		if err := c.create(ctx, state.Epoch, state.NextRoom, rooms[state.NextRoom]); err != nil {
			return err
		}
	}
	if !now.Before(state.DrainDeadline) {
		if err := c.manager.activatePrepared(state.DrainDeadline, true); err != nil {
			return err
		}
		c.machine.advance(now, false)
		return nil
	}
	ready := c.manager.preparedReady()
	c.machine.advance(now, ready)
	if ready && !now.Before(state.SwitchWindowStart) {
		if err := c.manager.activatePrepared(state.DrainDeadline, false); err != nil {
			return err
		}
		c.machine.advance(now, true)
	}
	return nil
}

// ai-generated: emit only logical room names and lifecycle metadata when state changes.
func (c *endpointRotationController) reportTransition(previousPhase rotationPhase, previousEpoch uint64) {
	if c.onTransition == nil || (previousPhase == c.machine.phase && previousEpoch == c.machine.epoch) {
		return
	}
	c.onTransition(c.machine.phase, c.machine.epoch, c.machine.activeRoom, c.machine.nextRoom)
}
