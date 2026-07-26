package olcrtc

import (
	"context"
	"errors"
	"time"

	"github.com/sagernet/sing-box/option"
)

// ai-generated: create and start one independently owned carrier.
type rotationCarrierFactory func(context.Context, string, string) (carrierDialer, context.CancelFunc, error)

// ai-generated: obtain the latest validated external rotation state.
type rotationStateFetcher func(context.Context) (rotationState, error)

// ai-generated: coordinate external epochs with one two-carrier outbound manager.
type rotationController struct {
	manager      *outboundCarrierManager
	rotation     option.OLCRTCRotationOptions
	machine      rotationMachine
	fetch        rotationStateFetcher
	create       rotationCarrierFactory
	pollInterval time.Duration
	onError      func(error)
	onTransition func(rotationPhase, uint64, string, string)
}

// ai-generated: poll external state until the outbound context is cancelled.
func (c *rotationController) run(ctx context.Context) {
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

// ai-generated: advance from in-band snapshots while retaining timer-driven transitions.
func (c *rotationController) runInBand(ctx context.Context, initial rotationState, updates <-chan rotationState) {
	state := initial
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		if err := c.step(ctx, state, time.Now()); err != nil && c.onError != nil {
			c.onError(err)
		}
		select {
		case <-ctx.Done():
			return
		case next := <-updates:
			state = next
		case <-ticker.C:
		}
	}
}

// ai-generated: fetch one state and report only sanitized caller-facing errors.
func (c *rotationController) refresh(ctx context.Context, now time.Time) {
	state, err := c.fetch(ctx)
	if err == nil {
		err = c.step(ctx, state, now)
	}
	if err != nil && c.onError != nil {
		c.onError(err)
	}
}

// ai-generated: apply one external state snapshot to carrier lifecycle.
func (c *rotationController) step(ctx context.Context, state rotationState, now time.Time) error {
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
		dialer, cancel, err := c.create(ctx, state.NextRoom, rooms[state.NextRoom])
		if err != nil {
			return err
		}
		if err = c.manager.prepare(state.NextRoom, dialer, cancel); err != nil {
			cancel()
			return err
		}
	}
	if !now.Before(state.DrainDeadline) {
		if err := c.manager.forceActivatePrepared(); err != nil {
			return err
		}
		c.machine.advance(now, c.manager.preparedReady())
		return nil
	}
	ready := c.manager.preparedReady()
	c.machine.advance(now, ready)
	if ready && !now.Before(state.SwitchWindowStart) {
		if err := c.manager.activatePrepared(state.DrainDeadline); err != nil {
			return err
		}
		c.machine.advance(now, true)
	}
	return nil
}

// ai-generated: emit only logical room names and lifecycle metadata when state changes.
func (c *rotationController) reportTransition(previousPhase rotationPhase, previousEpoch uint64) {
	if c.onTransition == nil || (previousPhase == c.machine.phase && previousEpoch == c.machine.epoch) {
		return
	}
	c.onTransition(c.machine.phase, c.machine.epoch, c.machine.activeRoom, c.machine.nextRoom)
}
