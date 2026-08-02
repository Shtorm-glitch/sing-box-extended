package olcrtc

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/sagernet/sing-box/option"
)

const managedParticipantPrefix = "sing-box-"

// ai-generated: one provider-neutral participant presence update scoped to a carrier.
type endpointPresenceEvent struct {
	slot     *endpointCarrierSlot
	identity string
	name     string
	owner    bool
	present  bool
}

// ai-generated: lifecycle notifications from an autonomous prepared carrier.
type endpointCarrierEvent struct {
	slot   *endpointCarrierSlot
	ready  bool
	failed bool
}

// ai-generated: coordinate room probing from owner presence without external rotation state.
type endpointAutonomousController struct {
	manager      *endpointCarrierManager
	rotation     option.OLCRTCRotationOptions
	create       endpointCarrierFactory
	setState     func(rotationState)
	presence     <-chan endpointPresenceEvent
	carrier      <-chan endpointCarrierEvent
	random       func(time.Duration, time.Duration) time.Duration
	now          func() time.Time
	ownerWait    time.Duration
	initialEpoch uint64
	onTransition func(rotationPhase, uint64, string, string, time.Duration)
}

// ai-generated: observe the active owner, probe the next room, then make-before-break.
func (c *endpointAutonomousController) run(ctx context.Context, initial *endpointCarrierSlot) {
	active := initial
	activeIndex := 0
	epoch := c.initialEpoch
	ownersBySlot := make(map[*endpointCarrierSlot]map[string]struct{})
	ownersBySlot[active] = make(map[string]struct{})
	ownerSeenBySlot := make(map[*endpointCarrierSlot]bool)
	var timer *time.Timer
	var timerC <-chan time.Time
	var ownerTimer *time.Timer
	var ownerTimerC <-chan time.Time
	probing := false
	var probingSlot *endpointCarrierSlot

	stopTimer := func() {
		if timer != nil && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerC = nil
	}
	stopOwnerTimer := func() {
		if ownerTimer != nil && !ownerTimer.Stop() {
			select {
			case <-ownerTimer.C:
			default:
			}
		}
		ownerTimerC = nil
	}
	scheduleOwnerObservation := func() {
		stopOwnerTimer()
		ownerTimer = time.NewTimer(c.ownerWait)
		ownerTimerC = ownerTimer.C
	}
	schedule := func(minimum, maximum time.Duration) {
		stopTimer()
		delay := c.random(minimum, maximum)
		timer = time.NewTimer(delay)
		timerC = timer.C
		if c.onTransition != nil {
			c.onTransition(rotationSingleActive, epoch, c.rotation.Rooms[activeIndex].Name, c.rotation.Rooms[1-activeIndex].Name, delay)
		}
	}

	graceMin, graceMax, retryMin, retryMax, drainMin, drainMax := autonomousRotationTiming(c.rotation)
	defer func() {
		stopTimer()
		stopOwnerTimer()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-c.presence:
			if !event.owner || strings.HasPrefix(event.name, managedParticipantPrefix) {
				continue
			}
			if event.slot != active && event.slot != c.manager.preparedSlot() {
				continue
			}
			owners := ownersBySlot[event.slot]
			if owners == nil {
				owners = make(map[string]struct{})
				ownersBySlot[event.slot] = owners
			}
			if event.present {
				owners[event.identity] = struct{}{}
				ownerSeenBySlot[event.slot] = true
				if event.slot == active {
					stopOwnerTimer()
					stopTimer()
					if probing {
						c.manager.cancelPrepared()
						probing = false
						probingSlot = nil
					}
				}
				continue
			}
			delete(owners, event.identity)
			if event.slot == active && ownerSeenBySlot[active] && len(owners) == 0 && !probing && timerC == nil {
				schedule(graceMin, graceMax)
			}
		case <-ownerTimerC:
			ownerTimerC = nil
			if len(ownersBySlot[active]) == 0 && !probing && timerC == nil {
				ownerSeenBySlot[active] = true
				schedule(graceMin, graceMax)
			}
		case <-timerC:
			timerC = nil
			if len(ownersBySlot[active]) != 0 {
				continue
			}
			probing = true
			next := 1 - activeIndex
			if err := c.create(ctx, epoch+1, c.rotation.Rooms[next].Name, c.rotation.Rooms[next].Room); err != nil {
				probing = false
				schedule(retryMin, retryMax)
				continue
			}
			probingSlot = c.manager.preparedSlot()
		case event := <-c.carrier:
			if event.slot == active {
				if event.failed && !probing && timerC == nil {
					probing = true
					next := 1 - activeIndex
					if err := c.create(ctx, epoch+1, c.rotation.Rooms[next].Name, c.rotation.Rooms[next].Room); err != nil {
						probing = false
						schedule(5*time.Second, 5*time.Second)
						continue
					}
					probingSlot = c.manager.preparedSlot()
					continue
				}
				if event.ready && !ownerSeenBySlot[active] && c.ownerWait > 0 {
					scheduleOwnerObservation()
				}
				continue
			}
			if !probing || event.slot != probingSlot {
				continue
			}
			if event.failed {
				probing = false
				probingSlot = nil
				if c.manager.slotReady(active) {
					schedule(retryMin, retryMax)
				} else {
					schedule(5*time.Second, 5*time.Second)
				}
				continue
			}
			if !event.ready {
				continue
			}
			now := c.now()
			drain := c.random(drainMin, drainMax)
			next := 1 - activeIndex
			state := rotationState{
				Version: 1, Epoch: epoch + 1,
				ActiveRoom: c.rotation.Rooms[activeIndex].Name,
				NextRoom:   c.rotation.Rooms[next].Name,
				IssuedAt:   now, PrepareAt: now, SwitchWindowStart: now,
				SwitchWindowEnd: now, DrainDeadline: now.Add(drain),
			}
			c.setState(state)
			if err := c.manager.activatePrepared(state.DrainDeadline, false); err != nil {
				probing = false
				schedule(retryMin, retryMax)
				continue
			}
			oldActive := active
			active = event.slot
			activeIndex = next
			epoch++
			stopOwnerTimer()
			delete(ownersBySlot, oldActive)
			delete(ownerSeenBySlot, oldActive)
			probing = false
			probingSlot = nil
			if c.onTransition != nil {
				c.onTransition(rotationDraining, epoch, state.ActiveRoom, state.NextRoom, drain)
			}
		}
	}
}

// ai-generated: choose an inclusive bounded duration using an injectable source in tests.
func randomDuration(minimum, maximum time.Duration) time.Duration {
	if maximum <= minimum {
		return minimum
	}
	return minimum + time.Duration(rand.Int64N(int64(maximum-minimum)+1))
}
