package olcrtc

import (
	"errors"
	"time"
)

// ai-generated: rotation state machine states.
type rotationPhase string

const (
	rotationSingleActive  rotationPhase = "SINGLE_ACTIVE"
	rotationPreparingNext rotationPhase = "PREPARING_NEXT"
	rotationDualActive    rotationPhase = "DUAL_ACTIVE"
	rotationDraining      rotationPhase = "SWITCHED/DRAINING"
)

var (
	//nolint:gochecknoglobals // ai-generated: immutable sentinel error.
	errRotationEpochStale = errors.New("OLCRTC rotation epoch is stale")
	//nolint:gochecknoglobals // ai-generated: immutable sentinel error.
	errRotationStateInvalid = errors.New("OLCRTC rotation state is invalid")
)

// ai-generated: validated rotation state published outside WB.
type rotationState struct {
	Version           uint64
	Epoch             uint64
	ActiveRoom        string
	NextRoom          string
	PrepareAt         time.Time
	SwitchWindowStart time.Time
	SwitchWindowEnd   time.Time
	DrainDeadline     time.Time
	IssuedAt          time.Time
}

// ai-generated: pure state machine snapshot.
type rotationMachine struct {
	phase      rotationPhase
	epoch      uint64
	activeRoom string
	nextRoom   string
	state      rotationState
}

// ai-generated: construct a legacy-compatible single-room machine.
func newRotationMachine(activeRoom string) rotationMachine {
	return rotationMachine{phase: rotationSingleActive, activeRoom: activeRoom}
}

// ai-generated: validate ordering and room identity in external rotation state.
func (s rotationState) validate() error {
	if s.Version != 1 || s.Epoch == 0 || s.ActiveRoom == "" || s.NextRoom == "" {
		return errRotationStateInvalid
	}
	if s.ActiveRoom == s.NextRoom || s.IssuedAt.IsZero() || s.PrepareAt.IsZero() ||
		s.SwitchWindowStart.IsZero() || s.SwitchWindowEnd.IsZero() || s.DrainDeadline.IsZero() {
		return errRotationStateInvalid
	}
	if s.PrepareAt.Before(s.IssuedAt) || s.SwitchWindowStart.Before(s.PrepareAt) ||
		s.SwitchWindowEnd.Before(s.SwitchWindowStart) || s.DrainDeadline.Before(s.SwitchWindowEnd) {
		return errRotationStateInvalid
	}
	return nil
}

// ai-generated: apply a new epoch and ignore an identical repeated epoch.
func (m *rotationMachine) apply(state rotationState) error {
	if err := state.validate(); err != nil {
		return err
	}
	if state.Epoch < m.epoch {
		return errRotationEpochStale
	}
	if state.Epoch == m.epoch {
		return nil
	}
	m.epoch = state.Epoch
	m.phase = rotationSingleActive
	m.activeRoom = state.ActiveRoom
	m.nextRoom = state.NextRoom
	m.state = state
	return nil
}

// ai-generated: advance the pure machine from time and next-carrier readiness.
func (m *rotationMachine) advance(now time.Time, nextReady bool) rotationPhase {
	if m.epoch == 0 || now.Before(m.state.PrepareAt) {
		m.phase = rotationSingleActive
		return m.phase
	}
	if !nextReady {
		if !now.Before(m.state.DrainDeadline) {
			m.activateNext()
			return m.phase
		}
		m.phase = rotationPreparingNext
		return m.phase
	}
	if now.Before(m.state.SwitchWindowStart) {
		m.phase = rotationDualActive
		return m.phase
	}
	if !now.Before(m.state.DrainDeadline) {
		m.activateNext()
		return m.phase
	}
	m.phase = rotationDraining
	return m.phase
}

// ai-generated: finish draining before the hard deadline.
func (m *rotationMachine) drainComplete() {
	if m.phase == rotationDraining {
		m.activateNext()
	}
}

// ai-generated: promote the prepared room and clear the retired carrier.
func (m *rotationMachine) activateNext() {
	m.activeRoom = m.nextRoom
	m.nextRoom = ""
	m.phase = rotationSingleActive
}
