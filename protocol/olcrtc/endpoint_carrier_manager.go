package olcrtc

import (
	"context"
	"sync"
	"time"
)

// ai-generated: one server carrier and its accepted stream ownership.
type endpointCarrierSlot struct {
	epoch     uint64
	room      string
	cancel    context.CancelFunc
	ready     bool
	streams   int
	draining  bool
	closeOnce sync.Once
	timer     *time.Timer
}

// ai-generated: active, prepared, and draining server carriers for one endpoint.
type endpointCarrierManager struct {
	mu       sync.Mutex
	active   *endpointCarrierSlot
	prepared *endpointCarrierSlot
	draining *endpointCarrierSlot
	closed   bool
}

// ai-generated: create an empty endpoint carrier manager.
func newEndpointCarrierManager() *endpointCarrierManager {
	return &endpointCarrierManager{}
}

// ai-generated: install the initial server carrier.
func (m *endpointCarrierManager) installInitial(
	epoch uint64,
	room string,
	cancel context.CancelFunc,
) (*endpointCarrierSlot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.active != nil {
		return nil, errCarrierManagerNotReady
	}
	slot := &endpointCarrierSlot{epoch: epoch, room: room, cancel: cancel}
	m.active = slot
	return slot, nil
}

// ai-generated: stage one next server carrier while the active carrier keeps serving.
func (m *endpointCarrierManager) prepare(
	epoch uint64,
	room string,
	cancel context.CancelFunc,
) (*endpointCarrierSlot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.active == nil || m.draining != nil {
		return nil, errCarrierManagerNotReady
	}
	if m.prepared != nil {
		return nil, errCarrierAlreadyPrepared
	}
	slot := &endpointCarrierSlot{epoch: epoch, room: room, cancel: cancel}
	m.prepared = slot
	return slot, nil
}

// ai-generated: mark a server carrier ready after its first accepted peer session.
func (m *endpointCarrierManager) markReady(slot *endpointCarrierSlot) {
	m.mu.Lock()
	if !m.closed && (m.active == slot || m.prepared == slot) {
		slot.ready = true
	}
	m.mu.Unlock()
}

// ai-generated: report readiness of the staged server carrier.
func (m *endpointCarrierManager) preparedReady() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepared != nil && m.prepared.ready
}

// ai-generated: report readiness of a specific autonomous carrier slot.
func (m *endpointCarrierManager) slotReady(slot *endpointCarrierSlot) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slot != nil && slot.ready
}

// ai-generated: discard one failed prepared carrier without touching the active carrier.
func (m *endpointCarrierManager) discardPrepared(slot *endpointCarrierSlot) {
	m.mu.Lock()
	if m.prepared == slot {
		m.prepared = nil
	}
	m.mu.Unlock()
	if slot != nil {
		slot.close()
	}
}

// ai-generated: cancel the current autonomous probe when the active owner returns.
func (m *endpointCarrierManager) cancelPrepared() {
	m.mu.Lock()
	slot := m.prepared
	m.prepared = nil
	m.mu.Unlock()
	if slot != nil {
		slot.close()
	}
}

// ai-generated: report whether a next endpoint carrier is already staged.
func (m *endpointCarrierManager) hasPrepared() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepared != nil
}

// ai-generated: identify the current autonomous probe so stale carrier events are ignored.
func (m *endpointCarrierManager) preparedSlot() *endpointCarrierSlot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepared
}

// ai-generated: route new server streams to prepared carrier and drain the old carrier.
func (m *endpointCarrierManager) activatePrepared(deadline time.Time, force bool) error {
	m.mu.Lock()
	if m.closed || m.prepared == nil || m.draining != nil || (!force && !m.prepared.ready) {
		m.mu.Unlock()
		return errCarrierManagerNotReady
	}
	old := m.active
	m.active = m.prepared
	m.prepared = nil
	m.draining = old
	old.draining = true
	if old.streams == 0 || force || !deadline.After(time.Now()) {
		m.draining = nil
		m.mu.Unlock()
		old.close()
		return nil
	}
	old.timer = time.AfterFunc(time.Until(deadline), func() {
		m.forceClose(old)
	})
	m.mu.Unlock()
	return nil
}

// ai-generated: allow new target dials only on the current active server carrier.
func (m *endpointCarrierManager) allowNew(slot *endpointCarrierSlot) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closed && m.active == slot && !slot.draining
}

// ai-generated: admit handshakes on active or prepared carriers, never draining ones.
func (m *endpointCarrierManager) allowHandshake(slot *endpointCarrierSlot) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closed && !slot.draining && (m.active == slot || m.prepared == slot)
}

// ai-generated: count one accepted server stream for drain ownership.
func (m *endpointCarrierManager) streamOpen(slot *endpointCarrierSlot) {
	m.mu.Lock()
	if !m.closed {
		slot.streams++
	}
	m.mu.Unlock()
}

// ai-generated: release one server stream and close an empty draining carrier.
func (m *endpointCarrierManager) streamClose(slot *endpointCarrierSlot) {
	m.mu.Lock()
	if slot.streams > 0 {
		slot.streams--
	}
	closeSlot := slot.draining && slot.streams == 0
	if closeSlot && m.draining == slot {
		m.draining = nil
	}
	m.mu.Unlock()
	if closeSlot {
		slot.close()
	}
}

// ai-generated: enforce a server carrier hard drain deadline.
func (m *endpointCarrierManager) forceClose(slot *endpointCarrierSlot) {
	m.mu.Lock()
	if m.draining == slot {
		m.draining = nil
	}
	m.mu.Unlock()
	slot.close()
}

// ai-generated: stop all server carriers exactly once.
func (m *endpointCarrierManager) close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	slots := []*endpointCarrierSlot{m.active, m.prepared, m.draining}
	m.active, m.prepared, m.draining = nil, nil, nil
	m.mu.Unlock()
	for _, slot := range slots {
		if slot != nil {
			slot.close()
		}
	}
}

// ai-generated: cancel one server carrier and its timer once.
func (s *endpointCarrierSlot) close() {
	s.closeOnce.Do(func() {
		if s.timer != nil {
			s.timer.Stop()
		}
		if s.cancel != nil {
			s.cancel()
		}
	})
}
