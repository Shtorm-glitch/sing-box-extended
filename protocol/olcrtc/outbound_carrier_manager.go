package olcrtc

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"
)

var (
	//nolint:gochecknoglobals // ai-generated: immutable sentinel error.
	errCarrierManagerNotReady = errors.New("OLCRTC active carrier is not ready")
	//nolint:gochecknoglobals // ai-generated: immutable sentinel error.
	errCarrierAlreadyPrepared = errors.New("OLCRTC next carrier is already prepared")
)

// ai-generated: minimal dial surface implemented by tunnel.Client.
type carrierDialer interface {
	DialContext(context.Context, string, string) (net.Conn, error)
	Ready() bool
}

// ai-generated: one independently cancellable carrier and its stream ownership.
type outboundCarrierSlot struct {
	room      string
	dialer    carrierDialer
	cancel    context.CancelFunc
	streams   int
	draining  bool
	closeOnce sync.Once
	timer     *time.Timer
}

// ai-generated: active, prepared, and draining carrier ownership for one outbound.
type outboundCarrierManager struct {
	mu       sync.Mutex
	active   *outboundCarrierSlot
	prepared *outboundCarrierSlot
	draining *outboundCarrierSlot
	closed   bool
}

// ai-generated: create an empty carrier manager.
func newOutboundCarrierManager() *outboundCarrierManager {
	return &outboundCarrierManager{}
}

// ai-generated: install the legacy or externally selected initial carrier.
func (m *outboundCarrierManager) installInitial(room string, dialer carrierDialer, cancel context.CancelFunc) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.active != nil {
		return errCarrierManagerNotReady
	}
	m.active = &outboundCarrierSlot{room: room, dialer: dialer, cancel: cancel}
	return nil
}

// ai-generated: stage one next carrier without changing new-stream routing.
func (m *outboundCarrierManager) prepare(room string, dialer carrierDialer, cancel context.CancelFunc) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.active == nil || m.draining != nil {
		return errCarrierManagerNotReady
	}
	if m.prepared != nil {
		return errCarrierAlreadyPrepared
	}
	m.prepared = &outboundCarrierSlot{room: room, dialer: dialer, cancel: cancel}
	return nil
}

// ai-generated: route new streams to prepared carrier and drain the previous active carrier.
func (m *outboundCarrierManager) activatePrepared(deadline time.Time) error {
	return m.activatePreparedInternal(deadline, true)
}

// ai-generated: force the prepared carrier active at the hard deadline.
func (m *outboundCarrierManager) forceActivatePrepared() error {
	return m.activatePreparedInternal(time.Now(), false)
}

// ai-generated: switch carriers with optional readiness enforcement.
func (m *outboundCarrierManager) activatePreparedInternal(deadline time.Time, requireReady bool) error {
	m.mu.Lock()
	if m.closed || m.prepared == nil || m.draining != nil ||
		(requireReady && !m.prepared.dialer.Ready()) {
		m.mu.Unlock()
		return errCarrierManagerNotReady
	}
	old := m.active
	m.active = m.prepared
	m.prepared = nil
	m.draining = old
	old.draining = true
	if old.streams == 0 {
		m.draining = nil
		m.mu.Unlock()
		old.close()
		return nil
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		m.draining = nil
		m.mu.Unlock()
		old.close()
		return nil
	}
	old.timer = time.AfterFunc(delay, func() {
		m.forceClose(old)
	})
	m.mu.Unlock()
	return nil
}

// ai-generated: report whether a next carrier is already staged.
func (m *outboundCarrierManager) hasPrepared() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepared != nil
}

// ai-generated: report readiness of the staged carrier.
func (m *outboundCarrierManager) preparedReady() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepared != nil && m.prepared.dialer.Ready()
}

// ai-generated: report whether the active slot currently accepts new dials.
func (m *outboundCarrierManager) activeReady() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.closed && m.active != nil && m.active.dialer.Ready()
}

// ai-generated: return the logical room currently selected for new streams.
func (m *outboundCarrierManager) activeRoom() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		return ""
	}
	return m.active.room
}

// ai-generated: stop routing new streams to a remotely draining carrier while preserving its existing streams.
func (m *outboundCarrierManager) retireRejectedActive(room string, deadline time.Time) bool {
	m.mu.Lock()
	if m.closed || m.active == nil || m.active.room != room || m.prepared != nil || m.draining != nil {
		m.mu.Unlock()
		return false
	}
	slot := m.active
	m.active = nil
	m.draining = slot
	slot.draining = true
	if slot.streams == 0 {
		m.draining = nil
		m.mu.Unlock()
		slot.close()
		return true
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		m.draining = nil
		m.mu.Unlock()
		slot.close()
		return true
	}
	slot.timer = time.AfterFunc(delay, func() { m.forceClose(slot) })
	m.mu.Unlock()
	return true
}

// ai-generated: discard a dead idle active carrier so the next Dial can re-bootstrap.
func (m *outboundCarrierManager) discardDeadActive() {
	m.mu.Lock()
	if m.active == nil || m.active.dialer.Ready() || m.active.streams != 0 || m.draining != nil {
		m.mu.Unlock()
		return
	}
	slot := m.active
	m.active = nil
	m.mu.Unlock()
	slot.close()
}

// ai-generated: dial only through the carrier active at stream creation time.
func (m *outboundCarrierManager) dialContext(
	ctx context.Context,
	network string,
	address string,
) (net.Conn, error) {
	m.mu.Lock()
	if m.closed || m.active == nil {
		m.mu.Unlock()
		return nil, errCarrierManagerNotReady
	}
	slot := m.active
	slot.streams++
	m.mu.Unlock()
	conn, err := slot.dialer.DialContext(ctx, network, address)
	if err != nil {
		m.release(slot)
		return nil, err
	}
	return &carrierTrackedConn{Conn: conn, release: func() { m.release(slot) }}, nil
}

// ai-generated: release stream ownership and retire an empty draining carrier.
func (m *outboundCarrierManager) release(slot *outboundCarrierSlot) {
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

// ai-generated: enforce the hard drain deadline for one retired carrier.
func (m *outboundCarrierManager) forceClose(slot *outboundCarrierSlot) {
	m.mu.Lock()
	if m.draining == slot {
		m.draining = nil
	}
	m.mu.Unlock()
	slot.close()
}

// ai-generated: stop all owned carriers exactly once.
func (m *outboundCarrierManager) close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	slots := []*outboundCarrierSlot{m.active, m.prepared, m.draining}
	m.active, m.prepared, m.draining = nil, nil, nil
	m.mu.Unlock()
	for _, slot := range slots {
		if slot != nil {
			slot.close()
		}
	}
}

// ai-generated: cancel a carrier and its deadline timer once.
func (s *outboundCarrierSlot) close() {
	s.closeOnce.Do(func() {
		if s.timer != nil {
			s.timer.Stop()
		}
		if s.cancel != nil {
			s.cancel()
		}
	})
}

// ai-generated: preserve carrier ownership until an established stream closes.
type carrierTrackedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

// ai-generated: release the stream counter once after closing the underlying connection.
func (c *carrierTrackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
