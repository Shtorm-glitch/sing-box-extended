package olcrtc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"

	"github.com/gofrs/uuid/v5"
	"github.com/openlibrecommunity/olcrtc/pkg/olcrtc/tunnel"
)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.OLCRTCOptions](registry, C.TypeOLCRTC, NewOutbound)
}

type Outbound struct {
	outbound.Adapter
	ctx             context.Context
	logger          log.ContextLogger
	options         option.OLCRTCOptions
	carriers        *outboundCarrierManager
	connectWait     time.Duration
	streams         chan struct{}
	startOnce       sync.Once
	startErr        error
	rotationCancel  context.CancelFunc
	bootstrapDial   func(context.Context, string, string) (net.Conn, error)
	socketControl   tunnel.SocketControlFunc
	bootstrapGate   chan struct{}
	negativeUntil   time.Time
	updates         chan rotationState
	controllerOnce  sync.Once
	participantName string
}

func NewOutbound(ctx context.Context, _ adapter.Router, logger log.ContextLogger, tag string, options option.OLCRTCOptions) (adapter.Outbound, error) {
	if err := validateOptions(options, false); err != nil {
		return nil, err
	}
	wait := 15 * time.Second
	if options.ConnectWait > 0 {
		wait = time.Duration(options.ConnectWait)
	}
	h := &Outbound{
		Adapter:         outbound.NewAdapter(C.TypeOLCRTC, tag, []string{N.NetworkTCP}, []string{options.BootstrapOutbound}),
		ctx:             ctx,
		logger:          logger,
		options:         options,
		carriers:        newOutboundCarrierManager(),
		connectWait:     wait,
		streams:         make(chan struct{}, maxOrDefault(options.MaxStreams, 32)),
		bootstrapGate:   make(chan struct{}, 1),
		participantName: managedParticipantPrefix + uuid.Must(uuid.NewV4()).String(),
	}
	h.bootstrapGate <- struct{}{}
	return h, nil
}

// ai-generated: start legacy eagerly and leave two-room rotation lazy until the first Dial.
func (h *Outbound) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	h.startOnce.Do(func() {
		manager := service.FromContext[adapter.OutboundManager](h.ctx)
		networkManager := service.FromContext[adapter.NetworkManager](h.ctx)
		bootstrap, loaded := manager.Outbound(h.options.BootstrapOutbound)
		if !loaded {
			h.startErr = E.New("OLCRTC bootstrap outbound not found: ", h.options.BootstrapOutbound)
			return
		}
		bootstrapDial := func(ctx context.Context, network, address string) (net.Conn, error) {
			return bootstrap.DialContext(ctx, network, M.ParseSocksaddr(address))
		}
		h.bootstrapDial = bootstrapDial
		h.socketControl = tunnel.SocketControlFunc(networkManager.AutoDetectInterfaceFunc())
		tunnel.RegisterDefaults()
		if h.options.Rotation != nil {
			h.updates = make(chan rotationState, 1)
			return
		}
		client, _, cancel := h.createCarrier(h.options.Room, nil, true)
		if err := h.carriers.installInitial(h.options.Room, client, cancel); err != nil {
			cancel()
			h.startErr = err
			return
		}
	})
	return h.startErr
}

// ai-generated: construct one independently cancellable carrier with redacted lifecycle logging.
func (h *Outbound) createCarrier(roomURL string, onState func(rotationState), supervised bool) (*tunnel.Client, context.Context, context.CancelFunc) {
	client := tunnel.NewClient(tunnel.ClientConfig{
		Transport: h.options.Transport, Carrier: h.options.Provider, RoomURL: roomURL,
		Name:   h.participantName,
		KeyHex: h.options.Key, DNSServer: h.options.DNS, BootstrapDialContext: h.bootstrapDial,
		SocketControl: h.socketControl, OnRotationState: func(wire tunnel.RotationState) {
			state := rotationState{
				Version: uint64(wire.Version), Epoch: wire.Epoch,
				ActiveRoom: wire.ActiveRoom, NextRoom: wire.NextRoom,
				PrepareAt: wire.PrepareAt, SwitchWindowStart: wire.SwitchWindowStart,
				SwitchWindowEnd: wire.SwitchWindowEnd, DrainDeadline: wire.DrainDeadline,
				IssuedAt: wire.IssuedAt,
			}
			if state.validate() == nil && onState != nil {
				onState(state)
			}
		},
	})
	runCtx, cancel := context.WithCancel(h.ctx)
	if supervised {
		go superviseOutboundCarrier(runCtx, client.Run, func(err error) {
			h.logger.ErrorContext(runCtx, E.Cause(err, "OLCRTC client stopped; restarting carrier"))
		})
	}
	return client, runCtx, cancel
}

// ai-generated: retain supervision after the ordered bootstrap RunOnce exits.
func (h *Outbound) runRotationBootstrapCarrier(ctx context.Context, client *tunnel.Client) <-chan error {
	return superviseRotationBootstrapCarrier(ctx, client.RunOnce, client.Run, func(err error) {
		h.logger.ErrorContext(ctx, E.Cause(err, "OLCRTC client stopped; restarting carrier"))
	})
}

// ai-generated: report the bootstrap exit to the waiter, then keep restarting the same carrier.
func superviseRotationBootstrapCarrier(
	ctx context.Context,
	runOnce func(context.Context) error,
	run func(context.Context) error,
	report func(error),
) <-chan error {
	done := make(chan error, 1)
	go func() {
		err := runOnce(ctx)
		done <- err
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			report(err)
		}
		superviseOutboundCarrier(ctx, run, report)
	}()
	return done
}

// ai-generated: perform one singleflight ordered room pass for a new TCP Dial.
func (h *Outbound) ensureRotationCarrier(ctx context.Context) error {
	return h.ensureRotationCarrierExcept(ctx, "")
}

// ai-generated: perform an ordered room pass while excluding a carrier explicitly rejected as draining.
func (h *Outbound) ensureRotationCarrierExcept(ctx context.Context, excludedRoom string) error {
	h.carriers.discardDeadActive()
	if h.carriers.activeReady() {
		return nil
	}
	if err := h.acquireBootstrap(ctx); err != nil {
		return err
	}
	defer h.releaseBootstrap()
	h.carriers.discardDeadActive()
	if h.carriers.activeReady() {
		return nil
	}
	if err := waitUntil(ctx, h.negativeUntil); err != nil {
		return err
	}
	var lastErr error
	for _, configured := range h.options.Rotation.Rooms {
		if configured.Name == excludedRoom {
			continue
		}
		stateCh := make(chan rotationState, 1)
		client, runCtx, cancel := h.createCarrier(configured.Room, func(state rotationState) {
			select {
			case stateCh <- state:
			default:
			}
		}, false)
		done := h.runRotationBootstrapCarrier(runCtx, client)
		state, err := waitCarrierState(ctx, client, stateCh, done)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		if err = h.carriers.installInitial(configured.Name, client, cancel); err != nil {
			cancel()
			return err
		}
		h.startInBandController(state, configured.Name)
		h.publishRotationUpdate(state)
		return nil
	}
	h.negativeUntil = time.Now().Add(2 * time.Second)
	return E.Cause(lastErr, "OLCRTC ordered room pass failed")
}

// ai-generated: acquire the single cold-start owner without retaining expired callers.
func (h *Outbound) acquireBootstrap(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.bootstrapGate:
		return nil
	}
}

// ai-generated: release the single cold-start owner.
func (h *Outbound) releaseBootstrap() {
	h.bootstrapGate <- struct{}{}
}

// ai-generated: delay the next cold-start batch while respecting the caller deadline.
func waitUntil(ctx context.Context, deadline time.Time) error {
	delay := time.Until(deadline)
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ai-generated: wait until both the carrier and its first authoritative state are available.
func waitCarrierState(ctx context.Context, client *tunnel.Client, states <-chan rotationState, done <-chan error) (rotationState, error) {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	var state rotationState
	for {
		if state.Epoch != 0 && client.Ready() {
			return state, nil
		}
		select {
		case <-ctx.Done():
			return rotationState{}, ctx.Err()
		case err := <-done:
			return rotationState{}, err
		case state = <-states:
		case <-ticker.C:
		}
	}
}

// ai-generated: start timer-driven make-before-break from in-band updates exactly once.
func (h *Outbound) startInBandController(initial rotationState, connectedRoom string) {
	h.controllerOnce.Do(func() {
		ctx, cancel := context.WithCancel(h.ctx)
		h.rotationCancel = cancel
		machine := newRotationMachine(connectedRoom)
		_ = machine.apply(initial)
		machine.activeRoom = connectedRoom
		controller := &rotationController{
			manager: h.carriers, rotation: *h.options.Rotation, machine: machine,
			pollInterval: time.Second,
			create: func(_ context.Context, _ string, roomURL string) (carrierDialer, context.CancelFunc, error) {
				client, _, stop := h.createCarrier(roomURL, h.publishRotationUpdate, true)
				return client, stop, nil
			},
			onError: func(err error) { h.logger.ErrorContext(ctx, E.Cause(err, "OLCRTC in-band rotation controller")) },
			onTransition: func(phase rotationPhase, epoch uint64, activeRoom, nextRoom string) {
				h.logger.InfoContext(ctx, fmt.Sprintf("OLCRTC outbound rotation epoch=%d phase=%s active_room=%s next_room=%s", epoch, phase, activeRoom, nextRoom))
			},
		}
		go controller.runInBand(ctx, initial, h.updates)
	})
}

// ai-generated: retain only the newest pending validated in-band state.
func (h *Outbound) publishRotationUpdate(state rotationState) {
	select {
	case h.updates <- state:
	default:
		select {
		case <-h.updates:
		default:
		}
		select {
		case h.updates <- state:
		default:
		}
	}
}

const outboundCarrierRestartDelay = 2 * time.Second

// ai-generated: restart only the failed carrier after its bounded connector batch exits.
func superviseOutboundCarrier(ctx context.Context, run func(context.Context) error, report func(error)) {
	for ctx.Err() == nil {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			report(err)
		}
		timer := time.NewTimer(outboundCarrierRestartDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// ai-generated: close every carrier owned by this outbound.
func (h *Outbound) Close() error {
	if h.rotationCancel != nil {
		h.rotationCancel()
	}
	h.carriers.close()
	return nil
}

// ai-generated: route each new TCP stream through the current active carrier.
func (h *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	if N.NetworkName(network) != N.NetworkTCP {
		return nil, E.New("OLCRTC MVP supports TCP only")
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		wait := h.connectWait
		if h.options.Rotation != nil {
			wait *= time.Duration(len(h.options.Rotation.Rooms))
		}
		ctx, cancel = context.WithTimeout(ctx, wait)
		defer cancel()
	}
	if h.options.Rotation != nil {
		if err := h.ensureRotationCarrier(ctx); err != nil {
			return nil, err
		}
	}
	select {
	case h.streams <- struct{}{}:
	case <-ctx.Done():
		return nil, E.Cause(ctx.Err(), "wait for OLCRTC stream slot")
	}
	conn, err := h.carriers.dialContext(ctx, N.NetworkTCP, destination.String())
	if err != nil {
		<-h.streams
		if h.options.Rotation != nil && errors.Is(err, tunnel.ErrRemoteNotReady) {
			failedRoom := h.carriers.activeRoom()
			_, _, _, _, _, drainMax := autonomousRotationTiming(*h.options.Rotation)
			if failedRoom != "" && h.carriers.retireRejectedActive(failedRoom, time.Now().Add(drainMax)) {
				if recoveryErr := h.ensureRotationCarrierExcept(ctx, failedRoom); recoveryErr != nil {
					return nil, recoveryErr
				}
				select {
				case h.streams <- struct{}{}:
				case <-ctx.Done():
					return nil, E.Cause(ctx.Err(), "wait for OLCRTC recovery stream slot")
				}
				conn, err = h.carriers.dialContext(ctx, N.NetworkTCP, destination.String())
				if err == nil {
					return &limitedConn{Conn: conn, release: func() { <-h.streams }}, nil
				}
				<-h.streams
			}
		}
		return nil, err
	}
	return &limitedConn{Conn: conn, release: func() { <-h.streams }}, nil
}

type limitedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}

func (h *Outbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, E.New("OLCRTC MVP does not support UDP")
}
