package olcrtc

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/endpoint"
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

func RegisterEndpoint(registry *endpoint.Registry) {
	endpoint.Register[option.OLCRTCOptions](registry, C.TypeOLCRTC, NewEndpoint)
}

type Endpoint struct {
	endpoint.Adapter
	ctx             context.Context
	logger          log.ContextLogger
	options         option.OLCRTCOptions
	participantName string
	carriers        *endpointCarrierManager
	rotationCancel  context.CancelFunc
	closeMu         sync.Mutex
	started         bool
	peersMu         sync.Mutex
	peers           map[string]struct{}
	stateMu         sync.RWMutex
	state           rotationState
}

func NewEndpoint(ctx context.Context, _ adapter.Router, logger log.ContextLogger, tag string, options option.OLCRTCOptions) (adapter.Endpoint, error) {
	if err := validateOptions(options, true); err != nil {
		return nil, err
	}
	dependencies := []string{options.BootstrapOutbound, options.Outbound}
	return &Endpoint{
		Adapter: endpoint.NewAdapter(C.TypeOLCRTC, tag, []string{N.NetworkTCP}, dependencies),
		ctx:     ctx, logger: logger, options: options,
		participantName: "sing-box-" + uuid.Must(uuid.NewV4()).String(),
		carriers:        newEndpointCarrierManager(),
		peers:           make(map[string]struct{}),
	}, nil
}

// ai-generated: start legacy server carrier or bootstrap endpoint rotation.
func (e *Endpoint) Start(stage adapter.StartStage) error {
	if stage != adapter.StartStatePostStart {
		return nil
	}
	e.closeMu.Lock()
	defer e.closeMu.Unlock()
	if e.started {
		return nil
	}
	e.started = true
	connectWait := 15 * time.Second
	if e.options.ConnectWait > 0 {
		connectWait = time.Duration(e.options.ConnectWait)
	}
	roomName := ""
	roomURL := e.options.Room
	var initialState rotationState
	autonomous := e.options.Rotation != nil && e.options.Rotation.StateURL == ""
	if autonomous {
		roomName = e.options.Rotation.Rooms[0].Name
		roomURL = e.options.Rotation.Rooms[0].Room
		now := time.Now()
		idleDeadline := now.Add(100 * 365 * 24 * time.Hour)
		initialState = rotationState{
			Version: 1, Epoch: 1, ActiveRoom: roomName,
			NextRoom: e.options.Rotation.Rooms[1].Name, IssuedAt: now,
			PrepareAt: idleDeadline, SwitchWindowStart: idleDeadline,
			SwitchWindowEnd: idleDeadline, DrainDeadline: idleDeadline,
		}
		e.setRotationState(initialState)
	} else if e.options.Rotation != nil {
		fetchCtx, fetchCancel := context.WithTimeout(e.ctx, connectWait)
		state, err := fetchRotationState(
			fetchCtx,
			e.options.Rotation.StateURL,
			*e.options.Rotation,
			e.bootstrapDialContext,
		)
		fetchCancel()
		if err != nil {
			e.started = false
			return err
		}
		initialState = state
		e.setRotationState(state)
		roomName = state.ActiveRoom
		roomURL = rotationRoomMap(*e.options.Rotation)[roomName]
	}
	tunnel.RegisterDefaults()
	presenceEvents := make(chan endpointPresenceEvent, 32)
	carrierEvents := make(chan endpointCarrierEvent, 4)
	var initialSlot *endpointCarrierSlot
	createCarrier := func(epoch uint64, logicalRoom, actualRoom string, initial bool) error {
		runCtx, cancel := context.WithCancel(e.ctx)
		var slot *endpointCarrierSlot
		var err error
		if initial {
			slot, err = e.carriers.installInitial(epoch, logicalRoom, cancel)
		} else {
			slot, err = e.carriers.prepare(epoch, logicalRoom, cancel)
		}
		if err != nil {
			cancel()
			return err
		}
		if initial {
			initialSlot = slot
		}
		serverConfig := tunnel.Config{
			Transport: e.options.Transport,
			Carrier:   e.options.Provider,
			RoomURL:   actualRoom,
			Name:      e.participantName,
			KeyHex:    e.options.Key,
			DNSServer: e.options.DNS,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				if !e.carriers.allowNew(slot) {
					return nil, E.New("OLCRTC endpoint carrier is draining")
				}
				return e.dialContext(ctx, network, address)
			},
			AuthHook:      e.authorizeSlotFor(slot, epoch, logicalRoom),
			RotationState: e.controlRotationState,
			OnCarrierReady: func() {
				e.carriers.markReady(slot)
				if autonomous {
					select {
					case carrierEvents <- endpointCarrierEvent{slot: slot, ready: true}:
					default:
					}
				}
			},
			OnParticipantPresence: func(identity, name string, owner, present bool) {
				if !autonomous {
					return
				}
				select {
				case presenceEvents <- endpointPresenceEvent{
					slot: slot, identity: identity, name: name, owner: owner, present: present,
				}:
				default:
				}
			},
			OnSessionClose: e.sessionClosed,
			OnStreamOpen: func(string) {
				e.carriers.streamOpen(slot)
			},
			OnStreamClose: func(string) {
				e.carriers.streamClose(slot)
			},
			BootstrapDialContext: e.bootstrapDialContext,
			SocketControl: tunnel.SocketControlFunc(
				service.FromContext[adapter.NetworkManager](e.ctx).AutoDetectInterfaceFunc(),
			),
			MaxStreamsPerClient: maxOrDefault(e.options.MaxStreams, 32),
		}
		run := func(ctx context.Context) error { return tunnel.New(serverConfig).Run(ctx) }
		report := func(err error) { e.logger.ErrorContext(runCtx, err) }
		if autonomous && initial {
			go runAutonomousInitialCarrier(runCtx, slot, run, e.carriers, carrierEvents, report)
		} else if autonomous {
			go runAutonomousPreparedCarrier(runCtx, slot, run, e.carriers, carrierEvents, report)
		} else {
			go runEndpointCarrier(runCtx, run, report)
		}
		return nil
	}
	initialEpoch := uint64(0)
	if autonomous {
		initialEpoch = initialState.Epoch
	} else if e.options.Rotation != nil {
		initialEpoch = initialState.Epoch
	}
	if err := createCarrier(initialEpoch, roomName, roomURL, true); err != nil {
		e.started = false
		return err
	}
	if autonomous {
		controllerCtx, controllerCancel := context.WithCancel(e.ctx)
		e.rotationCancel = controllerCancel
		controller := &endpointAutonomousController{
			manager: e.carriers, rotation: *e.options.Rotation,
			create: func(_ context.Context, epoch uint64, logicalRoom, actualRoom string) error {
				return createCarrier(epoch, logicalRoom, actualRoom, false)
			},
			setState: e.setRotationState, presence: presenceEvents, carrier: carrierEvents,
			random: randomDuration, now: time.Now, ownerWait: 10 * time.Second, initialEpoch: initialState.Epoch,
			onTransition: func(phase rotationPhase, epoch uint64, activeRoom, nextRoom string, delay time.Duration) {
				e.logger.InfoContext(controllerCtx, fmt.Sprintf(
					"OLCRTC autonomous rotation epoch=%d phase=%s active_room=%s next_room=%s delay=%s",
					epoch, phase, activeRoom, nextRoom, delay,
				))
			},
		}
		go controller.run(controllerCtx, initialSlot)
	} else if e.options.Rotation != nil {
		machine := newRotationMachine(initialState.ActiveRoom)
		if err := machine.apply(initialState); err != nil {
			e.carriers.close()
			e.started = false
			return err
		}
		controllerCtx, controllerCancel := context.WithCancel(e.ctx)
		e.rotationCancel = controllerCancel
		controller := &endpointRotationController{
			manager:      e.carriers,
			rotation:     *e.options.Rotation,
			machine:      machine,
			pollInterval: 5 * time.Second,
			fetch: func(ctx context.Context) (rotationState, error) {
				fetchCtx, fetchCancel := context.WithTimeout(ctx, connectWait)
				defer fetchCancel()
				state, err := fetchRotationState(
					fetchCtx,
					e.options.Rotation.StateURL,
					*e.options.Rotation,
					e.bootstrapDialContext,
				)
				if err == nil {
					e.setRotationState(state)
				}
				return state, err
			},
			create: func(_ context.Context, epoch uint64, logicalRoom, actualRoom string) error {
				return createCarrier(epoch, logicalRoom, actualRoom, false)
			},
			onError: func(err error) {
				e.logger.ErrorContext(controllerCtx, E.Cause(err, "OLCRTC endpoint rotation controller"))
			},
			onTransition: func(phase rotationPhase, epoch uint64, activeRoom, nextRoom string) {
				e.logger.InfoContext(controllerCtx, fmt.Sprintf(
					"OLCRTC endpoint rotation epoch=%d phase=%s active_room=%s next_room=%s",
					epoch, phase, activeRoom, nextRoom,
				))
			},
		}
		go controller.run(controllerCtx)
	}
	return nil
}

// ai-generated: report the first unavailable-room failure, then retain normal active-carrier recovery.
func runAutonomousInitialCarrier(
	ctx context.Context,
	slot *endpointCarrierSlot,
	run func(context.Context) error,
	manager *endpointCarrierManager,
	events chan<- endpointCarrierEvent,
	report func(error),
) {
	err := run(ctx)
	if ctx.Err() != nil {
		return
	}
	if !manager.slotReady(slot) {
		select {
		case events <- endpointCarrierEvent{slot: slot, failed: true}:
		default:
		}
		if report != nil {
			report(err)
		}
	}
	runEndpointCarrier(ctx, run, report)
}

// ai-generated: recreate only one failed endpoint carrier in bounded ten-attempt batches.
func runEndpointCarrier(ctx context.Context, run func(context.Context) error, report func(error)) {
	const retryDelay = 2 * time.Second
	for ctx.Err() == nil {
		err := runEndpointSupervisor(ctx, 10, retryDelay, run)
		if ctx.Err() != nil {
			return
		}
		if report != nil {
			report(err)
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// ai-generated: bound unavailable-room probing while retaining recovery after readiness.
func runAutonomousPreparedCarrier(
	ctx context.Context,
	slot *endpointCarrierSlot,
	run func(context.Context) error,
	manager *endpointCarrierManager,
	events chan<- endpointCarrierEvent,
	report func(error),
) {
	err := runEndpointSupervisor(ctx, 10, 2*time.Second, run)
	if ctx.Err() != nil {
		return
	}
	if !manager.slotReady(slot) {
		manager.discardPrepared(slot)
		select {
		case events <- endpointCarrierEvent{slot: slot, failed: true}:
		default:
		}
		if report != nil {
			report(err)
		}
		return
	}
	runEndpointCarrier(ctx, run, report)
}

func runEndpointSupervisor(ctx context.Context, maxAttempts int, retryDelay time.Duration, run func(context.Context) error) error {
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = run(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if lastErr == nil {
			lastErr = E.New("OLCRTC endpoint stopped without an error")
		}
		if attempt == maxAttempts {
			break
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return E.Cause(lastErr, "OLCRTC endpoint stopped after ", maxAttempts, " attempts")
}

func (e *Endpoint) bootstrapDialContext(ctx context.Context, network, address string) (net.Conn, error) {
	manager := service.FromContext[adapter.OutboundManager](e.ctx)
	bootstrap, loaded := manager.Outbound(e.options.BootstrapOutbound)
	if !loaded {
		return nil, E.New("OLCRTC bootstrap outbound not found: ", e.options.BootstrapOutbound)
	}
	return bootstrap.DialContext(ctx, network, M.ParseSocksaddr(address))
}

// ai-generated: issue collision-free session IDs scoped by rotation epoch and room.
func (e *Endpoint) authorizeSlotFor(slot *endpointCarrierSlot, epoch uint64, room string) tunnel.AuthFunc {
	return e.authorize(slot, epoch, room)
}

// ai-generated: retain the legacy authorization helper for focused unit tests.
func (e *Endpoint) authorizeFor(epoch uint64, room string) tunnel.AuthFunc {
	return e.authorize(nil, epoch, room)
}

// ai-generated: share session issuance while optionally enforcing carrier lifecycle.
func (e *Endpoint) authorize(slot *endpointCarrierSlot, epoch uint64, room string) tunnel.AuthFunc {
	return func(_ string, _ map[string]any) (string, error) {
		if slot != nil && !e.carriers.allowHandshake(slot) {
			return "", E.New("OLCRTC room is draining")
		}
		e.peersMu.Lock()
		defer e.peersMu.Unlock()
		maxClients := maxOrDefault(e.options.MaxClients, 3)
		if e.options.Rotation != nil {
			maxClients *= 2
		}
		if len(e.peers) >= maxClients {
			return "", E.New("OLCRTC client limit reached")
		}
		sessionID := uuid.Must(uuid.NewV4()).String()
		if epoch > 0 {
			sessionID = fmt.Sprintf("e%d-%s-%s", epoch, room, sessionID)
		}
		e.peers[sessionID] = struct{}{}
		return sessionID, nil
	}
}

// ai-generated: atomically retain the latest authoritative secret-free state.
func (e *Endpoint) setRotationState(state rotationState) {
	e.stateMu.Lock()
	if state.Epoch >= e.state.Epoch {
		e.state = state
	}
	e.stateMu.Unlock()
}

// ai-generated: expose a control-wire snapshot without room URLs or secrets.
func (e *Endpoint) controlRotationState() (tunnel.RotationState, bool) {
	e.stateMu.RLock()
	state := e.state
	e.stateMu.RUnlock()
	if state.Epoch == 0 {
		return tunnel.RotationState{}, false
	}
	return tunnel.RotationState{
		Version: int(state.Version), Epoch: state.Epoch, ActiveRoom: state.ActiveRoom, NextRoom: state.NextRoom,
		PrepareAt: state.PrepareAt, SwitchWindowStart: state.SwitchWindowStart,
		SwitchWindowEnd: state.SwitchWindowEnd, DrainDeadline: state.DrainDeadline, IssuedAt: state.IssuedAt,
	}, true
}

func (e *Endpoint) sessionClosed(sessionID, _ string) {
	e.peersMu.Lock()
	delete(e.peers, sessionID)
	e.peersMu.Unlock()
}

func (e *Endpoint) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	manager := service.FromContext[adapter.OutboundManager](e.ctx)
	detour, loaded := manager.Outbound(e.options.Outbound)
	if !loaded {
		return nil, E.New("OLCRTC endpoint outbound not found: ", e.options.Outbound)
	}
	return detour.DialContext(ctx, network, M.ParseSocksaddr(address))
}

func (e *Endpoint) Close() error {
	e.closeMu.Lock()
	defer e.closeMu.Unlock()
	if e.rotationCancel != nil {
		e.rotationCancel()
	}
	e.carriers.close()
	return nil
}

func (e *Endpoint) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, E.New("OLCRTC server endpoint is not a client dialer")
}

func (e *Endpoint) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, E.New("OLCRTC MVP does not support UDP")
}
