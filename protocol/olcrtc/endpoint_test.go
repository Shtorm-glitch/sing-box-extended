package olcrtc

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunEndpointSupervisorStopsAfterAttemptLimit(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("stopped")
	attempts := 0
	err := runEndpointSupervisor(context.Background(), 10, 0, func(context.Context) error {
		attempts++
		return sentinel
	})
	if attempts != 10 {
		t.Fatalf("attempts = %d, want 10", attempts)
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("error = %v, want wrapped sentinel", err)
	}
}

func TestRunEndpointSupervisorStopsOnCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	err := runEndpointSupervisor(ctx, 10, 0, func(context.Context) error {
		attempts++
		cancel()
		return errors.New("stopped")
	})
	if err != nil {
		t.Fatalf("error = %v, want nil", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

// ai-generated: verify the first unavailable active room is reported before background recovery.
func TestRunAutonomousInitialCarrierReportsFirstFailure(t *testing.T) {
	t.Parallel()
	manager := newEndpointCarrierManager()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slot, err := manager.installInitial(1, "first", cancel)
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan endpointCarrierEvent, 1)
	var calls atomic.Int32
	go runAutonomousInitialCarrier(ctx, slot, func(runCtx context.Context) error {
		if calls.Add(1) == 1 {
			return errors.New("unavailable")
		}
		<-runCtx.Done()
		return runCtx.Err()
	}, manager, events, nil)
	select {
	case event := <-events:
		if event.slot != slot || !event.failed {
			t.Fatalf("unexpected event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("initial carrier failure was not reported")
	}
}

func TestEndpointParticipantNameIsStable(t *testing.T) {
	t.Parallel()

	endpoint, err := NewEndpoint(context.Background(), nil, nil, "test", validOptions())
	if err != nil {
		t.Fatal(err)
	}
	name := endpoint.(*Endpoint).participantName
	if !strings.HasPrefix(name, "sing-box-") {
		t.Fatalf("participant name = %q", name)
	}
	if endpoint.(*Endpoint).participantName != name {
		t.Fatal("participant name changed during endpoint lifetime")
	}
}

// ai-generated: verify rotation session IDs include epoch and logical room without URLs.
func TestEndpointRotationSessionID(t *testing.T) {
	t.Parallel()
	options := validRotatingOptions()
	endpoint, err := NewEndpoint(context.Background(), nil, nil, "test", options)
	if err != nil {
		t.Fatal(err)
	}
	instance := endpoint.(*Endpoint)
	sessionID, err := instance.authorizeFor(9, "interview")("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sessionID, "e9-interview-") {
		t.Fatalf("session ID = %q", sessionID)
	}
	if strings.Contains(sessionID, "stream.wb.ru") || strings.Contains(sessionID, "interview_slug") {
		t.Fatalf("session ID contains configured room: %q", sessionID)
	}
	instance.sessionClosed(sessionID, "")
	if len(instance.peers) != 0 {
		t.Fatalf("remaining peers = %d", len(instance.peers))
	}
}
