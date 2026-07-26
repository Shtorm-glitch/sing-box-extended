package olcrtc

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// ai-generated: encode deterministic valid external rotation state JSON.
func validRotationStateJSON(t *testing.T) []byte {
	t.Helper()
	state := validRotationState()
	data, err := json.Marshal(rotationStateWire(state))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// ai-generated: verify strict parsing and configured logical room resolution.
func TestParseRotationState(t *testing.T) {
	t.Parallel()
	rotation := *validRotatingOptions().Rotation
	state, err := parseRotationState(validRotationStateJSON(t), rotation)
	if err != nil {
		t.Fatal(err)
	}
	if state.Epoch != 7 || state.ActiveRoom != "keny_new" || state.NextRoom != "interview" {
		t.Fatalf("state = %+v", state)
	}
	rooms := rotationRoomMap(rotation)
	if rooms[state.ActiveRoom] != "https://stream.wb.ru/room/keny" {
		t.Fatalf("active room URL = %q", rooms[state.ActiveRoom])
	}
}

// ai-generated: verify unknown fields, rooms, and protocol versions are rejected.
func TestParseRotationStateRejectsInvalidInput(t *testing.T) {
	t.Parallel()
	rotation := *validRotatingOptions().Rotation
	tests := []struct {
		name string
		data []byte
	}{
		{"unknown field", append(validRotationStateJSON(t)[:len(validRotationStateJSON(t))-1], []byte(`,"token":"secret"}`)...)},
		{"unknown room", []byte(strings.ReplaceAll(string(validRotationStateJSON(t)), "interview", "other"))},
		{"unsupported version", []byte(strings.Replace(string(validRotationStateJSON(t)), `"version":1`, `"version":2`, 1))},
		{"trailing JSON", append(validRotationStateJSON(t), []byte(` {}`)...)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := parseRotationState(test.data, rotation); err == nil {
				t.Fatal("parseRotationState() error = nil")
			}
		})
	}
}

// ai-generated: verify HTTP state retrieval uses the supplied bootstrap dialer.
func TestFetchRotationStateUsesBootstrapDialer(t *testing.T) {
	t.Parallel()
	data := validRotationStateJSON(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write(data)
	}))
	defer server.Close()

	var calls atomic.Int32
	dialer := &net.Dialer{}
	state, err := fetchRotationState(
		context.Background(),
		server.URL,
		*validRotatingOptions().Rotation,
		func(ctx context.Context, network, address string) (net.Conn, error) {
			calls.Add(1)
			return dialer.DialContext(ctx, network, address)
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() == 0 || state.Epoch != 7 {
		t.Fatalf("calls = %d, state = %+v", calls.Load(), state)
	}
}

// ai-generated: verify non-success and oversized responses are rejected.
func TestFetchRotationStateRejectsUnsafeResponses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{"status", http.StatusUnauthorized, "denied"},
		{"size", http.StatusOK, strings.Repeat("x", rotationStateMaxBytes+1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.WriteHeader(test.status)
				_, _ = writer.Write([]byte(test.body))
			}))
			defer server.Close()
			dialer := &net.Dialer{}
			_, err := fetchRotationState(
				context.Background(),
				server.URL,
				*validRotatingOptions().Rotation,
				dialer.DialContext,
			)
			if err == nil {
				t.Fatal("fetchRotationState() error = nil")
			}
		})
	}
}
