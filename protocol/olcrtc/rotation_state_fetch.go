package olcrtc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
)

const rotationStateMaxBytes = 64 * 1024

// ai-generated: JSON representation of externally published rotation state.
type rotationStateWire struct {
	Version           uint64    `json:"version"`
	Epoch             uint64    `json:"epoch"`
	ActiveRoom        string    `json:"active_room"`
	NextRoom          string    `json:"next_room"`
	PrepareAt         time.Time `json:"prepare_at"`
	SwitchWindowStart time.Time `json:"switch_window_start"`
	SwitchWindowEnd   time.Time `json:"switch_window_end"`
	DrainDeadline     time.Time `json:"drain_deadline"`
	IssuedAt          time.Time `json:"issued_at"`
}

// ai-generated: parse and validate bounded external state without retaining its raw body.
func parseRotationState(data []byte, rotation option.OLCRTCRotationOptions) (rotationState, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var wire rotationStateWire
	if err := decoder.Decode(&wire); err != nil {
		return rotationState{}, E.Cause(err, "decode OLCRTC rotation state")
	}
	if err := ensureJSONEnd(decoder); err != nil {
		return rotationState{}, err
	}
	state := rotationState(wire)
	if err := state.validate(); err != nil {
		return rotationState{}, err
	}
	rooms := rotationRoomMap(rotation)
	if rooms[state.ActiveRoom] == "" || rooms[state.NextRoom] == "" {
		return rotationState{}, E.New("OLCRTC rotation state references an unknown room")
	}
	return state, nil
}

// ai-generated: reject trailing JSON values while allowing trailing whitespace.
func ensureJSONEnd(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return E.New("OLCRTC rotation state contains trailing JSON")
		}
		return E.Cause(err, "decode trailing OLCRTC rotation state")
	}
	return nil
}

// ai-generated: build a small logical-name to configured-room lookup.
func rotationRoomMap(rotation option.OLCRTCRotationOptions) map[string]string {
	rooms := make(map[string]string, len(rotation.Rooms))
	for _, room := range rotation.Rooms {
		rooms[room.Name] = room.Room
	}
	return rooms
}

// ai-generated: fetch rotation state only through the supplied bootstrap dialer.
func fetchRotationState(
	ctx context.Context,
	stateURL string,
	rotation option.OLCRTCRotationOptions,
	dialContext func(context.Context, string, string) (net.Conn, error),
) (rotationState, error) {
	transport := &http.Transport{DialContext: dialContext}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return E.New("OLCRTC rotation state redirects are not allowed")
		},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, stateURL, nil)
	if err != nil {
		return rotationState{}, E.Cause(err, "create OLCRTC rotation state request")
	}
	request.Header.Set("Accept", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return rotationState{}, E.Cause(err, "fetch OLCRTC rotation state")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return rotationState{}, E.New("fetch OLCRTC rotation state: unexpected HTTP status ", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, rotationStateMaxBytes+1))
	if err != nil {
		return rotationState{}, E.Cause(err, "read OLCRTC rotation state")
	}
	if len(data) > rotationStateMaxBytes {
		return rotationState{}, E.New("OLCRTC rotation state exceeds size limit")
	}
	return parseRotationState(data, rotation)
}
