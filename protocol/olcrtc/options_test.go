package olcrtc

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-box/option"
)

func validOptions() option.OLCRTCOptions {
	return option.OLCRTCOptions{
		Provider:          "wbstream",
		Transport:         "vp8channel",
		Room:              "test-room",
		Key:               strings.Repeat("a", 64),
		BootstrapOutbound: "direct",
		Outbound:          "direct",
	}
}

// ai-generated: lock the agreed autonomous defaults, including randomized 12-17 minute draining.
func TestAutonomousRotationTimingDefaults(t *testing.T) {
	t.Parallel()
	rotation := *validRotatingOptions().Rotation
	rotation.StateURL = ""
	graceMin, graceMax, retryMin, retryMax, drainMin, drainMax := autonomousRotationTiming(rotation)
	if graceMin != 5*time.Second || graceMax != 5*time.Second ||
		retryMin != 2*time.Minute || retryMax != 7*time.Minute ||
		drainMin != 12*time.Minute || drainMax != 17*time.Minute {
		t.Fatalf("unexpected defaults: %s %s %s %s %s %s", graceMin, graceMax, retryMin, retryMax, drainMin, drainMax)
	}
}

// ai-generated: create valid two-room rotation options for unit tests.
func validRotatingOptions() option.OLCRTCOptions {
	options := validOptions()
	options.Room = ""
	options.Rotation = &option.OLCRTCRotationOptions{
		StateURL: "https://rotation.example/state.json",
		Rooms: []option.OLCRTCRotationRoomOptions{
			{Name: "keny_new", Room: "https://stream.wb.ru/room/keny"},
			{Name: "interview", Room: "interview_slug"},
		},
	}
	return options
}

func TestValidateOptions(t *testing.T) {
	t.Parallel()
	if err := validateOptions(validOptions(), false); err != nil {
		t.Fatalf("validateOptions(client) error = %v", err)
	}
	if err := validateOptions(validOptions(), true); err != nil {
		t.Fatalf("validateOptions(server) error = %v", err)
	}
}

func TestValidateOptionsRejectsUnsupportedModes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*option.OLCRTCOptions)
	}{
		{"provider", func(o *option.OLCRTCOptions) { o.Provider = "jitsi" }},
		{"transport", func(o *option.OLCRTCOptions) { o.Transport = "datachannel" }},
		{"bootstrap", func(o *option.OLCRTCOptions) { o.BootstrapOutbound = "" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			options := validOptions()
			test.mutate(&options)
			if err := validateOptions(options, false); err == nil {
				t.Fatal("validateOptions() error = nil")
			}
		})
	}
}

func TestValidateServerRequiresOutbound(t *testing.T) {
	t.Parallel()
	options := validOptions()
	options.Outbound = ""
	if err := validateOptions(options, true); err == nil {
		t.Fatal("validateOptions(server without outbound) error = nil")
	}
}

// ai-generated: verify legacy JSON remains valid and rotation stays optional.
func TestOLCRTCOptionsLegacyJSONCompatibility(t *testing.T) {
	t.Parallel()
	raw := []byte(`{
		"provider":"wbstream",
		"transport":"vp8channel",
		"room":"legacy-room",
		"key":"` + strings.Repeat("a", 64) + `",
		"bootstrap_outbound":"direct"
	}`)
	var options option.OLCRTCOptions
	if err := json.Unmarshal(raw, &options); err != nil {
		t.Fatal(err)
	}
	if options.Rotation != nil || options.Room != "legacy-room" {
		t.Fatalf("legacy options = %+v", options)
	}
	if err := validateOptions(options, false); err != nil {
		t.Fatalf("legacy validation error = %v", err)
	}
}

// ai-generated: verify two-room rotation JSON parsing and validation.
func TestOLCRTCOptionsRotationJSON(t *testing.T) {
	t.Parallel()
	options := validRotatingOptions()
	raw, err := json.Marshal(options)
	if err != nil {
		t.Fatal(err)
	}
	var decoded option.OLCRTCOptions
	if err = json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if err = validateOptions(decoded, false); err != nil {
		t.Fatalf("rotation validation error = %v", err)
	}
	if decoded.Rotation == nil || len(decoded.Rotation.Rooms) != 2 {
		t.Fatalf("decoded rotation = %+v", decoded.Rotation)
	}
}

// ai-generated: an empty state URL selects autonomous server rotation and remains valid for clients.
func TestRotationStateURLSelectsAutonomousMode(t *testing.T) {
	t.Parallel()
	options := validRotatingOptions()
	options.Rotation.StateURL = ""
	if err := validateOptions(options, false); err != nil {
		t.Fatalf("client rotation without state_url error = %v", err)
	}
	if err := validateOptions(options, true); err != nil {
		t.Fatalf("autonomous server rotation error = %v", err)
	}
}

// ai-generated: verify invalid and ambiguous rotation configurations are rejected.
func TestValidateRotationOptionsRejectsInvalidConfigurations(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*option.OLCRTCOptions)
	}{
		{"legacy and rotation", func(options *option.OLCRTCOptions) { options.Room = "legacy" }},
		{"state URL", func(options *option.OLCRTCOptions) { options.Rotation.StateURL = "/state" }},
		{"room count", func(options *option.OLCRTCOptions) { options.Rotation.Rooms = options.Rotation.Rooms[:1] }},
		{"duplicate logical name", func(options *option.OLCRTCOptions) {
			options.Rotation.Rooms[1].Name = options.Rotation.Rooms[0].Name
		}},
		{"duplicate URL", func(options *option.OLCRTCOptions) {
			options.Rotation.Rooms[1].Room = options.Rotation.Rooms[0].Room
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			options := validRotatingOptions()
			test.mutate(&options)
			if err := validateOptions(options, false); err == nil {
				t.Fatal("validateOptions() error = nil")
			}
		})
	}
}
