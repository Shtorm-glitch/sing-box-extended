package olcrtc

import (
	"encoding/hex"
	"net/url"
	"time"

	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json/badoption"
)

func validateOptions(options option.OLCRTCOptions, server bool) error {
	if options.Provider != "wbstream" {
		return E.New("OLCRTC MVP provider must be wbstream")
	}
	if options.Transport != "vp8channel" {
		return E.New("OLCRTC MVP transport must be vp8channel")
	}
	if options.Key == "" {
		return E.New("OLCRTC key is required")
	}
	if err := validateRotationOptions(options, server); err != nil {
		return err
	}
	key, err := hex.DecodeString(options.Key)
	if err != nil || len(key) != 32 {
		return E.New("OLCRTC key must contain 64 hexadecimal characters")
	}
	if options.BootstrapOutbound == "" {
		return E.New("OLCRTC bootstrap_outbound is required")
	}
	if server && options.Outbound == "" {
		return E.New("OLCRTC server outbound is required")
	}
	return nil
}

// ai-generated: validate legacy single-room or two-room rotation configuration.
func validateRotationOptions(options option.OLCRTCOptions, server bool) error {
	if options.Rotation == nil {
		if options.Room == "" {
			return E.New("OLCRTC room is required")
		}
		return nil
	}
	if options.Room != "" {
		return E.New("OLCRTC room and rotation cannot be configured together")
	}
	if options.Rotation.StateURL != "" {
		stateURL, err := url.ParseRequestURI(options.Rotation.StateURL)
		if err != nil || stateURL.Host == "" || (stateURL.Scheme != "http" && stateURL.Scheme != "https") {
			return E.New("OLCRTC server rotation state_url must be an absolute HTTP URL")
		}
	}
	if len(options.Rotation.Rooms) != 2 {
		return E.New("OLCRTC rotation requires exactly two rooms")
	}
	rooms := make(map[string]string, 2)
	for _, room := range options.Rotation.Rooms {
		if room.Name == "" || room.Room == "" {
			return E.New("OLCRTC rotation room name and room are required")
		}
		if _, loaded := rooms[room.Name]; loaded {
			return E.New("OLCRTC rotation room name is duplicated")
		}
		rooms[room.Name] = room.Room
	}
	configured := options.Rotation.Rooms
	if configured[0].Room == configured[1].Room {
		return E.New("OLCRTC rotation rooms must use different room URLs")
	}
	if server && options.Rotation.StateURL == "" {
		if err := validateAutonomousTiming(*options.Rotation); err != nil {
			return err
		}
	}
	return nil
}

// ai-generated: autonomous rotation defaults keep stale carriers short-lived while allowing graceful TCP closure.
func autonomousRotationTiming(rotation option.OLCRTCRotationOptions) (time.Duration, time.Duration, time.Duration, time.Duration, time.Duration, time.Duration) {
	graceMin, graceMax := durationRange(rotation.OwnerGraceMin, rotation.OwnerGraceMax, 5*time.Second, 5*time.Second)
	retryMin, retryMax := durationRange(rotation.RetryMin, rotation.RetryMax, 2*time.Minute, 7*time.Minute)
	drainMin, drainMax := durationRange(rotation.DrainMin, rotation.DrainMax, 2*time.Second, 30*time.Second)
	return graceMin, graceMax, retryMin, retryMax, drainMin, drainMax
}

// ai-generated: keep paired optional duration fields concise without global mutable defaults.
func durationRange(minimum, maximum badoption.Duration, defaultMinimum, defaultMaximum time.Duration) (time.Duration, time.Duration) {
	minValue := time.Duration(minimum)
	maxValue := time.Duration(maximum)
	if minValue == 0 {
		minValue = defaultMinimum
	}
	if maxValue == 0 {
		maxValue = defaultMaximum
	}
	return minValue, maxValue
}

// ai-generated: reject inverted or unreasonable autonomous timer ranges.
func validateAutonomousTiming(rotation option.OLCRTCRotationOptions) error {
	graceMin, graceMax, retryMin, retryMax, drainMin, drainMax := autonomousRotationTiming(rotation)
	for _, timerRange := range [][2]time.Duration{{graceMin, graceMax}, {retryMin, retryMax}, {drainMin, drainMax}} {
		if timerRange[0] < time.Second || timerRange[1] < timerRange[0] || timerRange[1] > 24*time.Hour {
			return E.New("OLCRTC autonomous rotation timer ranges are invalid")
		}
	}
	return nil
}

func maxOrDefault(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}
