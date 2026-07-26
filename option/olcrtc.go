package option

import "github.com/sagernet/sing/common/json/badoption"

type OLCRTCOptions struct {
	Mode              string             `json:"mode,omitempty"`
	Provider          string             `json:"provider"`
	Transport         string             `json:"transport"`
	Room              string             `json:"room"`
	Key               string             `json:"key"`
	DNS               string             `json:"dns,omitempty"`
	BootstrapOutbound string             `json:"bootstrap_outbound"`
	Outbound          string             `json:"outbound,omitempty"`
	ConnectWait       badoption.Duration `json:"connect_wait,omitempty"`
	MaxClients        int                `json:"max_clients,omitempty"`
	MaxStreams        int                `json:"max_streams,omitempty"`
	// ai-generated: optional two-room rotation configuration.
	Rotation *OLCRTCRotationOptions `json:"rotation,omitempty"`
}

// ai-generated: external state source and logical WB room mapping.
type OLCRTCRotationOptions struct {
	StateURL      string                      `json:"state_url,omitempty"`
	Rooms         []OLCRTCRotationRoomOptions `json:"rooms"`
	OwnerGraceMin badoption.Duration          `json:"owner_grace_min,omitempty"`
	OwnerGraceMax badoption.Duration          `json:"owner_grace_max,omitempty"`
	RetryMin      badoption.Duration          `json:"retry_min,omitempty"`
	RetryMax      badoption.Duration          `json:"retry_max,omitempty"`
	DrainMin      badoption.Duration          `json:"drain_min,omitempty"`
	DrainMax      badoption.Duration          `json:"drain_max,omitempty"`
}

// ai-generated: logical room name mapped to a configured WB URL or slug.
type OLCRTCRotationRoomOptions struct {
	Name string `json:"name"`
	Room string `json:"room"`
}
