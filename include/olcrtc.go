//go:build with_olcrtc

package include

import (
	"github.com/sagernet/sing-box/adapter/endpoint"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/protocol/olcrtc"
)

func registerOLCRTCOutbound(registry *outbound.Registry) {
	olcrtc.RegisterOutbound(registry)
}

func registerOLCRTCEndpoint(registry *endpoint.Registry) {
	olcrtc.RegisterEndpoint(registry)
}
