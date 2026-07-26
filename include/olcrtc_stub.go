//go:build !with_olcrtc

package include

import (
	"context"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/endpoint"
	"github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
)

func registerOLCRTCOutbound(registry *outbound.Registry) {
	outbound.Register[option.OLCRTCOptions](registry, C.TypeOLCRTC, func(context.Context, adapter.Router, log.ContextLogger, string, option.OLCRTCOptions) (adapter.Outbound, error) {
		return nil, E.New("OLCRTC is not included in this build, rebuild with -tags with_olcrtc")
	})
}

func registerOLCRTCEndpoint(registry *endpoint.Registry) {
	endpoint.Register[option.OLCRTCOptions](registry, C.TypeOLCRTC, func(context.Context, adapter.Router, log.ContextLogger, string, option.OLCRTCOptions) (adapter.Endpoint, error) {
		return nil, E.New("OLCRTC is not included in this build, rebuild with -tags with_olcrtc")
	})
}
