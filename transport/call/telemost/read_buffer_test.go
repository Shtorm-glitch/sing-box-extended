package telemost

import (
	"testing"

	"github.com/sagernet/sing-box/transport/call/tunnel/rtc"
)

func TestTelemostBridgeReadBuffer(t *testing.T) {
	var reliable *rtc.MultiTrackKCPTunnel
	for _, tc := range []struct {
		input   int
		wantRaw int
		wantKCP int
	}{
		{0, 1114, 32768},
		{512, 512, 512},
		{32768, 1114, 32768},
	} {
		if got := telemostBridgeReadBuffer(nil, tc.input); got != tc.wantRaw {
			t.Fatalf("raw input %d: got %d want %d", tc.input, got, tc.wantRaw)
		}
		if got := telemostBridgeReadBuffer(reliable, tc.input); got != tc.wantKCP {
			t.Fatalf("KCP input %d: got %d want %d", tc.input, got, tc.wantKCP)
		}
	}
}
