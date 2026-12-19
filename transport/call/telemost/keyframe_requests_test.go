package telemost

import (
	"testing"

	"github.com/pion/rtcp"
)

func TestKeyframeRequests(t *testing.T) {
	if requestsKeyframe([]rtcp.Packet{&rtcp.ReceiverReport{}}) {
		t.Fatal("receiver report must not request a keyframe")
	}
	for _, packet := range []rtcp.Packet{&rtcp.PictureLossIndication{}, &rtcp.FullIntraRequest{}} {
		if !requestsKeyframe([]rtcp.Packet{packet}) {
			t.Fatalf("missed feedback %T", packet)
		}
	}
	requests := NewKeyframeRequestInterceptor()
	requests.RequestKeyframe()
	count := 0
	requests.SetHandler(func() { count++ })
	requests.RequestKeyframe()
	requests.SetHandler(nil)
	requests.RequestKeyframe()
	if count != 1 {
		t.Fatalf("handler called %d times", count)
	}
}
