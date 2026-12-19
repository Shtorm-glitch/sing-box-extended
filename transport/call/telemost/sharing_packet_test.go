package telemost

import (
	"bytes"
	"testing"

	"github.com/pion/rtp/codecs"
)

func TestSharingVP8Payloads(t *testing.T) {
	frame := bytes.Repeat([]byte{0x42}, 4096)
	for _, id := range []uint16{0, 127, 128, 32767} {
		s := &sharingDCSink{pictureID: id, tl0PicIdx: 23}
		var got []byte
		for i, payload := range s.vp8Payloads(frame) {
			if len(payload)+20 > sharingRTPMTU {
				t.Fatal("RTP packet budget exceeded")
			}
			var descriptor codecs.VP8Packet
			part, err := descriptor.Unmarshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			if (descriptor.S == 1) != (i == 0) || descriptor.PictureID != id {
				t.Fatalf("invalid descriptor for picture %d", id)
			}
			got = append(got, part...)
		}
		if !bytes.Equal(got, frame) {
			t.Fatal("frame did not round trip")
		}
	}
}
