package common

import (
	"testing"
	"time"

	"github.com/pion/rtp"
)

func TestRTPReorder(t *testing.T) {
	r := newRTPReorderer()
	now := time.Now()
	push := func(seq uint16, at time.Time, want ...uint16) {
		t.Helper()
		got := r.push(&rtp.Packet{Header: rtp.Header{SequenceNumber: seq}}, at)
		if len(got) != len(want) {
			t.Fatalf("seq %d: got %d packets, want %d", seq, len(got), len(want))
		}
		for i, p := range got {
			if p.SequenceNumber != want[i] {
				t.Fatalf("seq %d: got %d, want %d", seq, p.SequenceNumber, want[i])
			}
		}
	}
	push(65534, now, 65534)
	push(0, now)
	push(0, now)
	push(65535, now, 65535, 0)
	push(65535, now)
	push(2, now)
	push(3, now.Add(rtpReorderWait), 2, 3)
	push(1, now.Add(rtpReorderWait))
	push(900, now, 900)
	if len(r.pending) != 0 {
		t.Fatal("pending not drained")
	}
}
