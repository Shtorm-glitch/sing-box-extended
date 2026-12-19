package common

import (
	"time"

	"github.com/pion/rtp"
)

// Each track owns its reorderer; the caller owns packet storage.
// Bound the window and discard late packets once a gap has expired.
const (
	rtpReorderWindow = 512
	rtpReorderWait   = 200 * time.Millisecond
)

type rtpPending struct {
	packet *rtp.Packet
	at     time.Time
}

type rtpReorderer struct {
	started  bool
	expected uint16
	pending  map[uint16]rtpPending
}

func newRTPReorderer() *rtpReorderer {
	return &rtpReorderer{pending: make(map[uint16]rtpPending)}
}

func (r *rtpReorderer) nearest() uint16 {
	best := uint16(0xffff)
	for seq := range r.pending {
		if d := seq - r.expected; d < best {
			best = d
		}
	}
	return r.expected + best
}

func (r *rtpReorderer) drain(out []*rtp.Packet) []*rtp.Packet {
	for {
		p, ok := r.pending[r.expected]
		if !ok {
			return out
		}
		delete(r.pending, r.expected)
		out = append(out, p.packet)
		r.expected++
	}
}

func (r *rtpReorderer) push(packet *rtp.Packet, now time.Time) []*rtp.Packet {
	seq := packet.SequenceNumber
	if !r.started {
		r.started = true
		r.expected = seq
	}
	d := seq - r.expected
	if d >= 0x8000 {
		return nil
	}
	var out []*rtp.Packet
	if d >= rtpReorderWindow {
		for len(r.pending) > 0 {
			r.expected = r.nearest()
			out = r.drain(out)
		}
		r.expected = seq
	}
	if _, ok := r.pending[seq]; !ok {
		r.pending[seq] = rtpPending{packet, now}
	}
	out = r.drain(out)
	for len(r.pending) > 0 {
		oldest := now
		for _, p := range r.pending {
			if p.at.Before(oldest) {
				oldest = p.at
			}
		}
		if now.Sub(oldest) < rtpReorderWait {
			break
		}
		r.expected = r.nearest()
		out = r.drain(out)
	}
	return out
}
