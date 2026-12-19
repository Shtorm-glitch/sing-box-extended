package telemost

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/transport/call/common"
	"github.com/sagernet/sing-box/transport/call/tunnel"
	"github.com/sagernet/sing-box/transport/call/tunnel/rtc"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"

	"github.com/kulikov0/headless-client/webrtc"
	"github.com/pion/rtp"
)

const (
	sharingRTPMTU                   = 1000
	sharingVP8PT                    = 96
	sharingClockRate                = 90000
	sharingTransportSeqExtID        = 1
	sharingVP8HeaderDefaultSize     = 1
	sharingVP8MetaReserve           = 1
	sharingVP8Extended              = 0x80
	sharingVP8StartOfPartition      = 0x10
	sharingVP8ExtensionFields       = 0xE0
	sharingVP8LongPictureID         = 0x80
	sharingVP8PictureIDMask         = 0x7FFF
	sharingVP8BaseTemporalLayer     = 0
	sharingVP8ShortPictureIDReserve = 2
	sharingVP8LongPictureIDReserve  = 3
	sharingVP8PictureIDLimit        = 0x80
)

type SFURelay struct {
	dialer       N.Dialer
	dnsRouter    adapter.DNSRouter
	pubPC        *webrtc.PeerConnection
	subPC        *webrtc.PeerConnection
	pubRemoteSet bool
	subRemoteSet bool
	pubPending   []webrtc.ICECandidateInit
	subPending   []webrtc.ICECandidateInit
	mu           sync.Mutex
	logger       logger.ContextLogger

	sampleTrack   *webrtc.TrackLocalStaticSample
	tun           *rtc.VP8DataTunnel
	mt            *rtc.MultiTrackTunnel
	delivered     tunnel.DataTunnel
	obf           *tunnel.TunnelObfuscator
	OnConnected   func(tunnel.DataTunnel)
	OnPubReady    func()
	OnPeerRestart func()
	OnPubICE      func(*webrtc.ICECandidate)
	OnSubICE      func(*webrtc.ICECandidate)

	sharingDC *webrtc.DataChannel

	readBufSize int
	tunFired    bool
}

type sharingDCSink struct {
	dc            *webrtc.DataChannel
	mu            sync.Mutex
	ssrc          uint32
	sequence      uint16
	baseTimestamp uint32
	pictureID     uint16
	tl0PicIdx     uint8
	startedAt     time.Time
}

func (r *SFURelay) SetObfuscator(o *tunnel.TunnelObfuscator) { r.obf = o }

func NewSFURelay(logger logger.ContextLogger) *SFURelay {
	return &SFURelay{logger: logger}
}

func newSharingDCSink(dc *webrtc.DataChannel) *sharingDCSink {
	return &sharingDCSink{
		dc:            dc,
		ssrc:          rand.Uint32(),
		sequence:      uint16(rand.Uint32()),
		baseTimestamp: rand.Uint32(),
	}
}

func (s *sharingDCSink) sendFrame(frame []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.startedAt.IsZero() {
		s.startedAt = now
	}
	timestamp := s.baseTimestamp + uint32(uint64(now.Sub(s.startedAt).Seconds()*sharingClockRate))
	payloads := s.vp8Payloads(frame)
	for i, payload := range payloads {
		packet := rtp.Packet{
			Header: rtp.Header{
				Version:        2,
				Marker:         i == len(payloads)-1,
				PayloadType:    sharingVP8PT,
				SequenceNumber: s.sequence,
				Timestamp:      timestamp,
				SSRC:           s.ssrc,
			},
			Payload: payload,
		}
		if err := packet.Header.SetExtension(sharingTransportSeqExtID, []byte{byte(s.sequence >> 8), byte(s.sequence)}); err != nil {
			return err
		}
		s.sequence++
		raw, err := packet.Marshal()
		if err != nil {
			return err
		}
		if err := s.dc.Send(raw); err != nil {
			return err
		}
	}
	s.pictureID = (s.pictureID + 1) & sharingVP8PictureIDMask
	s.tl0PicIdx++
	return nil
}

func (s *sharingDCSink) vp8Payloads(frame []byte) [][]byte {
	pictureID := []byte{byte(s.pictureID)}
	pictureIDReserve := sharingVP8ShortPictureIDReserve
	if s.pictureID >= sharingVP8PictureIDLimit {
		pictureID = []byte{byte(s.pictureID>>8) | sharingVP8LongPictureID, byte(s.pictureID)}
		pictureIDReserve = sharingVP8LongPictureIDReserve
	}
	chunkSize := sharingRTPMTU - 20 - (sharingVP8HeaderDefaultSize + pictureIDReserve + sharingVP8MetaReserve + 1)
	var payloads [][]byte
	for offset := 0; offset < len(frame); offset += chunkSize {
		chunk := frame[offset:min(offset+chunkSize, len(frame))]
		first := byte(sharingVP8Extended)
		if offset == 0 {
			first |= sharingVP8StartOfPartition
		}
		payload := append([]byte{first, sharingVP8ExtensionFields}, pictureID...)
		payload = append(payload, s.tl0PicIdx, sharingVP8BaseTemporalLayer)
		payload = append(payload, chunk...)
		payloads = append(payloads, payload)
	}
	return payloads
}

func (r *SFURelay) AddSharingDataChannel() error {
	if r.pubPC == nil {
		return fmt.Errorf("pub PC nil")
	}
	unordered := false
	dc, err := r.pubPC.CreateDataChannel("sharing", &webrtc.DataChannelInit{Ordered: &unordered})
	if err != nil {
		return err
	}
	r.sharingDC = dc
	sink := newSharingDCSink(dc)
	keyframe := func() []byte {
		return r.obf.EncodeKeepalive(0)
	}
	dc.OnOpen(func() {
		r.logger.Debug("[ss] creator 'sharing' DC open, registering screenshare sub-tunnel")
		sink.sendFrame(keyframe())
		sub := rtc.NewVP8DataTunnel(nil, r.obf, r.logger)
		sub.WriteFrame = sink.sendFrame
		if r.mt == nil {
			return
		}
		r.mt.AddSubTunnel(sub)
		r.logger.Debug(fmt.Sprintf("[ss] screenshare sub-tunnel live, tracks=%d", r.mt.SubTunnelCount()))
	})
	dc.OnClose(func() { r.logger.Debug("[ss] creator 'sharing' DC closed") })
	dc.OnError(func(e error) { r.logger.Warn(fmt.Sprintf("[ss] creator 'sharing' DC error: %v", e)) })
	dc.OnMessage(func(m webrtc.DataChannelMessage) {
		if len(m.Data) >= 2 && m.Data[0]&0xC0 == 0x80 && m.Data[1] >= 200 && m.Data[1] <= 206 {
			if m.Data[1] == 206 {
				sink.sendFrame(keyframe())
			}
		}
	})
	return nil
}

func (r *SFURelay) RemoveSharingDataChannel() {
	if r.mt != nil {
		r.mt.RemoveLastSubTunnel()
	}
	if r.sharingDC != nil {
		r.sharingDC.Close()
		r.sharingDC = nil
	}
}

func (r *SFURelay) Init(iceServers []webrtc.ICEServer) error {
	config := webrtc.Configuration{ICEServers: iceServers}
	keyframeRequests := NewKeyframeRequestInterceptor()
	pubPC, err := NewPeerConnection(config, r.dialer, r.dnsRouter, keyframeRequests)
	if err != nil {
		return err
	}
	r.pubPC = pubPC
	sampleTrack, _ := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8},
	)
	r.sampleTrack = sampleTrack
	audioTrack, _ := webrtc.NewTrackLocalStaticRTP(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus},
	)
	pubPC.AddTransceiverFromTrack(audioTrack, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if videoTrx, err := pubPC.AddTransceiverFromTrack(r.sampleTrack, webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly}); err == nil {
		go rtc.DrainSenderRTCP(videoTrx.Sender())
	}
	pubPC.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil || r.OnPubICE == nil {
			return
		}
		r.OnPubICE(cand)
	})
	pubPC.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		r.logger.Debug(fmt.Sprintf("[pub] connection state: %s", state.String()))
		if state == webrtc.PeerConnectionStateConnected {
			if r.tun == nil {
				r.logger.Debug("[relay] starting VP8 publish tunnel on pub PC connected")
				r.tun = rtc.NewVP8DataTunnel(r.sampleTrack, r.obf, r.logger)
				keyframeRequests.SetHandler(r.tun.RequestKeyframe)
				r.tun.RequestKeyframe()
				r.tun.Start(0, 0)
				r.tunFired = false
				r.mt = rtc.NewMultiTrackTunnel([]*rtc.VP8DataTunnel{r.tun})
				r.mt.SetOnData(func(payload []byte) { r.activate(r.mt, payload) })
			}
			if r.OnPubReady != nil {
				r.OnPubReady()
			}
		}
	})
	subPC, err := NewPeerConnection(config, r.dialer, r.dnsRouter)
	if err != nil {
		pubPC.Close()
		return err
	}
	r.subPC = subPC
	subPC.OnICECandidate(func(cand *webrtc.ICECandidate) {
		if cand == nil || r.OnSubICE == nil {
			return
		}
		r.OnSubICE(cand)
	})
	subPC.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		r.logger.Debug(fmt.Sprintf("[sub] connection state: %s", state.String()))
	})
	subPC.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		r.logger.Debug(fmt.Sprintf("[sub] remote track: %s", track.Codec().MimeType))
		go r.readTrack(track)
	})
	r.logger.Debug(fmt.Sprintf("[relay] pub+sub PCs created (%d ICE servers)", len(iceServers)))
	return nil
}

func (r *SFURelay) activate(mt *rtc.MultiTrackTunnel, payload []byte) {
	r.mu.Lock()
	if r.tunFired {
		r.mu.Unlock()
		return
	}
	r.tunFired = true
	r.mu.Unlock()

	var delivered tunnel.DataTunnel = mt
	useKCP := false
	if !tunnel.LooksLikeRelayFrame(payload) {
		delivered = rtc.NewMultiTrackKCPTunnel(mt, r.logger)
		useKCP = true
		r.logger.Debug("[relay] per-track kcp reliability active over video tunnel")
	}
	r.logger.Debug(fmt.Sprintf("[relay] auto-detected active tunnel: %T", delivered))
	r.mu.Lock()
	r.delivered = delivered
	r.mu.Unlock()
	if r.OnConnected != nil {
		r.OnConnected(delivered)
	}
	if useKCP {
		if kcptun, ok := delivered.(*rtc.MultiTrackKCPTunnel); ok {
			kcptun.InjectSegment(payload)
		}
	} else {
		mt.DeliverData(payload)
	}
}

func (r *SFURelay) resetForNewPeer() {
	r.mu.Lock()
	r.tunFired = false
	mt := r.mt
	old := r.delivered
	r.delivered = nil
	r.mu.Unlock()
	if kcp, ok := old.(*rtc.MultiTrackKCPTunnel); ok {
		kcp.StopLayer()
	}
	if mt != nil {
		mt.SetOnData(func(payload []byte) { r.activate(mt, payload) })
	}
}

func (r *SFURelay) CreatePubOffer() (webrtc.SessionDescription, error) {
	offer, err := r.pubPC.CreateOffer(nil)
	if err != nil {
		return offer, err
	}
	if err := r.pubPC.SetLocalDescription(offer); err != nil {
		return offer, err
	}
	offer.SDP = MungeSDPAddVideoContent(offer.SDP)
	return offer, nil
}

func (r *SFURelay) SetPubAnswer(sdp string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.pubPC.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer, SDP: sdp,
	})
	if err != nil {
		return err
	}
	r.pubRemoteSet = true
	for _, cand := range r.pubPending {
		r.pubPC.AddICECandidate(cand)
	}
	r.pubPending = nil
	return nil
}

func (r *SFURelay) SetSubOffer(sdp string) (webrtc.SessionDescription, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.subPC.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer, SDP: sdp,
	})
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	r.subRemoteSet = true
	for _, cand := range r.subPending {
		r.subPC.AddICECandidate(cand)
	}
	r.subPending = nil
	answer, err := r.subPC.CreateAnswer(nil)
	if err != nil {
		return answer, err
	}
	r.subPC.SetLocalDescription(answer)
	return answer, nil
}

func (r *SFURelay) AddPubICECandidate(cand webrtc.ICECandidateInit) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.pubRemoteSet {
		r.pubPending = append(r.pubPending, cand)
		return
	}
	r.pubPC.AddICECandidate(cand)
}

func (r *SFURelay) AddSubICECandidate(cand webrtc.ICECandidateInit) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.subRemoteSet {
		r.subPending = append(r.subPending, cand)
		return
	}
	r.subPC.AddICECandidate(cand)
}

func (r *SFURelay) CreatePubRenegotiate() (webrtc.SessionDescription, error) {
	offer, err := r.pubPC.CreateOffer(&webrtc.OfferOptions{ICERestart: false})
	if err != nil {
		return offer, err
	}
	err = r.pubPC.SetLocalDescription(offer)
	if err != nil {
		return offer, err
	}
	offer.SDP = MungeSDPAddVideoContent(offer.SDP)
	r.mu.Lock()
	r.pubRemoteSet = false
	r.pubPending = nil
	r.mu.Unlock()
	return offer, nil
}

func (r *SFURelay) Close() {
	if r.tun != nil {
		r.tun.Stop()
		r.tun = nil
	}
	if r.pubPC != nil {
		r.pubPC.Close()
		r.pubPC = nil
	}
	if r.subPC != nil {
		r.subPC.Close()
		r.subPC = nil
	}
}

func (r *SFURelay) readTrack(track *webrtc.TrackRemote) {
	common.ReadOrderedTrackWithBuffer(track, func(frame []byte) {
		res := r.obf.Decode(frame)
		if !res.HasFrame || res.SelfEcho {
			return
		}
		if res.PeerRestart {
			r.logger.Info(fmt.Sprintf("[video] peer restart detected, new epoch=0x%08x", res.PeerEpoch))
			r.resetForNewPeer()
			if r.OnPeerRestart != nil {
				r.OnPeerRestart()
			}
		}
		if res.Keepalive || len(res.Payload) == 0 {
			return
		}
		if r.tun != nil && r.tun.OnData != nil {
			r.tun.OnData(res.Payload)
		}
	}, r.logger, "telemost-creator", r.readBufSize)
}
