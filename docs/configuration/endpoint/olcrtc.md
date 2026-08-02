---
title: OLCRTC endpoint and outbound
---

# OLCRTC transport

This fork adds OLCRTC as a sing-box endpoint and outbound transport with autonomous two-room carrier rotation.

## Project relationship

The implementation is layered on existing open-source projects:

- [SagerNet/sing-box](https://github.com/SagerNet/sing-box) is the original upstream sing-box project.
- [shtorm-7/sing-box-extended](https://github.com/shtorm-7/sing-box-extended) is the extended sing-box fork used as the direct base.
- [Shtorm-glitch/sing-box-extended](https://github.com/Shtorm-glitch/sing-box-extended), branch `olcrtc-rotation`, contains this OLCRTC integration.
- [openlibrecommunity/olcrtc](https://github.com/openlibrecommunity/olcrtc) is the original OLCRTC project.
- [Shtorm-glitch/olcrtc](https://github.com/Shtorm-glitch/olcrtc), tag `v0.0.1-olcrtc.1`, provides the carrier and tunnel extensions used here.
- [Shtorm-glitch/server-sdk-go](https://github.com/Shtorm-glitch/server-sdk-go), tag `v2.16.4-olcrtc.1`, exposes the minimal LiveKit room state required by autonomous rotation.
- [Shtorm-glitch/proxy-box](https://github.com/Shtorm-glitch/proxy-box) packages this core for Android.

This project is not an official release of SagerNet, shtorm-7, openlibrecommunity, or LiveKit.

## Rotation behavior

Both sides receive an ordered room list in configuration. The owner does not send room status to sing-box. The server detects owner loss in the active room and starts preparing the next room after 5 seconds.

The next carrier is established before the old carrier is drained. Once the new carrier is ready, new registrations in the old room are rejected within 10 seconds. Existing TCP sessions stay on the old carrier until a randomized drain timeout between 2 and 30 seconds expires. Set `drain_min` and `drain_max` in `rotation` to override this range.

If the next room cannot be joined, the current room remains active for both existing and new connections. Retry delay is randomized between 2 and 7 minutes. Recovery state is maintained per carrier, and epoch plus room-session identifiers prevent stale events from changing current state.

On autonomous cold start, the server checks the ordered rooms sequentially. It starts with the first room and waits for `connect_wait`. If no owner appears, it prepares the second room. Owner presence in the first room cancels that probe. Once the second carrier becomes ready, the normal make-before-break transition and drain rules apply.

## Android routing note

Android configurations should reject ICMP as the first route rule. This is a temporary workaround for an upstream sing-tun ICMP echo proxy resource leak. The accepted profile does not enable IPv6 or `strict_route` on networks without IPv6.

Never commit room URLs, LiveKit tokens, server credentials, signing material, or complete user profiles.
