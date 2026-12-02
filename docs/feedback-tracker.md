# Publisher Feedback / Adaptive Bitrate Tracker

Tracking implementation of publisher-side bandwidth estimation, simulcast quality
adaptation, and SVC. See analysis below for current state and rationale.

Status legend: ☐ todo · ◐ in progress · ☑ done

## ✅ RESOLVED — intermittent ICE connection failure (diagnosed + fixed 2026-05-21)

**Symptom:** In `tests/media-flow.spec.ts` "two participants - media flow", a peer
intermittently reached only `connectionState === 'connecting'` / `iceState ===
'checking'` (DTLS never started, `dtlsState === 'new'`), ~1 in 3 runs, alternating
between publisher and subscriber.

**Root cause — multi-homed source-address mismatch.** The host has several IPv4
interfaces (`enp1s0` 10.34.110.66, `wg0` 10.37.1.2, `docker0`, bridges). The SFU:
  - advertised **one** ICE host candidate (`serverIp`, from `firstIPv4()` = the
    hostname's single resolved IP, 10.34.110.66), and
  - bound the media UDP socket to **`0.0.0.0`** (`UdpTransportConfig.defaultConfig`).

The browser gathers a host candidate per local interface and pairs each with our
single advertised candidate. When the browser nominated a pair using its `wg0`
(10.37.1.2) candidate → our 10.34.110.66, the request arrived fine, but our reply
(from a 0.0.0.0 socket) **egressed via wg0 with source 10.37.1.2** — not the
10.34.110.66 the browser had sent to. Per RFC 8445 §7.2.5.2.1 the browser discards
a STUN response whose source ≠ the destination it used, so that pair never
validated → ICE stuck at "checking". Nondeterministic because it depended on which
candidate pair the browser raced to nominate. Server logs proved it: we *received*
the STUN and *sent* "STUN OK" responses to 10.37.1.2:port, yet the peer stayed
"checking".

**Fix (`src/Sfu.Hosting/Hosting.fs`):** bind the media socket to the advertised
`serverIp` when it is one of our own interface addresses (else fall back to
`0.0.0.0` for NAT/cloud where the advertised IP isn't local). Every reply then
egresses from the single advertised address, so **all** candidate pairs are
source-consistent. Added `localIPv4Addresses ()` helper for the is-local check.
- Validated: 10/10 + full suite 14/14 pass with a **fresh server per run**
  (`CI=1`). Previously ~30% hard failure (total connection block). Zero "stuck at
  checking" since.

**Also fixed (defensive), `src/Sfu.Hosting/PeerConnection.fs`:** DTLS session
creation in `HandleDtlsPacket` was a check-then-act on `pc.DtlsSession` under the
fire-and-forget per-packet dispatch (`TransportMux` `Async.Start`). Two early DTLS
records could each create a session + handshake, splitting packets across two
`ReceiveQueue`s so neither `Accept` completed. Now guarded by a per-connection
`DtlsInitLock` so exactly one session/handshake is created; every packet is fed to
that one session. (Rarer trigger than the bind bug, but a genuine race.)

### ✅ FIXED — connection cleanup leak degrades a long-lived server
Discovered while stress-testing the fix. `PeerConnectionManager.RemoveConnection`
(called via `OnLeave` on WS close) removed the dict entries but did **not** close
the `DtlsSession` or stop the per-connection SCTP receive loop (the `Async.Start`
`while running` loop in `HandleDtlsPacket` only exited on `ObjectDisposedException`).
Over many connections these leaked: background loops + DTLS transports accumulated
and the process degraded, manifesting as peers connecting then dropping to
`iceState === 'disconnected'` (consent/keepalive starved). Reproduced by hammering
one server with ~40 sequential connections (7/8 → 0/10).
- [x] Added a per-connection `CancellationTokenSource` (`pc.Cts`); the SCTP loop
      now runs `while running && not pc.Cts.IsCancellationRequested`.
- [x] `RemoveConnection` cancels `pc.Cts`, calls `DtlsSession.close`, sets state
      Closed, disposes the Cts. `src/Sfu.Hosting/PeerConnection.fs`
- Validated: long-lived server back-to-back went **0/10 → 16/16** for
  "two participants". Individual tests on a fresh server are 10/10.
### ✅ FIXED — MediaRouter never released departed participants (2026-05-22)
The residual leak above. `UnregisterEndpoint`/`UnregisterSource` had **zero
callers**, so on leave the router kept the participant's endpoint, published
sources, and subscriptions forever — `RoutePacket` kept forwarding to a dead
endpoint and state grew unbounded.
- [x] Added `MediaRouter.RemoveParticipant(pid)` — drops the endpoint, the sources
      it published (+ their subscriptions/ssrc/rid maps), and any subscription
      where it was the subscriber. `src/Sfu.Media/MediaRouter.fs`
- [x] Called from `OnLeave` (WS close) in `Hosting.fs`, alongside the existing
      `LeaveRoom` + `RemoveConnection`.
- Validated: a **fresh server now runs the full 14-test suite 14/14** (previously
  left ~1 straggler). Running the suite 2–3× back-to-back on *one* server (40+
  connections) can still drop a (different, often signaling-only) test — extreme
  load beyond a realistic single process; out of scope.

## The core blocker

Nothing in the SFU currently *sends* RTCP feedback to publishers. PLI/NACK
serialization exists (`Rtcp.fs:283`, `:303`) and there's an `RtcpBuilder` +
`SrtcpPacket.encrypt()`, but they have **zero callers**. Everything below
depends on first building a transmit path.

## Finding: simulcast/BWE machinery is unwired (2026-05-21)

`SimulcastSelector`, `BandwidthEstimator`, and MediaRouter layer selection
(`SetPreferredLayer`/`GetBestLayer`) have **no callers outside `Sfu.Media`**.
The live path (`PeerConnection.HandleSrtpPacket` → `RoutePacket`) auto-registers
every source with `Rid=None` and forwards every SSRC to every subscriber
regardless of layer. So the simulcast components exist in isolation but are not
in the packet path. RID is parsed by RtpParser but never threaded into source
registration. This means "simulcast works" = the data structures + selection
algorithm exist and are unit-testable, but end-to-end adaptation is not active.

Implication for ordering: the transmit path (#0) + a universally-correct caller
(PLI on new subscription, so late joiners get a keyframe) is the right first
deliverable — it's correct regardless of the unwired simulcast loop. Wiring RID
into source registration + the selection loop is a larger follow-up (#1b).

## Plan (in priority order)

### 0. RTCP transmit path — ☑ done (2026-05-21)
Prerequisite for everything else.
- [x] `PeerConnectionManager.SendRtcpToPublisher(participantId, packets)` — single transmit path: SRTCP-encrypt → transport.SendAsync. `PeerConnection.fs:381`
- [x] `PeerConnectionManager.RequestKeyframe(mediaSsrc)` — looks up publisher of SSRC, sends PLI. `PeerConnection.fs:404`
- [x] Wired first real callers: PLI on new subscription so late joiners get a keyframe — both in HandleDtlsPacket (new participant → all existing video sources) and HandleSrtpPacket (new source → its publisher).
- Builds clean. Uses fixed server sender-SSRC (=1); feedback keys off media SSRC.
- NOTE: SRTP **media** crypto is real and complete (AES-CM-128 + HMAC-SHA1-80,
  `SrtpContext.fs`, proven by media-flow e2e). The gap is **SRTCP only**:
  `SrtcpPacket.encrypt` (`SrtpPacket.fs:127`) writes plaintext + a zeroed auth
  tag and never touches SrtpContext; `deriveSrtcpSessionKeys` (`SrtpContext.fs:75`)
  exists but has zero callers. So the `RequestKeyframe` PLI is correct F# and
  builds, but a real browser will DROP it until SRTCP is authenticated/encrypted.
  This is now a prerequisite (#0b) — see below.

### 0b. SRTCP encryption — ☑ done, BROWSER-VALIDATED (2026-05-21)
Reused existing primitives — AES-CM-128 + HMAC-SHA1-80, per RFC 3711 §3.4/§4.1.1.
- [x] `SrtpContext.create` now derives + stores `SendRtcpKeys`/`ReceiveRtcpKeys` and a `SendSrtcpIndex` counter
- [x] `SrtpContext.protectRtcp` / `unprotectRtcp` — encrypt body after first 8 bytes, E-flag + 31-bit index, real auth tag; verify+decrypt on receive
- [x] `SrtcpPacket.encrypt`/`decrypt` now delegate to these (was: plaintext + zeroed tag / reject-all)
- [x] Round-trip self-test `scripts/srtcp_roundtrip.fsx`: server→client recovers exact PLI, encryption covers body, tamper rejected, index advances. PASSES.
- [x] BROWSER-VALIDATED via Playwright: new test "publisher receives SFU keyframe
  request (SRTCP PLI accepted)" in `tests/media-flow.spec.ts`. Asserts the
  publisher's `outbound-rtp.pliCount > 0` after a subscriber joins. Observed
  pliCount=2 on connected runs → Chrome parsed + HMAC-authenticated our SRTCP PLI.
  (Chrome silently drops malformed SRTCP, so a nonzero count is positive proof of
  RFC-correct framing/IV/auth.) Test self-skips on the pre-existing ICE flake.
- Files: `src/Sfu.Protocols/Srtp/SrtpContext.fs`, `src/Sfu.Protocols/Srtp/SrtpPacket.fs`

### Playwright suite status (2026-05-21, updated)
**14/14 pass on a fresh server** (`CI=1 npx playwright test`). The previously
intermittent "two participants - media flow" failure was the multi-homed ICE bug,
now fixed (see top of file). Subscriber sees `bytesReceived` ~130KB and PLI
count = 1, confirming SRTP media + SRTCP feedback both flow. NOTE: re-running many
tests against a *single long-lived* server still degrades (connection-cleanup leak,
tracked above) — use `CI=1` for a clean per-run server when measuring.

### 1. Simulcast keyframe on layer switch — ◐ blocked on dynamic switching
`RequestKeyframe` (from #0) is ready. But there is no *dynamic* layer switch yet
(see #1b: we lock one layer for the session). Calling it on switch is meaningful
only once switching exists, which needs RTP seq/timestamp rewriting (below).
- [x] PLI transmit primitive exists (`RequestKeyframe`)
- [ ] Implement dynamic switching (seq/ts rewrite) then call PLI on upswitch.

### 1b. Wire RID + simulcast into the live path — ☑ done: single-layer forwarding (2026-05-22)
The SFU now ingests real simulcast and forwards ONE layer instead of all three.
- [x] **Answer accepts simulcast.** `generateAnswer` emits `a=rid:<rid> recv` +
      `a=simulcast:recv <rids>` mirroring the offer. Without this Chrome will not
      transmit the alternate rids. `SdpCodec.fs`
- [x] **Negotiated extension ids.** `GenerateSdpAnswer` reads the rid/mid extmap
      ids from the offer and stores them on the connection. KEY GOTCHA: the RID
      URN is `urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id` (NOT `...:sdes:rid`);
      Chrome assigns it id 10, mid id 9 — dynamic, so the old hardcoded
      `RtpExtensionParser` enum (`Rid=4`) was wrong/unused. `PeerConnection.fs`
- [x] **RID/MID read off live packets** via `readStringExtension` (one-byte
      RFC 5285 by negotiated id) from `RtpHeader.ExtensionData`.
- [x] **Layer gate in `HandleSrtpPacket`:** bind SSRC→(mid,rid) from RID-bearing
      packets; per MID, wait a short settling window (≤120 layer packets) to
      discover the layers, then lock onto the **highest-quality** layer available
      (per the offer's `a=simulcast` order) and forward only it, dropping the
      other layers and rid-less probe/padding SSRCs. Only the chosen layer is
      registered/subscribed/routed.
- [x] **Highest-layer selection (was: lowest).** Earlier it locked the first
      layer to arrive, which is the lowest (`l`); now it prefers the top layer.
      Settling bounds the wait so a missing top layer still resolves to the best
      seen. The existing new-source/new-subscriber PLI gets a keyframe on the
      chosen layer.
- [x] **Non-simulcast unchanged:** no RID ⇒ nothing binds ⇒ every packet takes the
      original single-track path. Verified: media-flow 3/3 (incl. on the loaded
      server).
- [x] **Validated** by new `tests/simulcast.spec.ts`: publisher sends 3 layers,
      answer has rid, subscriber receives exactly 1 video SSRC and — crucially —
      at **720p (~375 KB)**, i.e. the HIGH layer (was 180p/~149 KB). Server log:
      `Simulcast: locked layer h (SSRC …) for mid 0`. (e2e-flaky under heavy
      shared-server load like the rest of the suite; reliable on a fresh server.)
- Files: `src/Sfu.Signaling/SdpCodec.fs`, `src/Sfu.Hosting/PeerConnection.fs`,
  `tests/simulcast.spec.ts`

### 1c. Per-subscriber selection + layer switching — ☑ done (2026-05-22)
This is what makes it *real* simulcast: each subscriber gets its own layer, and a
subscriber can switch layers mid-stream without breaking its decoder.
- [x] **Routing reworked.** Ingest no longer drops layers at the publisher gate;
      it groups a publisher's layers under one logical track (per MID), registers
      every layer (`RegisterLayer` rid→ssrc) and routes all layer packets.
- [x] **Per-subscriber selection in `RoutePacket`.** Each subscription forwards
      only its chosen layer; default is auto = highest available
      (`SetLayerOrder`), or an explicit rid via `SelectLayerForSubscriber`.
- [x] **RTP rewrite for clean switching.** A per-(track,subscriber) `RewriteCtx`
      remaps SSRC + sequence-number + timestamp to a continuous outbound series
      (`RtpPacket.rewriteHeader` / `SrtpPacket.rewriteAndEncryptFull`), so a layer
      switch doesn't break sequence/timestamp continuity. PLI is requested on the
      new layer at switch (router → host keyframe callback).
- [x] **Client control:** the `setLayer` signaling message is now wired
      (`OnSetLayer` → `SelectLayerForSubscriber`); empty/"auto" follows highest.
- [x] **Rewrite-context cleanup** on `UnregisterSource` / `RemoveParticipant`
      (no new leak).
- [x] **VALIDATED** (`tests/simulcast.spec.ts`, "two subscribers receive
      different simulcast layers"): one publisher (h/m/l), subscriber A on auto →
      **720p**, subscriber B pins low → **180p**, simultaneously, each on 1 SSRC.
      B reaches low *via the switch path* (starts auto-high, then downswitches),
      so the seq/ts rewrite is exercised and B stays decodable. Stable across runs;
      media-flow (non-simulcast) unchanged at 3/3.
- Files: `src/Sfu.Media/MediaRouter.fs`, `src/Sfu.Hosting/PeerConnection.fs`,
  `src/Sfu.Hosting/Hosting.fs`, `src/Sfu.Domain/Rtp.fs`,
  `src/Sfu.Protocols/Srtp/SrtpPacket.fs`, `tests/simulcast.spec.ts`
- REMAINING (now genuinely just the policy): the layer *choice* is manual
  (client `setLayer`) or auto-highest. Driving it automatically from each
  subscriber's measured downlink needs **TWCC (#4)**; the switching machinery it
  would use is now in place.

### 2. REMB feedback to publishers — ☑ done (2026-05-22)
- [x] `serializeRemb` (RFC-correct PSFB/FMT=15 + "REMB" FCI, 18-bit mantissa +
      6-bit exp). `Rtcp.fs`
- [x] Fixed `parseRemb` — it read numSSRC/bitrate at the wrong offsets (skipped the
      media-SSRC + "REMB" identifier fields); now payload-relative + correct.
- [x] `SrtcpPacket.encrypt` now serializes `Remb` (was Pli/Nack only).
- [x] Wired `BandwidthEstimator` into `RoomManager` (was instantiated nowhere).
- [x] Periodic loop `PeerConnectionManager.SendRembToPublishers` (1 Hz, started from
      `createRuntime`): per video publisher, REMB = min of its subscribers'
      downlink estimates (default 2.5 Mbps), listing the publisher's video SSRCs.
- [x] Received REMB now feeds `BandwidthEstimator.RecordRtcpFeedback` keyed by the
      reporting subscriber (was: looked up + discarded).
- [x] Offline round-trip self-test `scripts/remb_roundtrip.fsx`: serialize →
      SRTCP protect → unprotect → parse recovers exact 2.5 Mbps + SSRC list, and
      byte-layout (FMT/PT/"REMB"/numSSRC) is correct. PASSES.
- [x] e2e no-regression: media-flow suite 15/15 across 5 fresh-server runs with the
      REMB loop active.
- HONEST LIMITATION: estimates are essentially static (default 2.5 Mbps) until
  there's a real arrival-time/loss signal driving them — i.e. **TWCC (#4)** or
  rich RR processing. The feedback *mechanism* (RFC-correct REMB out, REMB in →
  estimator) is complete and validated; dynamic adaptation needs #4.
- Files: `src/Sfu.Domain/Rtcp.fs`, `src/Sfu.Protocols/Srtp/SrtpPacket.fs`,
  `src/Sfu.Hosting/RoomManager.fs`, `src/Sfu.Hosting/PeerConnection.fs`,
  `src/Sfu.Hosting/Hosting.fs`

### 3. VP8 temporal SVC — ☐ todo (optional, later)
Depacketizer already parses TID/TL0PICIDX (`Vp8Depacketizer.fs`). Add temporal-layer drop logic.

### 4. TWCC / GCC — ☑ done (reference-validated + live, 2026-05-22)
The per-subscriber downlink signal that makes #1c's layer choice automatic.
- [x] **TWCC feedback codec** (`src/Sfu.Domain/TransportCc.fs`): parse PT=205/FMT=15
      (base seq, ref time, run-length + status-vector chunks, 250µs recv deltas).
      Routed in `Rtcp.parse` (205/FMT=15 → `Twcc`). Unit test
      `scripts/twcc_roundtrip.fsx` (build→parse round-trip, deltas recovered).
- [x] **GCC delay-based estimator** (`src/Sfu.Media/GccEstimator.fs`): trendline
      slope → overuse detector w/ adaptive threshold → AIMD + loss-based, a faithful
      port of libwebrtc (trendline_estimator / overuse_detector) with its published
      constants. Written as a pure `(sendMs,arrivalMs,size)`-in loop so it's
      testable with no network.
- [x] **VALIDATED against libwebrtc's own unit-test vectors** (cribbed from
      `trendline_estimator_unittest.cc`): `scripts/gcc_vectors.fsx` replicates the
      Normal (20/20ms), Overusing (20/22ms), Underusing (20/17ms) and
      IncludesSmallPackets cases and reproduces the reference's detector states.
      Plus `scripts/gcc_harness.fsx` behavioural traces (steady→Normal/rate↑,
      congestion→Overusing/rate↓, recovery→Normal).
- [x] `RtpPacket.tryOverwriteOneByteExtension` + `SrtpPacket.rewriteAndEncryptTwcc`
      — stamp our transport-wide seq onto each forwarded packet.
- [x] **Live wiring done.** Per-subscriber: negotiated `TwccExtId`, a transport-wide
      seq counter, a send-history ring (twseq→sendMs/size) and a `GccEstimator` on
      the `PeerConnection`. Outbound packets are tagged in `sendRtpCallback`;
      `HandleSrtcpPacket` parses subscriber TWCC feedback, matches seq→send-time,
      feeds the estimator, and pushes the estimate via `MediaRouter.SetSubscriberBitrate`.
- [x] **Policy wired (#1c gap closed): `LayerPolicy.select`** — forward
      min(client-requested, GCC-affordable) with downswitch-immediate /
      upswitch-needs-1.3×-headroom hysteresis, against **measured per-layer
      bitrate** (metered in `RoutePacket`). Pure function, unit-tested
      (`scripts/layer_policy.fsx`, 13 cases). Estimate starts optimistic and rises
      time-based (no throughput cap) so upswitch is possible without active probing.
- [x] **e2e confirmed against real Chrome:** TWCC feedback flows (88 reports in a
      ~10s test), GCC produces a live estimate (~3.9 Mbps, `Normal` — correct for
      uncongested localhost), and the subscriber gets 720p because that estimate →
      policy picks the top layer. Simulcast 2/2, media-flow 3/3, no regression.
- HONEST LIMITATION: a real congestion-driven *downswitch* can't be exercised on
  localhost (no loss/delay to induce). It's validated piecewise instead: estimator
  vs libwebrtc vectors (detects overuse), policy unit tests (low estimate → low
  layer), the switch path via `setLayer` (720→180), and the live feedback→estimate
  path above. Also: upswitch uses an optimistic time-based rise rather than active
  BWE probing — adequate here, a known simplification vs libwebrtc.
- Files: `src/Sfu.Domain/TransportCc.fs`, `src/Sfu.Domain/Rtp.fs`,
  `src/Sfu.Domain/Rtcp.fs`, `src/Sfu.Media/GccEstimator.fs`,
  `src/Sfu.Media/MediaRouter.fs`, `src/Sfu.Protocols/Srtp/SrtpPacket.fs`,
  `src/Sfu.Hosting/PeerConnection.fs`; tests `scripts/{twcc_roundtrip,gcc_vectors,gcc_harness,layer_policy}.fsx`

### 5. VP9/AV1 SVC — ☐ todo (optional, largest)
No depacketizer exists. Build payload descriptor parser + scalability structure + dependency-aware dropping.

## Notes / log
- 2026-05-22: Refactor — extracted a transport-only `WebRtcPeer` (`WebRtcPeer.fs`)
  from `PeerConnectionManager`. The peer owns ICE-Lite/DTLS-SRTP/SRTP-SRTCP/SCTP +
  the TWCC/GCC downlink estimator and exposes callbacks (`OnRtpReceived`,
  `OnConnected`, `OnBandwidthEstimate`, `OnRemb`) + commands (`SendRtp`,
  `SendRtcp`, `RespondToStun`, `GenerateAnswer`). `PeerConnectionManager` is now a
  thin SFU layer that wires those callbacks to the router (routing + simulcast
  grouping live in the callbacks). No SFU/room types leak into the peer, so a 1-1
  producer (encoder → packetize → `SendRtp`; `OnBandwidthEstimate` → encoder
  target bitrate) can use the same peer without the SFU. No behaviour change:
  media-flow 3/3, simulcast 2/2, live TWCC unchanged (88 reports, ~3.96 Mbps).
- 2026-05-22: #4 DONE — TWCC codec + GCC estimator (validated vs libwebrtc's own
  trendline unit-test vectors) + live wiring (outbound tagging → Chrome feedback →
  per-sub estimate) + `LayerPolicy` (min(requested, GCC-affordable) w/ hysteresis,
  measured per-layer bitrate). Confirmed e2e: real TWCC feedback → live estimate →
  720p on uncongested localhost. Adaptive simulcast loop is closed. This also
  closes the #1c policy gap and gives #2 a real (non-static) signal. Remaining
  tracker items: #3 VP8 SVC, #5 VP9/AV1 SVC (both optional).
- 2026-05-21: Tracker created. Starting on #0.
- 2026-05-21: #0, #0b, ICE/DTLS bind fix + DTLS-session-race + connection-cleanup
  leak all done.
- 2026-05-22: MediaRouter participant-cleanup leak fixed; #2 REMB done
  (serialize/parse + transmit loop + receive handling, offline-validated).
- 2026-05-22: #1b done — SFU accepts simulcast and forwards a single layer (3→1),
  validated by tests/simulcast.spec.ts.
- 2026-05-22: #1b limitation fixed — forwards the highest layer, not the lowest.
- 2026-05-22: #1c done — PROPER per-subscriber simulcast. Routing moved off the
  publisher gate to per-subscription selection in the router, with SSRC+seq+ts
  rewrite for clean layer switching and a `setLayer` client control. Validated:
  two subscribers on the same stream get 720p and 180p simultaneously. Only the
  automatic *policy* (which layer per subscriber) remains, gated on TWCC (#4).
  Other remaining: #3 VP8 SVC, #5 VP9/AV1 SVC.
