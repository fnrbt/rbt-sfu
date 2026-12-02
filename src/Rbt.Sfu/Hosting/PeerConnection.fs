namespace Rbt.Sfu.Hosting

open System
open System.Net
open System.Threading
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain
open Rbt.WebRtc.Peer
open Rbt.WebRtc.Congestion
open Rbt.WebRtc.Sdp
open Rbt.WebRtc.Stun
open Rbt.WebRtc.Dtls
open Rbt.WebRtc.Transport
open Rbt.Sfu.Media
open Serilog

/// SFU layer over WebRtcPeer: owns the set of peers and the endpoint↔peer map,
/// and wires each peer's transport callbacks to the MediaRouter (route received
/// RTP, drive layer selection from the GCC estimate, relay REMB). All transport
/// concerns (ICE/DTLS/SRTP/SCTP/TWCC) live in WebRtcPeer; this type is purely the
/// SFU policy. A non-SFU app (e.g. a 1-1 producer) would wire WebRtcPeer's
/// callbacks differently and not use this class at all.
type PeerConnectionManager(
    roomManager: RoomManager,
    transport: UdpTransport,
    certificate: DtlsCertificate,
    serverIp: string,
    serverPort: int) =

    let peers = System.Collections.Concurrent.ConcurrentDictionary<ParticipantId, WebRtcPeer>()
    let endpointToParticipant = System.Collections.Concurrent.ConcurrentDictionary<IPEndPoint, ParticipantId>()
    let feedbackCts = new CancellationTokenSource()

    /// SSRC used as the sender SSRC in RTCP feedback the server originates.
    static member val private ServerRtcpSsrc = Ssrc.Create 1u
    /// Floor for the REMB advertised to a publisher when there's no downlink
    /// estimate from its subscribers yet (bits/s).
    static member val private DefaultPublisherBitrate = 2_500_000L

    /// TURN client, set by the host once the allocation is set up.
    member val TurnClient : Rbt.WebRtc.Turn.TurnClient option = None with get, set

    /// Wired by the host to deliver a track→participant mapping to a subscriber:
    /// (subscriberId, recvMid, ownerParticipantId, kind). Default no-op so the
    /// SFU works without a signaling channel.
    member val TrackMappingSender : ParticipantId -> string -> string -> string -> unit =
        (fun _ _ _ _ -> ()) with get, set

    /// Wired by the host to announce a newly-published source to the rest of the
    /// room: (roomId, ownerParticipantId, trackId, kind). Lets each subscriber
    /// allocate exactly one recv m-line per real remote track (so screen-share —
    /// a participant's 2nd video — gets its own slot).
    member val TrackPublishedNotifier : RoomId -> ParticipantId -> string -> string -> unit =
        (fun _ _ _ _ -> ()) with get, set

    member private _.PeerByEndpoint(endpoint: IPEndPoint) =
        match endpointToParticipant.TryGetValue(endpoint) with
        | true, pid ->
            match peers.TryGetValue(pid) with
            | true, p -> Some p
            | false, _ -> None
        | false, _ -> None

    /// SRTCP-encrypt and send RTCP feedback to a peer (the transmit primitive for
    /// all server-originated feedback: PLI, NACK, REMB).
    member _.SendRtcpToPublisher(participantId: ParticipantId, packets: RtcpPacket list) = task {
        match peers.TryGetValue(participantId) with
        | true, peer -> return! peer.SendRtcp(packets)
        | false, _ -> return false
    }

    /// Request a keyframe from the publisher of a media SSRC (PLI).
    member this.RequestKeyframe(mediaSsrc: Ssrc) = task {
        let! source = roomManager.MediaRouter.GetSourceBySsrc(mediaSsrc)
        match source with
        | Some src when src.Kind = Video ->
            let pli = Pli { SenderSsrc = PeerConnectionManager.ServerRtcpSsrc; MediaSsrc = mediaSsrc }
            let! sent = this.SendRtcpToPublisher(src.ParticipantId, [ pli ])
            if sent then Log.Debug("Sent PLI to {ParticipantId} for SSRC {Ssrc}", src.ParticipantId, mediaSsrc.Value)
            return sent
        | _ -> return false
    }

    /// Request a fresh keyframe on every video source this participant subscribes
    /// to. Called after a (re)negotiation so newly-added recv m-lines (e.g. when
    /// another participant joins) get a decodable intra frame instead of waiting.
    member this.RequestKeyframesForSubscriber(participantId: ParticipantId) = task {
        let! allSources = roomManager.MediaRouter.GetAllSources()
        for src in allSources do
            if src.ParticipantId <> participantId && src.Kind = Video then
                let! layerSsrcs = roomManager.MediaRouter.GetLayerSsrcs(src.TrackId)
                let targets = if List.isEmpty layerSsrcs then [ src.Ssrc ] else layerSsrcs
                for ls in targets do
                    let! _ = this.RequestKeyframe(ls)
                    ()
    }

    /// Create a peer for a participant and wire its callbacks into the SFU.
    member this.CreateConnection(participantId: ParticipantId, roomId: RoomId) =
        let peer = WebRtcPeer(participantId.Value.ToString(), transport, certificate)

        // Per-peer simulcast grouping state (SFU-side, not the generic peer).
        let midToTrack = System.Collections.Generic.Dictionary<string, TrackId>()
        let registeredLayers = System.Collections.Generic.HashSet<Ssrc>()
        let groupLock = obj()

        // Received RTP → register sources / route. Simulcast layers (rid+mid) are
        // grouped under one logical track; the router forwards the layer each
        // subscriber selects. Non-simulcast packets register one track per SSRC.
        peer.OnRtpReceived <- fun rtpPacket rid mid -> async {
            let ssrc = rtpPacket.Header.Ssrc
            match rid, mid with
            | Some r, Some m ->
                let mutable newTrack = None
                let mutable newLayer = None
                lock groupLock (fun () ->
                    let tid =
                        match midToTrack.TryGetValue m with
                        | true, t -> t
                        | false, _ ->
                            let t = TrackId.Create(Guid.NewGuid().ToString())
                            midToTrack.[m] <- t
                            newTrack <- Some t
                            t
                    if registeredLayers.Add ssrc then newLayer <- Some (tid, r))

                match newTrack with
                | Some t ->
                    let source: TrackSource =
                        { TrackId = t; ParticipantId = participantId; Ssrc = ssrc
                          RtxSsrc = None; Kind = Video; Rid = Some r; Mid = Some m }
                    do! roomManager.MediaRouter.RegisterSource(source)
                    let trackInfo: Rbt.Sfu.Domain.TrackInfo =
                        { Id = t; Kind = Video; Ssrc = ssrc; RtxSsrc = None
                          Codec = Codec.fromPayloadType (int rtpPacket.Header.PayloadType.Value)
                          SimulcastRid = Some r; ParticipantId = participantId; Source = None }
                    let! _ = roomManager.AddTrack(roomId, participantId, trackInfo)
                    do! roomManager.MediaRouter.SetLayerOrder(t, peer.SimulcastOrder)
                    do! roomManager.AutoSubscribeOthers(roomId, participantId, t)
                    this.TrackPublishedNotifier roomId participantId t.Value "video"
                    Log.Information("Simulcast track {Track} mid {Mid} order {Order}", t, m, String.concat "," peer.SimulcastOrder)
                | None -> ()

                match newLayer with
                | Some (t, layerRid) ->
                    do! roomManager.MediaRouter.RegisterLayer(t, layerRid, ssrc)
                    let! _ = this.RequestKeyframe(ssrc) |> Async.AwaitTask
                    Log.Information("Simulcast layer {Rid} SSRC {Ssrc} registered for mid {Mid}", layerRid, ssrc.Value, m)
                | None -> ()

                do! roomManager.MediaRouter.RoutePacket(ssrc, rtpPacket)
            | _ ->
                let pt = int rtpPacket.Header.PayloadType.Value
                // Drop RTX retransmission packets: they aren't standalone media,
                // and registering them as sources would create phantom video
                // streams that consume the subscribers' recv m-line slots.
                if peer.RtxPayloadTypes.Contains pt then
                    ()
                else
                    let! existing = roomManager.MediaRouter.GetSourceBySsrc(ssrc)
                    match existing with
                    | None ->
                        // Classify by the publisher's SDP mid (authoritative);
                        // fall back to the payload type only if no mid is present.
                        let kind =
                            match mid |> Option.bind (fun m -> Map.tryFind m peer.MidToKind) with
                            | Some k -> k
                            | None -> match Codec.fromPayloadType pt with | Opus -> Audio | _ -> Video
                        let trackId = TrackId.Create(Guid.NewGuid().ToString())
                        let source: TrackSource =
                            { TrackId = trackId; ParticipantId = participantId; Ssrc = ssrc
                              RtxSsrc = None; Kind = kind; Rid = None; Mid = mid }
                        do! roomManager.MediaRouter.RegisterSource(source)
                        // Record the track on the room participant so the welcome
                        // message lists it for late joiners (who weren't here for
                        // the trackPublished broadcast).
                        let trackInfo: Rbt.Sfu.Domain.TrackInfo =
                            { Id = trackId; Kind = kind; Ssrc = ssrc; RtxSsrc = None
                              Codec = Codec.fromPayloadType pt; SimulcastRid = None
                              ParticipantId = participantId; Source = None }
                        let! _ = roomManager.AddTrack(roomId, participantId, trackInfo)
                        do! roomManager.AutoSubscribeOthers(roomId, participantId, trackId)
                        this.TrackPublishedNotifier roomId participantId trackId.Value (match kind with Audio -> "audio" | _ -> "video")
                        if kind = Video then
                            let! _ = this.RequestKeyframe(ssrc) |> Async.AwaitTask
                            ()
                    | Some _ -> ()
                    do! roomManager.MediaRouter.RoutePacket(ssrc, rtpPacket)
        }

        // Connected → register as a subscriber endpoint, subscribe to existing
        // sources, and request a keyframe on every layer so it can start.
        peer.OnConnected <- fun send -> async {
            match peer.RemoteEndpoint with
            | Some ep ->
                let subscriberEndpoint: SubscriberEndpoint =
                    { ParticipantId = participantId; Endpoint = ep; SendRtpPacket = send }
                do! roomManager.MediaRouter.RegisterEndpoint(subscriberEndpoint)
                do! roomManager.MediaRouter.SubscribeToAllSources(participantId)
                let! allSources = roomManager.MediaRouter.GetAllSources()
                for src in allSources do
                    if src.ParticipantId <> participantId && src.Kind = Video then
                        let! layerSsrcs = roomManager.MediaRouter.GetLayerSsrcs(src.TrackId)
                        let targets = if List.isEmpty layerSsrcs then [ src.Ssrc ] else layerSsrcs
                        for ls in targets do
                            let! _ = this.RequestKeyframe(ls) |> Async.AwaitTask
                            ()
            | None -> ()
        }

        // GCC downlink estimate → the per-subscriber layer ceiling.
        peer.OnBandwidthEstimate <- fun est -> async {
            do! roomManager.MediaRouter.SetSubscriberBitrate(participantId, est)
        }

        // REMB from a subscriber → bandwidth estimator (relayed upstream by the loop).
        peer.OnRemb <- fun remb -> async {
            do! roomManager.BandwidthEstimator.RecordRtcpFeedback(participantId, int64 remb.Bitrate, 0.0, 0)
        }

        // Subscriber asked for a keyframe (PLI) on a forwarded stream → map the
        // outbound SSRC back to the source and forward a PLI to its publisher.
        // This is the real keyframe path: a subscriber whose decoder needs an
        // intra frame (just joined, packet loss, new recv m-line) gets one on
        // demand instead of relying on a fixed post-negotiation delay.
        peer.OnPli <- fun outboundSsrc -> async {
            let! src = roomManager.MediaRouter.GetSourceByOutboundSsrc(outboundSsrc)
            match src with
            | Some s -> let! _ = this.RequestKeyframe(s.Ssrc) |> Async.AwaitTask in ()
            | None -> ()
        }

        // A forwarded source was just pinned to one of this subscriber's recv
        // m-lines → tell the subscriber which participant owns that mid so it can
        // label the tile. Resolve the owner via the outbound SSRC.
        peer.OnMidAssigned <- fun outboundSsrc mid ->
            Async.Start(async {
                let! src = roomManager.MediaRouter.GetSourceByOutboundSsrc(outboundSsrc)
                match src with
                | Some s ->
                    let kindStr = match s.Kind with Audio -> "audio" | Video -> "video" | Application -> "application"
                    this.TrackMappingSender participantId mid (s.ParticipantId.Value.ToString()) kindStr
                | None -> ()
            })

        peers.TryAdd(participantId, peer) |> ignore
        peer

    member _.RemoveConnection(participantId: ParticipantId) =
        match peers.TryRemove(participantId) with
        | true, peer ->
            match peer.RemoteEndpoint with
            | Some ep -> endpointToParticipant.TryRemove(ep) |> ignore
            | None -> ()
            peer.Close()
        | false, _ -> ()

    member this.HandleStunPacket(data: byte array, endpoint: IPEndPoint) = async {
        match this.PeerByEndpoint(endpoint) with
        | Some peer ->
            match peer.RespondToStun(data, endpoint) with
            | Some response ->
                Log.Information("STUN OK ({Bytes}b) -> {Endpoint}", response.Length, endpoint)
                return Some response
            | None ->
                Log.Warning("STUN FAIL for {Endpoint}", endpoint)
                return None
        | None ->
            match StunMessage.parse (data.AsSpan()) with
            | Result.Ok msg ->
                match StunMessage.getUsername msg with
                | Some username ->
                    let parts = username.Split(':')
                    if parts.Length >= 1 then
                        let localUfrag = parts.[0]
                        let kv = peers |> Seq.tryFind (fun kv -> kv.Value.LocalUfrag = localUfrag)
                        match kv with
                        | Some kv ->
                            kv.Value.SetRemoteEndpoint(endpoint)
                            endpointToParticipant.TryAdd(endpoint, kv.Key) |> ignore
                            Log.Information("Mapped endpoint {Endpoint} to participant {ParticipantId}", endpoint, kv.Key)
                            match kv.Value.RespondToStun(data, endpoint) with
                            | Some response -> return Some response
                            | None -> return None
                        | None ->
                            Log.Warning("No connection found for ufrag {Ufrag}", localUfrag)
                            return None
                    else return None
                | None -> return None
            | Result.Error e ->
                Log.Warning("Failed to parse STUN: {Error}", e)
                return None
    }

    member this.HandleDtlsPacket(data: byte array, endpoint: IPEndPoint) = async {
        match this.PeerByEndpoint(endpoint) with
        | Some peer -> peer.HandleDtls(data)
        | None -> ()
    }

    member this.HandleSrtpPacket(data: byte array, endpoint: IPEndPoint) = async {
        match this.PeerByEndpoint(endpoint) with
        | Some peer -> do! peer.HandleSrtp(data)
        | None -> ()
    }

    member this.HandleSrtcpPacket(data: byte array, endpoint: IPEndPoint) = async {
        match this.PeerByEndpoint(endpoint) with
        | Some peer -> do! peer.HandleSrtcp(data)
        | None -> ()
    }

    /// Send each video publisher an REMB = min of its subscribers' downlink
    /// estimates, listing the publisher's video SSRCs.
    member this.SendRembToPublishers() = task {
        let! allSources = roomManager.MediaRouter.GetAllSources()
        let! estimates = roomManager.BandwidthEstimator.GetAllEstimates()
        let videoByPublisher =
            allSources |> List.filter (fun s -> s.Kind = Video) |> List.groupBy (fun s -> s.ParticipantId)
        for (pid, sources) in videoByPublisher do
            let mutable subIds = Set.empty
            for src in sources do
                let! subs = roomManager.MediaRouter.GetSubscribers(src.TrackId)
                for s in subs do subIds <- Set.add s.SubscriberId subIds
            let subEstimates = subIds |> Set.toList |> List.choose (fun sid -> Map.tryFind sid estimates)
            let target =
                match subEstimates with
                | [] -> PeerConnectionManager.DefaultPublisherBitrate
                | xs -> List.min xs
            let remb =
                Remb { SenderSsrc = PeerConnectionManager.ServerRtcpSsrc
                       Bitrate = uint64 (max 100_000L target)
                       Ssrcs = sources |> List.map (fun s -> s.Ssrc) }
            let! _ = this.SendRtcpToPublisher(pid, [ remb ])
            ()
    }

    /// Start the periodic publisher-feedback loop (REMB once per second).
    member this.StartFeedbackLoop() =
        Async.Start(async {
            while not feedbackCts.IsCancellationRequested do
                do! Async.Sleep 1000
                try do! this.SendRembToPublishers() |> Async.AwaitTask
                with _ -> ()
        }, feedbackCts.Token)

    member _.StopFeedbackLoop() = feedbackCts.Cancel()

    member this.GenerateSdpAnswer(participantId: ParticipantId, offerSdp: string, extraHostCandidates: (string * int) list) =
        match peers.TryGetValue(participantId) with
        | true, peer ->
            Some (peer.GenerateAnswer(offerSdp, serverIp, serverPort, extraHostCandidates, this.TurnClient))
        | false, _ -> None

    member _.Certificate = certificate
    member _.ServerIp = serverIp
    member _.ServerPort = serverPort
