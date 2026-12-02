namespace Rbt.Sfu.Media

open System
open System.Net
open System.Threading
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type TrackSource = {
    TrackId: TrackId
    ParticipantId: ParticipantId
    Ssrc: Ssrc
    RtxSsrc: Ssrc option
    Kind: MediaKind
    Rid: string option
    Mid: string option
}

type TrackSubscription = {
    SourceTrackId: TrackId
    SubscriberId: ParticipantId
    OutboundSsrc: Ssrc
    PreferredLayer: SimulcastRid option
    /// For a simulcast source, which layer (rid) this subscriber wants. None =
    /// auto (highest available). Ignored for non-simulcast sources.
    TargetRid: string option
}

type SubscriberEndpoint = {
    ParticipantId: ParticipantId
    Endpoint: IPEndPoint
    /// Send a decrypted RTP packet to the subscriber. The callback rewrites the
    /// header to (outboundSsrc, outboundSeq, outboundTimestamp), pins it to the
    /// subscriber's recv m-line for `kind`, and re-encrypts.
    SendRtpPacket: RtpPacket -> Ssrc -> uint16 -> uint32 -> MediaKind -> unit
}

type RouterMessage =
    | RegisterSource of TrackSource * AsyncReplyChannel<unit>
    | UnregisterSource of TrackId * AsyncReplyChannel<unit>
    | AddSubscription of TrackSubscription * AsyncReplyChannel<Ssrc>
    | RemoveSubscription of TrackId * ParticipantId * AsyncReplyChannel<unit>
    | RegisterEndpoint of SubscriberEndpoint * AsyncReplyChannel<unit>
    | UnregisterEndpoint of ParticipantId * AsyncReplyChannel<unit>
    | RoutePacket of Ssrc * RtpPacket * AsyncReplyChannel<unit>
    | SetPreferredLayer of TrackId * ParticipantId * SimulcastRid * AsyncReplyChannel<unit>
    /// Register an additional simulcast layer (rid + its SSRC) of a logical track.
    | RegisterLayer of TrackId * string * Ssrc * AsyncReplyChannel<unit>
    /// Set the preferred layer order (highest quality first) for a track.
    | SetLayerOrder of TrackId * string list * AsyncReplyChannel<unit>
    /// Choose a layer (rid, or None=auto-highest) for every simulcast subscription
    /// of a subscriber.
    | SelectLayerForSubscriber of ParticipantId * string option * AsyncReplyChannel<unit>
    /// Per-subscriber affordable downlink estimate (bps) from GCC; drives the
    /// layer ceiling.
    | SetSubscriberBitrate of ParticipantId * float * AsyncReplyChannel<unit>
    /// All layer SSRCs of a track (for requesting keyframes on each).
    | GetLayerSsrcs of TrackId * AsyncReplyChannel<Ssrc list>
    | GetSourceBySsrc of Ssrc * AsyncReplyChannel<TrackSource option>
    /// Resolve the source feeding a given OUTBOUND (per-subscriber) SSRC.
    | GetSourceByOutboundSsrc of Ssrc * AsyncReplyChannel<TrackSource option>
    | GetSubscribers of TrackId * AsyncReplyChannel<TrackSubscription list>
    | GetAllSources of AsyncReplyChannel<TrackSource list>
    | SubscribeToAllSources of ParticipantId * AsyncReplyChannel<unit>
    /// Full teardown for a departed participant: drop its endpoint, the sources
    /// it published (and their subscriptions), and any subscriptions where it
    /// was the subscriber. Without this the router accumulates stale state and
    /// keeps forwarding to dead endpoints.
    | RemoveParticipant of ParticipantId * AsyncReplyChannel<unit>

type RouterState = {
    Sources: Map<TrackId, TrackSource>
    SsrcToTrack: Map<Ssrc, TrackId>
    RidToSsrc: Map<TrackId * string, Ssrc>
    /// Inbound layer SSRC -> its rid (only for simulcast layers).
    SsrcToRid: Map<Ssrc, string>
    /// Preferred layer order per track (highest quality first).
    LayerOrder: Map<TrackId, string list>
    Subscriptions: Map<TrackId, TrackSubscription list>
    Endpoints: Map<ParticipantId, SubscriberEndpoint>
    NextOutboundSsrc: uint32
}

module RouterState =
    let empty = {
        Sources = Map.empty
        SsrcToTrack = Map.empty
        RidToSsrc = Map.empty
        SsrcToRid = Map.empty
        LayerOrder = Map.empty
        Subscriptions = Map.empty
        Endpoints = Map.empty
        NextOutboundSsrc = 1000u
    }

    let registerSource source state =
        let ssrcToTrack =
            state.SsrcToTrack
            |> Map.add source.Ssrc source.TrackId
            |> fun m ->
                match source.RtxSsrc with
                | Some rtx -> Map.add rtx source.TrackId m
                | None -> m

        let ridToSsrc =
            match source.Rid with
            | Some rid -> Map.add (source.TrackId, rid) source.Ssrc state.RidToSsrc
            | None -> state.RidToSsrc

        { state with
            Sources = Map.add source.TrackId source state.Sources
            SsrcToTrack = ssrcToTrack
            RidToSsrc = ridToSsrc }

    let unregisterSource trackId state =
        match Map.tryFind trackId state.Sources with
        | None -> state
        | Some source ->
            // All layer SSRCs of this track (simulcast) plus the primary + rtx.
            let layerSsrcs =
                state.RidToSsrc
                |> Map.toList
                |> List.choose (fun ((t, _), s) -> if t = trackId then Some s else None)
            let ssrcsToDrop =
                source.Ssrc :: layerSsrcs @ (match source.RtxSsrc with Some r -> [r] | None -> [])

            let ssrcToTrack = ssrcsToDrop |> List.fold (fun m s -> Map.remove s m) state.SsrcToTrack
            let ssrcToRid = ssrcsToDrop |> List.fold (fun m s -> Map.remove s m) state.SsrcToRid
            let ridToSsrc =
                state.RidToSsrc |> Map.filter (fun (t, _) _ -> t <> trackId)

            { state with
                Sources = Map.remove trackId state.Sources
                SsrcToTrack = ssrcToTrack
                SsrcToRid = ssrcToRid
                RidToSsrc = ridToSsrc
                LayerOrder = Map.remove trackId state.LayerOrder
                Subscriptions = Map.remove trackId state.Subscriptions }

    let addSubscription sub state =
        let outboundSsrc = Ssrc.Create state.NextOutboundSsrc
        let subWithSsrc = { sub with OutboundSsrc = outboundSsrc }
        let existing = Map.tryFind sub.SourceTrackId state.Subscriptions |> Option.defaultValue []
        { state with
            Subscriptions = Map.add sub.SourceTrackId (subWithSsrc :: existing) state.Subscriptions
            NextOutboundSsrc = state.NextOutboundSsrc + 1u }, outboundSsrc

    let removeSubscription trackId subscriberId state =
        let existing = Map.tryFind trackId state.Subscriptions |> Option.defaultValue []
        let updated = existing |> List.filter (fun s -> s.SubscriberId <> subscriberId)
        { state with
            Subscriptions = Map.add trackId updated state.Subscriptions }

/// Per (track, subscriber) forwarding state for simulcast: which layer is
/// currently being forwarded and the offsets that keep the outbound sequence
/// number / timestamp continuous across layer switches.
type private RewriteCtx() =
    member val CurrentRid : string option = None with get, set
    member val PendingSwitch = false with get, set
    member val PliRequested = false with get, set
    member val SeqOffset = 0 with get, set        // outSeq = (inSeq + SeqOffset) &&& 0xFFFF
    member val TsOffset = 0u with get, set         // outTs  = inTs + TsOffset
    member val LastOutSeq = 0us with get, set
    member val LastOutTs = 0u with get, set

/// Per-subscriber simulcast layer choice: forward the highest layer that fits
/// the GCC estimate (the affordable ceiling), clamped to the client's request,
/// with hysteresis so a subscriber sitting near a layer boundary doesn't flap.
module LayerPolicy =
    [<Literal>]
    let UpMargin = 1.3   // need 30% headroom above a layer's bitrate to switch UP

    /// order: rids highest-quality first. bitrates: measured bps per rid (0/missing
    /// = unknown ⇒ treated as fits). estimate: affordable bps. current: layer being
    /// forwarded now (None at startup). requested: client cap (None = auto-highest).
    let select (order: string list) (bitrates: Map<string, float>) (estimate: float)
               (current: string option) (requested: string option) : string option =
        match order with
        | [] -> None
        | _ ->
            let br r = Map.tryFind r bitrates |> Option.defaultValue 0.0
            let idx r = match List.tryFindIndex ((=) r) order with Some i -> i | None -> System.Int32.MaxValue
            let lowest = List.last order
            let affordable =
                match current with
                | Some c when List.contains c order && estimate >= br c ->
                    // Can afford the current layer; try ONE step up, but only with margin.
                    match List.tryItem (idx c - 1) order with
                    | Some up when estimate >= br up * UpMargin -> up
                    | _ -> c
                | _ ->
                    // Startup, unknown current, or current no longer affordable:
                    // pick the highest layer (at/below current if set) that fits.
                    let floorIdx = match current with Some c -> idx c | None -> 0
                    order
                    |> List.filter (fun r -> idx r >= floorIdx)
                    |> List.tryFind (fun r -> br r <= estimate)
                    |> Option.defaultValue lowest
            // Clamp to the client's requested cap (never exceed requested quality).
            match requested with
            | Some rq when List.contains rq order && idx affordable < idx rq -> Some rq
            | _ -> Some affordable

type MediaRouter() =
    // Per (track, subscriber) simulcast forwarding state. Kept outside the
    // immutable agent state to avoid Map churn on every routed packet.
    let rewriteCtxs = System.Collections.Generic.Dictionary<TrackId * ParticipantId, RewriteCtx>()
    // Per-subscriber affordable bitrate (bps) from GCC; absent = unlimited.
    let subscriberEstimate = System.Collections.Generic.Dictionary<ParticipantId, float>()
    // Measured inbound bitrate per (track, rid): sliding 1s window of (ms, bytes).
    let layerBytes = System.Collections.Generic.Dictionary<TrackId * string, System.Collections.Generic.Queue<int64 * int>>()
    let clock = System.Diagnostics.Stopwatch.StartNew()
    let layerBitrate (key: TrackId * string) (nowMs: int64) : float =
        match layerBytes.TryGetValue key with
        | true, q ->
            while q.Count > 0 && nowMs - fst (q.Peek()) > 1000L do q.Dequeue() |> ignore
            if q.Count = 0 then 0.0 else float (q |> Seq.sumBy snd) * 8.0
        | _ -> 0.0
    // Set by the host: request a keyframe (PLI) on a given inbound layer SSRC,
    // used when a subscriber switches to a layer that needs a fresh intra frame.
    let requestKeyframeRef : (Ssrc -> unit) ref = ref ignore

    let agent = MailboxProcessor<RouterMessage>.Start(fun inbox ->
        let rec loop state = async {
            let! msg = inbox.Receive()
            match msg with
            | RegisterSource (source, reply) ->
                let newState = RouterState.registerSource source state
                reply.Reply()
                return! loop newState

            | UnregisterSource (trackId, reply) ->
                let newState = RouterState.unregisterSource trackId state
                for k in (rewriteCtxs.Keys |> Seq.filter (fun (t, _) -> t = trackId) |> Seq.toList) do
                    rewriteCtxs.Remove k |> ignore
                for k in (layerBytes.Keys |> Seq.filter (fun (t, _) -> t = trackId) |> Seq.toList) do
                    layerBytes.Remove k |> ignore
                reply.Reply()
                return! loop newState

            | AddSubscription (sub, reply) ->
                let newState, ssrc = RouterState.addSubscription sub state
                reply.Reply(ssrc)
                return! loop newState

            | RemoveSubscription (trackId, subscriberId, reply) ->
                let newState = RouterState.removeSubscription trackId subscriberId state
                reply.Reply()
                return! loop newState

            | RegisterEndpoint (endpoint, reply) ->
                let newState = { state with Endpoints = Map.add endpoint.ParticipantId endpoint state.Endpoints }
                reply.Reply()
                return! loop newState

            | UnregisterEndpoint (participantId, reply) ->
                let newState = { state with Endpoints = Map.remove participantId state.Endpoints }
                reply.Reply()
                return! loop newState

            | RoutePacket (ssrc, packet, reply) ->
                match Map.tryFind ssrc state.SsrcToTrack with
                | None -> ()
                | Some trackId ->
                    let subs = Map.tryFind trackId state.Subscriptions |> Option.defaultValue []
                    // Authoritative media kind for this source so the peer pins it
                    // to the right recv m-line (never guessed from the PT).
                    let srcKind = Map.tryFind trackId state.Sources |> Option.map (fun s -> s.Kind) |> Option.defaultValue Video
                    let pktRid = Map.tryFind ssrc state.SsrcToRid   // None => non-simulcast
                    let nowMs = clock.ElapsedMilliseconds
                    let order =
                        Map.tryFind trackId state.LayerOrder |> Option.defaultValue []
                    let availableRids =
                        state.RidToSsrc |> Map.toList
                        |> List.choose (fun ((t, r), _) -> if t = trackId then Some r else None)
                    // Meter this inbound layer's bitrate (for the affordability check).
                    match pktRid with
                    | Some r ->
                        let key = (trackId, r)
                        let q =
                            match layerBytes.TryGetValue key with
                            | true, q -> q
                            | _ -> let q = System.Collections.Generic.Queue<int64 * int>() in layerBytes.[key] <- q; q
                        q.Enqueue(nowMs, packet.RawData.Length)
                    | None -> ()
                    // Measured bitrate per available layer (for LayerPolicy).
                    let bitrates =
                        availableRids |> List.map (fun r -> r, layerBitrate (trackId, r) nowMs) |> Map.ofList
                    let orderAvail = order |> List.filter (fun r -> List.contains r availableRids)
                    let inSeq = packet.Header.SequenceNumber
                    let inTs = packet.Header.Timestamp
                    for sub in subs do
                        match Map.tryFind sub.SubscriberId state.Endpoints with
                        | None -> ()
                        | Some endpoint ->
                            match pktRid with
                            | None ->
                                // Non-simulcast: forward unchanged (identity seq/ts).
                                endpoint.SendRtpPacket packet sub.OutboundSsrc inSeq inTs srcKind
                            | Some thisRid ->
                                let key = (trackId, sub.SubscriberId)
                                let ctx =
                                    match rewriteCtxs.TryGetValue key with
                                    | true, c -> c
                                    | _ -> let c = RewriteCtx() in rewriteCtxs.[key] <- c; c
                                // Affordable ceiling from GCC (absent = unlimited),
                                // then pick the layer: min(requested, affordable) with
                                // hysteresis, via the pure policy.
                                let estimate =
                                    match subscriberEstimate.TryGetValue sub.SubscriberId with
                                    | true, e -> e
                                    | _ -> System.Double.MaxValue
                                let desired = LayerPolicy.select orderAvail bitrates estimate ctx.CurrentRid sub.TargetRid
                                match desired with
                                | None -> ()
                                | Some desiredRid ->
                                    let send outSeq outTs =
                                        ctx.LastOutSeq <- outSeq
                                        ctx.LastOutTs <- outTs
                                        endpoint.SendRtpPacket packet sub.OutboundSsrc outSeq outTs srcKind
                                    match ctx.CurrentRid with
                                    | None ->
                                        // Start on the desired layer (identity offsets).
                                        if thisRid = desiredRid then
                                            ctx.CurrentRid <- Some desiredRid
                                            ctx.SeqOffset <- 0
                                            ctx.TsOffset <- 0u
                                            send inSeq inTs
                                    | Some cur when cur = desiredRid ->
                                        if thisRid = cur then
                                            send (uint16 ((int inSeq + ctx.SeqOffset) &&& 0xFFFF)) (inTs + ctx.TsOffset)
                                    | Some cur ->
                                        // Want to switch cur -> desiredRid. Ask the new
                                        // layer for a keyframe, keep forwarding the
                                        // current layer until a packet of the new one
                                        // arrives, then splice with continuous seq/ts.
                                        if not ctx.PliRequested then
                                            ctx.PliRequested <- true
                                            match Map.tryFind (trackId, desiredRid) state.RidToSsrc with
                                            | Some ds -> (!requestKeyframeRef) ds
                                            | None -> ()
                                        if thisRid = desiredRid then
                                            let outSeq = ctx.LastOutSeq + 1us
                                            let outTs = ctx.LastOutTs + 3000u
                                            ctx.SeqOffset <- (int outSeq - int inSeq)
                                            ctx.TsOffset <- outTs - inTs
                                            ctx.CurrentRid <- Some desiredRid
                                            ctx.PliRequested <- false
                                            send outSeq outTs
                                        elif thisRid = cur then
                                            send (uint16 ((int inSeq + ctx.SeqOffset) &&& 0xFFFF)) (inTs + ctx.TsOffset)

                reply.Reply()
                return! loop state

            | SetPreferredLayer (trackId, participantId, layer, reply) ->
                let existing = Map.tryFind trackId state.Subscriptions |> Option.defaultValue []
                let updated =
                    existing |> List.map (fun s ->
                        if s.SubscriberId = participantId then
                            { s with PreferredLayer = Some layer }
                        else s)
                let newState = { state with Subscriptions = Map.add trackId updated state.Subscriptions }
                reply.Reply()
                return! loop newState

            | RegisterLayer (trackId, rid, ssrc, reply) ->
                let newState =
                    { state with
                        SsrcToTrack = Map.add ssrc trackId state.SsrcToTrack
                        SsrcToRid = Map.add ssrc rid state.SsrcToRid
                        RidToSsrc = Map.add (trackId, rid) ssrc state.RidToSsrc }
                reply.Reply()
                return! loop newState

            | SetLayerOrder (trackId, order, reply) ->
                let newState = { state with LayerOrder = Map.add trackId order state.LayerOrder }
                reply.Reply()
                return! loop newState

            | SelectLayerForSubscriber (subscriberId, rid, reply) ->
                // Apply to every simulcast subscription of this subscriber.
                let subscriptions =
                    state.Subscriptions
                    |> Map.map (fun _ subs ->
                        subs |> List.map (fun s ->
                            if s.SubscriberId = subscriberId then { s with TargetRid = rid } else s))
                reply.Reply()
                return! loop { state with Subscriptions = subscriptions }

            | SetSubscriberBitrate (subscriberId, bps, reply) ->
                subscriberEstimate.[subscriberId] <- bps
                reply.Reply()
                return! loop state

            | GetLayerSsrcs (trackId, reply) ->
                let ssrcs =
                    state.RidToSsrc |> Map.toList
                    |> List.choose (fun ((t, _), s) -> if t = trackId then Some s else None)
                    |> List.distinct
                reply.Reply(ssrcs)
                return! loop state

            | GetSourceBySsrc (ssrc, reply) ->
                let result =
                    state.SsrcToTrack
                    |> Map.tryFind ssrc
                    |> Option.bind (fun tid -> Map.tryFind tid state.Sources)
                reply.Reply(result)
                return! loop state

            | GetSourceByOutboundSsrc (ssrc, reply) ->
                let result =
                    state.Subscriptions
                    |> Map.toList
                    |> List.collect snd
                    |> List.tryFind (fun s -> s.OutboundSsrc = ssrc)
                    |> Option.bind (fun s -> Map.tryFind s.SourceTrackId state.Sources)
                reply.Reply(result)
                return! loop state

            | GetSubscribers (trackId, reply) ->
                let subs = Map.tryFind trackId state.Subscriptions |> Option.defaultValue []
                reply.Reply(subs)
                return! loop state

            | GetAllSources reply ->
                let sources = state.Sources |> Map.toList |> List.map snd
                reply.Reply(sources)
                return! loop state

            | SubscribeToAllSources (subscriberId, reply) ->
                // Subscribe this participant to all existing sources from OTHER participants
                let mutable newState = state
                for kvp in state.Sources do
                    let source = kvp.Value
                    if source.ParticipantId <> subscriberId then
                        // Check if already subscribed
                        let alreadySubscribed =
                            Map.tryFind source.TrackId newState.Subscriptions
                            |> Option.defaultValue []
                            |> List.exists (fun s -> s.SubscriberId = subscriberId)

                        if not alreadySubscribed then
                            let outboundSsrc = Ssrc.Create newState.NextOutboundSsrc
                            let sub = {
                                SourceTrackId = source.TrackId
                                SubscriberId = subscriberId
                                OutboundSsrc = outboundSsrc
                                PreferredLayer = None
                                TargetRid = None
                            }
                            let existing = Map.tryFind source.TrackId newState.Subscriptions |> Option.defaultValue []
                            newState <- {
                                newState with
                                    Subscriptions = Map.add source.TrackId (sub :: existing) newState.Subscriptions
                                    NextOutboundSsrc = newState.NextOutboundSsrc + 1u
                            }

                reply.Reply()
                return! loop newState

            | RemoveParticipant (participantId, reply) ->
                // Drop sources this participant published (unregisterSource also
                // clears their ssrc/rid maps + subscriptions to them).
                let ownedTrackIds =
                    state.Sources
                    |> Map.toList
                    |> List.choose (fun (tid, src) ->
                        if src.ParticipantId = participantId then Some tid else None)
                let afterSources =
                    ownedTrackIds
                    |> List.fold (fun st tid -> RouterState.unregisterSource tid st) state
                // Drop subscriptions where this participant was the subscriber.
                let prunedSubscriptions =
                    afterSources.Subscriptions
                    |> Map.map (fun _ subs ->
                        subs |> List.filter (fun s -> s.SubscriberId <> participantId))
                let newState =
                    { afterSources with
                        Subscriptions = prunedSubscriptions
                        Endpoints = Map.remove participantId afterSources.Endpoints }
                // Drop rewrite contexts for this subscriber and for tracks it published.
                for k in (rewriteCtxs.Keys
                          |> Seq.filter (fun (t, p) -> p = participantId || List.contains t ownedTrackIds)
                          |> Seq.toList) do
                    rewriteCtxs.Remove k |> ignore
                for k in (layerBytes.Keys |> Seq.filter (fun (t, _) -> List.contains t ownedTrackIds) |> Seq.toList) do
                    layerBytes.Remove k |> ignore
                subscriberEstimate.Remove participantId |> ignore
                reply.Reply()
                return! loop newState
        }
        loop RouterState.empty
    )

    member _.RegisterSource(source: TrackSource) =
        agent.PostAndAsyncReply(fun reply -> RegisterSource (source, reply))

    member _.UnregisterSource(trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> UnregisterSource (trackId, reply))

    member _.AddSubscription(sub: TrackSubscription) =
        agent.PostAndAsyncReply(fun reply -> AddSubscription (sub, reply))

    member _.RemoveSubscription(trackId: TrackId, subscriberId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> RemoveSubscription (trackId, subscriberId, reply))

    member _.RegisterEndpoint(endpoint: SubscriberEndpoint) =
        agent.PostAndAsyncReply(fun reply -> RegisterEndpoint (endpoint, reply))

    member _.UnregisterEndpoint(participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> UnregisterEndpoint (participantId, reply))

    member _.RoutePacket(ssrc: Ssrc, packet: RtpPacket) =
        agent.PostAndAsyncReply(fun reply -> RoutePacket (ssrc, packet, reply))

    member _.SetPreferredLayer(trackId: TrackId, participantId: ParticipantId, layer: SimulcastRid) =
        agent.PostAndAsyncReply(fun reply -> SetPreferredLayer (trackId, participantId, layer, reply))

    member _.RegisterLayer(trackId: TrackId, rid: string, ssrc: Ssrc) =
        agent.PostAndAsyncReply(fun reply -> RegisterLayer (trackId, rid, ssrc, reply))

    member _.SetLayerOrder(trackId: TrackId, order: string list) =
        agent.PostAndAsyncReply(fun reply -> SetLayerOrder (trackId, order, reply))

    member _.SelectLayerForSubscriber(subscriberId: ParticipantId, rid: string option) =
        agent.PostAndAsyncReply(fun reply -> SelectLayerForSubscriber (subscriberId, rid, reply))

    member _.SetSubscriberBitrate(subscriberId: ParticipantId, bps: float) =
        agent.PostAndAsyncReply(fun reply -> SetSubscriberBitrate (subscriberId, bps, reply))

    member _.GetLayerSsrcs(trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> GetLayerSsrcs (trackId, reply))

    /// Host wires this so the router can request a keyframe (PLI) on a layer's
    /// inbound SSRC when a subscriber switches to it.
    member _.SetKeyframeRequester(cb: Ssrc -> unit) =
        requestKeyframeRef := cb

    member _.GetSourceBySsrc(ssrc: Ssrc) =
        agent.PostAndAsyncReply(fun reply -> GetSourceBySsrc (ssrc, reply))

    member _.GetSourceByOutboundSsrc(ssrc: Ssrc) =
        agent.PostAndAsyncReply(fun reply -> GetSourceByOutboundSsrc (ssrc, reply))

    member _.GetSubscribers(trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> GetSubscribers (trackId, reply))

    member _.GetAllSources() =
        agent.PostAndAsyncReply(fun reply -> GetAllSources reply)

    member _.SubscribeToAllSources(subscriberId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> SubscribeToAllSources (subscriberId, reply))

    member _.RemoveParticipant(participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> RemoveParticipant (participantId, reply))
