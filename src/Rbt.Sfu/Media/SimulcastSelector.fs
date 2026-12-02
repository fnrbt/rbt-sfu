namespace Rbt.Sfu.Media

open System
open System.Collections.Generic
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type LayerInfo = {
    Rid: SimulcastRid
    Ssrc: Ssrc
    Width: int
    Height: int
    Bitrate: int
    Framerate: int
    Active: bool
    LastPacketTime: DateTimeOffset
}

type SimulcastTrackState = {
    TrackId: TrackId
    Layers: Map<SimulcastRid, LayerInfo>
    CurrentTargetLayer: Map<ParticipantId, SimulcastRid>
    CurrentActiveLayer: Map<ParticipantId, SimulcastRid>
    KeyframeRequested: Set<ParticipantId * SimulcastRid>
}

type SimulcastMessage =
    | RegisterLayer of TrackId * LayerInfo * AsyncReplyChannel<unit>
    | UnregisterTrack of TrackId * AsyncReplyChannel<unit>
    | UpdateLayerActivity of TrackId * SimulcastRid * bool * AsyncReplyChannel<unit>
    | SetTargetLayer of TrackId * ParticipantId * SimulcastRid * AsyncReplyChannel<bool>
    | OnKeyframe of TrackId * SimulcastRid * AsyncReplyChannel<ParticipantId list>
    | GetCurrentLayer of TrackId * ParticipantId * AsyncReplyChannel<SimulcastRid option>
    | GetBestLayer of TrackId * int * AsyncReplyChannel<SimulcastRid option>
    | MarkPacketReceived of TrackId * SimulcastRid * AsyncReplyChannel<unit>

type SimulcastSelector() =
    let tracks = Dictionary<TrackId, SimulcastTrackState>()

    let agent = MailboxProcessor<SimulcastMessage>.Start(fun inbox ->
        let rec loop () = async {
            let! msg = inbox.Receive()
            match msg with
            | RegisterLayer (trackId, layer, reply) ->
                let state =
                    match tracks.TryGetValue(trackId) with
                    | true, s -> s
                    | false, _ ->
                        {
                            TrackId = trackId
                            Layers = Map.empty
                            CurrentTargetLayer = Map.empty
                            CurrentActiveLayer = Map.empty
                            KeyframeRequested = Set.empty
                        }
                let newState = { state with Layers = Map.add layer.Rid layer state.Layers }
                tracks.[trackId] <- newState
                reply.Reply()
                return! loop()

            | UnregisterTrack (trackId, reply) ->
                tracks.Remove(trackId) |> ignore
                reply.Reply()
                return! loop()

            | UpdateLayerActivity (trackId, rid, active, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    match Map.tryFind rid state.Layers with
                    | Some layer ->
                        let updatedLayer = { layer with Active = active }
                        let newState = { state with Layers = Map.add rid updatedLayer state.Layers }
                        tracks.[trackId] <- newState
                    | None -> ()
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | SetTargetLayer (trackId, participantId, targetRid, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    let currentLayer =
                        Map.tryFind participantId state.CurrentActiveLayer
                        |> Option.defaultValue Low

                    if targetRid = currentLayer then
                        reply.Reply(false)
                    else
                        let newState =
                            { state with
                                CurrentTargetLayer = Map.add participantId targetRid state.CurrentTargetLayer
                                KeyframeRequested = Set.add (participantId, targetRid) state.KeyframeRequested }
                        tracks.[trackId] <- newState
                        reply.Reply(true)
                | false, _ ->
                    reply.Reply(false)
                return! loop()

            | OnKeyframe (trackId, rid, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    let readyParticipants =
                        state.KeyframeRequested
                        |> Set.filter (fun (_, r) -> r = rid)
                        |> Set.map fst
                        |> Set.toList

                    let newActiveLayer =
                        readyParticipants
                        |> List.fold (fun acc pid ->
                            Map.add pid rid acc) state.CurrentActiveLayer

                    let newKeyframeRequested =
                        state.KeyframeRequested
                        |> Set.filter (fun (pid, r) ->
                            not (List.contains pid readyParticipants && r = rid))

                    let newState =
                        { state with
                            CurrentActiveLayer = newActiveLayer
                            KeyframeRequested = newKeyframeRequested }
                    tracks.[trackId] <- newState
                    reply.Reply(readyParticipants)
                | false, _ ->
                    reply.Reply([])
                return! loop()

            | GetCurrentLayer (trackId, participantId, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    let layer = Map.tryFind participantId state.CurrentActiveLayer
                    reply.Reply(layer)
                | false, _ ->
                    reply.Reply(None)
                return! loop()

            | GetBestLayer (trackId, targetBitrate, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    let best =
                        state.Layers
                        |> Map.toList
                        |> List.map snd
                        |> List.filter (fun l -> l.Active && l.Bitrate <= targetBitrate)
                        |> List.sortByDescending (fun l -> l.Bitrate)
                        |> List.tryHead
                        |> Option.map (fun l -> l.Rid)
                        |> Option.orElseWith (fun () ->
                            state.Layers
                            |> Map.toList
                            |> List.map snd
                            |> List.filter (fun l -> l.Active)
                            |> List.sortBy (fun l -> l.Bitrate)
                            |> List.tryHead
                            |> Option.map (fun l -> l.Rid))
                    reply.Reply(best)
                | false, _ ->
                    reply.Reply(None)
                return! loop()

            | MarkPacketReceived (trackId, rid, reply) ->
                match tracks.TryGetValue(trackId) with
                | true, state ->
                    match Map.tryFind rid state.Layers with
                    | Some layer ->
                        let updatedLayer = { layer with LastPacketTime = DateTimeOffset.UtcNow }
                        let newState = { state with Layers = Map.add rid updatedLayer state.Layers }
                        tracks.[trackId] <- newState
                    | None -> ()
                | false, _ -> ()
                reply.Reply()
                return! loop()
        }
        loop()
    )

    member _.RegisterLayer(trackId: TrackId, layer: LayerInfo) =
        agent.PostAndAsyncReply(fun reply -> RegisterLayer (trackId, layer, reply))

    member _.UnregisterTrack(trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> UnregisterTrack (trackId, reply))

    member _.UpdateLayerActivity(trackId: TrackId, rid: SimulcastRid, active: bool) =
        agent.PostAndAsyncReply(fun reply -> UpdateLayerActivity (trackId, rid, active, reply))

    member _.SetTargetLayer(trackId: TrackId, participantId: ParticipantId, rid: SimulcastRid) =
        agent.PostAndAsyncReply(fun reply -> SetTargetLayer (trackId, participantId, rid, reply))

    member _.OnKeyframe(trackId: TrackId, rid: SimulcastRid) =
        agent.PostAndAsyncReply(fun reply -> OnKeyframe (trackId, rid, reply))

    member _.GetCurrentLayer(trackId: TrackId, participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> GetCurrentLayer (trackId, participantId, reply))

    member _.GetBestLayer(trackId: TrackId, targetBitrate: int) =
        agent.PostAndAsyncReply(fun reply -> GetBestLayer (trackId, targetBitrate, reply))

    member _.MarkPacketReceived(trackId: TrackId, rid: SimulcastRid) =
        agent.PostAndAsyncReply(fun reply -> MarkPacketReceived (trackId, rid, reply))
