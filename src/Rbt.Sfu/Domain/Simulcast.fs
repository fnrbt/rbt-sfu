namespace Rbt.Sfu.Domain

open Rbt.WebRtc

type SimulcastRid =
    | Low
    | Medium
    | High

module SimulcastRid =
    let fromString = function
        | "q" | "l" | "low" -> Some Low
        | "h" | "m" | "medium" -> Some Medium
        | "f" | "h" | "high" -> Some High
        | _ -> None

    let toString = function
        | Low -> "l"
        | Medium -> "m"
        | High -> "h"

    let toIndex = function
        | Low -> 0
        | Medium -> 1
        | High -> 2

    let fromIndex = function
        | 0 -> Low
        | 1 -> Medium
        | _ -> High

type QualityLayer = {
    Rid: SimulcastRid
    Ssrc: Ssrc
    Width: int
    Height: int
    Bitrate: int
    Framerate: int
    Active: bool
}

type SimulcastTrack = {
    TrackId: TrackId
    Layers: QualityLayer list
    CurrentLayer: SimulcastRid
}

module SimulcastTrack =
    let create trackId layers =
        let sortedLayers = layers |> List.sortBy (fun l -> SimulcastRid.toIndex l.Rid)
        let currentLayer =
            sortedLayers
            |> List.tryFind (fun l -> l.Active)
            |> Option.map (fun l -> l.Rid)
            |> Option.defaultValue High
        {
            TrackId = trackId
            Layers = sortedLayers
            CurrentLayer = currentLayer
        }

    let getLayer rid track =
        track.Layers |> List.tryFind (fun l -> l.Rid = rid)

    let getCurrentLayer track =
        getLayer track.CurrentLayer track

    let setCurrentLayer rid track =
        { track with CurrentLayer = rid }

    let updateLayerActive rid active track =
        { track with
            Layers =
                track.Layers
                |> List.map (fun l ->
                    if l.Rid = rid then { l with Active = active } else l) }

    let getActiveLayers track =
        track.Layers |> List.filter (fun l -> l.Active)

    let getBestActiveLayer targetBitrate track =
        track.Layers
        |> List.filter (fun l -> l.Active && l.Bitrate <= targetBitrate)
        |> List.sortByDescending (fun l -> l.Bitrate)
        |> List.tryHead
        |> Option.defaultWith (fun () ->
            track.Layers
            |> List.filter (fun l -> l.Active)
            |> List.sortBy (fun l -> l.Bitrate)
            |> List.head)

type LayerSelection = {
    ParticipantId: ParticipantId
    TrackId: TrackId
    TargetLayer: SimulcastRid
    CurrentLayer: SimulcastRid
    TransitionPending: bool
}

module LayerSelection =
    let create participantId trackId initialLayer =
        {
            ParticipantId = participantId
            TrackId = trackId
            TargetLayer = initialLayer
            CurrentLayer = initialLayer
            TransitionPending = false
        }

    let requestLayer rid selection =
        if rid = selection.CurrentLayer then
            selection
        else
            { selection with
                TargetLayer = rid
                TransitionPending = true }

    let confirmTransition selection =
        { selection with
            CurrentLayer = selection.TargetLayer
            TransitionPending = false }

    let cancelTransition selection =
        { selection with
            TargetLayer = selection.CurrentLayer
            TransitionPending = false }

type BandwidthEstimate = {
    ParticipantId: ParticipantId
    EstimatedBitrate: int64
    LastUpdated: System.DateTimeOffset
    PacketLoss: float
    Rtt: int
}

module BandwidthEstimate =
    let create participantId =
        {
            ParticipantId = participantId
            EstimatedBitrate = 2_500_000L
            LastUpdated = System.DateTimeOffset.UtcNow
            PacketLoss = 0.0
            Rtt = 0
        }

    let update bitrate loss rtt estimate =
        { estimate with
            EstimatedBitrate = bitrate
            PacketLoss = loss
            Rtt = rtt
            LastUpdated = System.DateTimeOffset.UtcNow }

    let selectLayerForBitrate availableLayers estimate =
        let targetBitrate = int (float estimate.EstimatedBitrate * 0.9)
        availableLayers
        |> List.filter (fun (layer: QualityLayer) -> layer.Active && layer.Bitrate <= targetBitrate)
        |> List.sortByDescending (fun l -> l.Bitrate)
        |> List.tryHead
        |> Option.map (fun l -> l.Rid)
        |> Option.defaultValue Low
