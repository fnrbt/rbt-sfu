namespace Rbt.Sfu.Domain

open System
open Rbt.WebRtc
open System.Net

type TrackInfo = {
    Id: TrackId
    Kind: MediaKind
    Ssrc: Ssrc
    RtxSsrc: Ssrc option
    Codec: Codec
    SimulcastRid: string option
    ParticipantId: ParticipantId
    /// Optional publisher-supplied source tag, e.g. "camera" or "screen".
    /// Set via the SetTrackSource signaling message; opaque to the SFU,
    /// echoed in TrackInfo broadcasts so receivers can label/distinguish
    /// streams without heuristics.
    Source: string option
}

type Subscription = {
    TrackId: TrackId
    SubscriberSsrc: Ssrc
    RequestedLayer: int option
}

type ParticipantState =
    | Connecting
    | Connected
    | Disconnected

type Participant = {
    Id: ParticipantId
    DisplayName: string
    State: ParticipantState
    RemoteEndpoint: IPEndPoint option
    PublishedTracks: Map<TrackId, TrackInfo>
    Subscriptions: Map<TrackId, Subscription>
    IceCredentials: IceCredentials option
    DtlsFingerprint: DtlsFingerprint option
    SrtpKeysEstablished: bool
    /// True while this participant has a screen-share track active.
    /// Set explicitly via signaling (SetParticipantSharing); the SFU
    /// just relays this to other peers so they can label/correlate
    /// incoming streams.
    IsSharing: bool
}

module Participant =
    let create name =
        {
            Id = ParticipantId.Create()
            DisplayName = name
            State = Connecting
            RemoteEndpoint = None
            PublishedTracks = Map.empty
            Subscriptions = Map.empty
            IceCredentials = None
            DtlsFingerprint = None
            SrtpKeysEstablished = false
            IsSharing = false
        }

    let setSharing isSharing participant =
        { participant with IsSharing = isSharing }

    let addTrack (track: TrackInfo) (participant: Participant) =
        { participant with
            PublishedTracks = Map.add track.Id track participant.PublishedTracks }

    let removeTrack trackId participant =
        { participant with
            PublishedTracks = Map.remove trackId participant.PublishedTracks }

    let subscribe subscription participant =
        { participant with
            Subscriptions = Map.add subscription.TrackId subscription participant.Subscriptions }

    let unsubscribe trackId participant =
        { participant with
            Subscriptions = Map.remove trackId participant.Subscriptions }

    let setConnected endpoint participant =
        { participant with
            State = Connected
            RemoteEndpoint = Some endpoint }

    let setIceCredentials creds participant =
        { participant with IceCredentials = Some creds }

    let setDtlsFingerprint fp participant =
        { participant with DtlsFingerprint = Some fp }

    let markSrtpEstablished participant =
        { participant with SrtpKeysEstablished = true }

type RoomState =
    | Active
    | Closing
    | Closed

type Room = {
    Id: RoomId
    State: RoomState
    Participants: Map<ParticipantId, Participant>
    MaxParticipants: int
    CreatedAt: DateTimeOffset
    RecordingEnabled: bool
}

module Room =
    let create id maxParticipants =
        {
            Id = id
            State = Active
            Participants = Map.empty
            MaxParticipants = maxParticipants
            CreatedAt = DateTimeOffset.UtcNow
            RecordingEnabled = false
        }

    let addParticipant (participant: Participant) (room: Room) =
        if room.Participants.Count >= room.MaxParticipants then
            Error (SfuError.InvalidState "Room is full")
        else
            Ok { room with
                    Participants = Map.add participant.Id participant room.Participants }

    let removeParticipant participantId room =
        { room with
            Participants = Map.remove participantId room.Participants }

    let updateParticipant participantId f room =
        match Map.tryFind participantId room.Participants with
        | None -> Error (ParticipantNotFound participantId)
        | Some p ->
            Ok { room with
                    Participants = Map.add participantId (f p) room.Participants }

    let getParticipant participantId room =
        Map.tryFind participantId room.Participants
        |> Option.map Ok
        |> Option.defaultValue (Error (ParticipantNotFound participantId))

    let findParticipantByEndpoint endpoint room =
        room.Participants
        |> Map.toSeq
        |> Seq.tryFind (fun (_, p) -> p.RemoteEndpoint = Some endpoint)
        |> Option.map snd

    let findTrackBySsrc ssrc room =
        room.Participants
        |> Map.toSeq
        |> Seq.collect (fun (_, p) ->
            p.PublishedTracks
            |> Map.toSeq
            |> Seq.map (fun (_, t) -> (p, t)))
        |> Seq.tryFind (fun (_, t) -> t.Ssrc = ssrc || t.RtxSsrc = Some ssrc)

    let getAllTracks room =
        room.Participants
        |> Map.toSeq
        |> Seq.collect (fun (_, p) -> p.PublishedTracks |> Map.toSeq |> Seq.map snd)
        |> Seq.toList

    let getSubscribersForTrack trackId room =
        room.Participants
        |> Map.toSeq
        |> Seq.filter (fun (_, p) -> Map.containsKey trackId p.Subscriptions)
        |> Seq.map snd
        |> Seq.toList

    let enableRecording room =
        { room with RecordingEnabled = true }

    let disableRecording room =
        { room with RecordingEnabled = false }

    let close room =
        { room with State = Closed }
