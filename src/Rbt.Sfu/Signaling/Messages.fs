namespace Rbt.Sfu.Signaling

open System
open System.Text.Json
open System.Text.Json.Serialization
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type ClientMessageType =
    | Join
    | Leave
    | Offer
    | Answer
    | IceCandidate
    | Subscribe
    | Unsubscribe
    | SetLayer
    | StartRecording
    | StopRecording
    | SetSharing

type ServerMessageType =
    | Welcome
    | ParticipantJoined
    | ParticipantLeft
    | TrackPublished
    | TrackUnpublished
    | Offer
    | Answer
    | IceCandidate
    | Error
    | RecordingStarted
    | RecordingStopped
    | ParticipantSharingUpdated

type IceCandidateInfo = {
    Candidate: string
    SdpMid: string option
    SdpMLineIndex: int option
}

type TrackInfo = {
    TrackId: string
    Kind: string
    ParticipantId: string
    Simulcast: bool
}

type JoinMessage = {
    RoomId: string
    DisplayName: string
}

type OfferMessage = {
    Sdp: string
}

type AnswerMessage = {
    Sdp: string
}

type IceCandidateMessage = {
    Candidate: IceCandidateInfo
}

type SubscribeMessage = {
    TrackId: string
    PreferredLayer: string option
}

type UnsubscribeMessage = {
    TrackId: string
}

type SetLayerMessage = {
    TrackId: string
    Layer: string
}

type IceServerInfo = {
    /// One or more STUN/TURN URLs, e.g. "stun:stun.l.google.com:19302"
    /// or "turn:turn.example.com:3478?transport=udp".
    Urls: string list
    Username: string option
    Credential: string option
}

type WelcomeMessage = {
    ParticipantId: string
    RoomId: string
    IceServers: IceServerInfo list
    Participants: ParticipantInfo list
}

and ParticipantInfo = {
    Id: string
    DisplayName: string
    Tracks: TrackInfo list
    /// True while this participant is sharing their screen. Set/cleared
    /// via SetSharing client messages and broadcast back through
    /// ParticipantSharingUpdated. Receivers use this together with their
    /// own stream-arrival ordering to label remote screen-share tiles.
    IsSharing: bool
}

type ParticipantJoinedMessage = {
    Participant: ParticipantInfo
}

type ParticipantLeftMessage = {
    ParticipantId: string
}

type TrackPublishedMessage = {
    Track: TrackInfo
}

type TrackUnpublishedMessage = {
    TrackId: string
    ParticipantId: string
}

type SetSharingMessage = {
    IsSharing: bool
}

type ParticipantSharingUpdatedMessage = {
    ParticipantId: string
    IsSharing: bool
}

/// Tells a subscriber which participant owns the track the SFU is forwarding on
/// a given recv m-line (mid). The SFU pins each forwarded source to a recv
/// m-line; without this the client can't attribute a remote stream to a person
/// and mislabels tiles. Sent when the SFU first forwards that source.
type TrackMappingMessage = {
    Mid: string
    ParticipantId: string
    Kind: string
}

type ErrorMessage = {
    Code: int
    Message: string
}

type ClientMessage =
    | JoinRoom of JoinMessage
    | LeaveRoom
    | ClientOffer of OfferMessage
    | ClientAnswer of AnswerMessage
    | ClientIceCandidate of IceCandidateMessage
    | SubscribeTrack of SubscribeMessage
    | UnsubscribeTrack of UnsubscribeMessage
    | SetLayerRequest of SetLayerMessage
    | StartRecordingRequest
    | StopRecordingRequest
    | SetSharingRequest of SetSharingMessage

type ServerMessage =
    | WelcomeMsg of WelcomeMessage
    | ParticipantJoinedMsg of ParticipantJoinedMessage
    | ParticipantLeftMsg of ParticipantLeftMessage
    | TrackPublishedMsg of TrackPublishedMessage
    | TrackUnpublishedMsg of TrackUnpublishedMessage
    | ServerOffer of OfferMessage
    | ServerAnswer of AnswerMessage
    | ServerIceCandidate of IceCandidateMessage
    | ErrorMsg of ErrorMessage
    | RecordingStartedMsg
    | ParticipantSharingUpdatedMsg of ParticipantSharingUpdatedMessage
    | RecordingStoppedMsg
    | TrackMappingMsg of TrackMappingMessage

module MessageCodec =
    let private options =
        let opts = JsonSerializerOptions()
        opts.PropertyNamingPolicy <- JsonNamingPolicy.CamelCase
        opts.DefaultIgnoreCondition <- JsonIgnoreCondition.WhenWritingNull
        opts

    let private tryGetProperty (elem: JsonElement) (name: string) : JsonElement option =
        let mutable value = Unchecked.defaultof<JsonElement>
        if elem.TryGetProperty(name, &value) then Some value else None

    let parseClientMessage (json: string) : Result<ClientMessage, string> =
        try
            use doc = JsonDocument.Parse(json)
            let root = doc.RootElement

            let msgType =
                match tryGetProperty root "type" with
                | Some t -> t.GetString()
                | None -> ""

            match msgType with
            | "join" ->
                let roomId = root.GetProperty("roomId").GetString()
                let displayName = root.GetProperty("displayName").GetString()
                Ok (JoinRoom { RoomId = roomId; DisplayName = displayName })

            | "leave" ->
                Ok LeaveRoom

            | "offer" ->
                let sdp = root.GetProperty("sdp").GetString()
                Ok (ClientOffer { Sdp = sdp })

            | "answer" ->
                let sdp = root.GetProperty("sdp").GetString()
                Ok (ClientAnswer { Sdp = sdp })

            | "iceCandidate" ->
                let candElem = root.GetProperty("candidate")
                let candidate = candElem.GetProperty("candidate").GetString()
                let sdpMid =
                    tryGetProperty candElem "sdpMid"
                    |> Option.map (fun e -> e.GetString())
                let sdpMLineIndex =
                    tryGetProperty candElem "sdpMLineIndex"
                    |> Option.map (fun e -> e.GetInt32())
                Ok (ClientIceCandidate {
                    Candidate = {
                        Candidate = candidate
                        SdpMid = sdpMid
                        SdpMLineIndex = sdpMLineIndex
                    }
                })

            | "subscribe" ->
                let trackId = root.GetProperty("trackId").GetString()
                let preferredLayer =
                    tryGetProperty root "preferredLayer"
                    |> Option.map (fun e -> e.GetString())
                Ok (SubscribeTrack { TrackId = trackId; PreferredLayer = preferredLayer })

            | "unsubscribe" ->
                let trackId = root.GetProperty("trackId").GetString()
                Ok (UnsubscribeTrack { TrackId = trackId })

            | "setLayer" ->
                let trackId = root.GetProperty("trackId").GetString()
                let layer = root.GetProperty("layer").GetString()
                Ok (SetLayerRequest { TrackId = trackId; Layer = layer })

            | "startRecording" ->
                Ok StartRecordingRequest

            | "stopRecording" ->
                Ok StopRecordingRequest

            | "setSharing" ->
                let isSharing = root.GetProperty("isSharing").GetBoolean()
                Ok (SetSharingRequest { IsSharing = isSharing })

            | other ->
                Result.Error $"Unknown message type: {other}"

        with ex ->
            Result.Error $"Failed to parse message: {ex.Message}"

    let serializeServerMessage (msg: ServerMessage) : string =
        let obj =
            match msg with
            | WelcomeMsg welcome ->
                {|
                    ``type`` = "welcome"
                    participantId = welcome.ParticipantId
                    roomId = welcome.RoomId
                    iceServers = welcome.IceServers
                    participants = welcome.Participants
                |}
                |> box

            | ParticipantJoinedMsg joined ->
                {| ``type`` = "participantJoined"; participant = joined.Participant |}
                |> box

            | ParticipantLeftMsg left ->
                {| ``type`` = "participantLeft"; participantId = left.ParticipantId |}
                |> box

            | TrackPublishedMsg published ->
                {| ``type`` = "trackPublished"; track = published.Track |}
                |> box

            | TrackUnpublishedMsg unpublished ->
                {|
                    ``type`` = "trackUnpublished"
                    trackId = unpublished.TrackId
                    participantId = unpublished.ParticipantId
                |}
                |> box

            | ServerOffer offer ->
                {| ``type`` = "offer"; sdp = offer.Sdp |}
                |> box

            | ServerAnswer answer ->
                {| ``type`` = "answer"; sdp = answer.Sdp |}
                |> box

            | ServerIceCandidate ice ->
                {| ``type`` = "iceCandidate"; candidate = ice.Candidate |}
                |> box

            | ErrorMsg error ->
                {| ``type`` = "error"; code = error.Code; message = error.Message |}
                |> box

            | RecordingStartedMsg ->
                {| ``type`` = "recordingStarted" |}
                |> box

            | RecordingStoppedMsg ->
                {| ``type`` = "recordingStopped" |}
                |> box

            | ParticipantSharingUpdatedMsg upd ->
                {|
                    ``type`` = "participantSharingUpdated"
                    participantId = upd.ParticipantId
                    isSharing = upd.IsSharing
                |}
                |> box

            | TrackMappingMsg m ->
                {|
                    ``type`` = "trackMapping"
                    mid = m.Mid
                    participantId = m.ParticipantId
                    kind = m.Kind
                |}
                |> box

        JsonSerializer.Serialize(obj, options)
