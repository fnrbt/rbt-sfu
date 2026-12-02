namespace Rbt.Sfu.Domain

open System

[<Struct>]
type RoomId = RoomId of string
    with
    member this.Value = let (RoomId v) = this in v
    static member Create(value: string) = RoomId value

[<Struct>]
type ParticipantId = ParticipantId of Guid
    with
    member this.Value = let (ParticipantId v) = this in v
    static member Create() = ParticipantId(Guid.NewGuid())
    static member FromGuid(g: Guid) = ParticipantId g

[<Struct>]
type TrackId = TrackId of string
    with
    member this.Value = let (TrackId v) = this in v
    static member Create(value: string) = TrackId value

/// Room/participant level errors. Protocol-level errors live in Rbt.WebRtc.WebRtcError.
type SfuError =
    | RoomNotFound of RoomId
    | ParticipantNotFound of ParticipantId
    | TrackNotFound of TrackId
    | InvalidState of string
