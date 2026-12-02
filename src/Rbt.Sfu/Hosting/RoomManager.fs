namespace Rbt.Sfu.Hosting

open System
open System.Collections.Generic
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain
open Rbt.WebRtc.Peer
open Rbt.WebRtc.Congestion
open Rbt.WebRtc.Sdp
open Rbt.Sfu.Media
open Rbt.Sfu.Recording

type RoomMessage =
    | CreateRoom of RoomId * int * AsyncReplyChannel<Room>
    | GetRoom of RoomId * AsyncReplyChannel<Room option>
    | DeleteRoom of RoomId * AsyncReplyChannel<unit>
    | JoinRoom of RoomId * string * AsyncReplyChannel<Result<Participant, SfuError>>
    | LeaveRoom of RoomId * ParticipantId * AsyncReplyChannel<unit>
    | UpdateParticipant of RoomId * ParticipantId * (Participant -> Participant) * AsyncReplyChannel<Result<unit, SfuError>>
    | AddTrack of RoomId * ParticipantId * Rbt.Sfu.Domain.TrackInfo * AsyncReplyChannel<Result<unit, SfuError>>
    | RemoveTrack of RoomId * TrackId * AsyncReplyChannel<unit>
    | Subscribe of RoomId * ParticipantId * TrackId * AsyncReplyChannel<Result<Subscription, SfuError>>
    | Unsubscribe of RoomId * ParticipantId * TrackId * AsyncReplyChannel<unit>
    | AutoSubscribeOthers of RoomId * ParticipantId * TrackId * AsyncReplyChannel<unit>
    | GetAllRooms of AsyncReplyChannel<Room list>
    | EnableRecording of RoomId * AsyncReplyChannel<Result<unit, SfuError>>
    | DisableRecording of RoomId * AsyncReplyChannel<unit>

type RoomManager(mediaRouter: MediaRouter, recorder: Recorder) =
    let rooms = Dictionary<RoomId, Room>()
    let mutable nextSubscriberSsrc = 2000u
    let bandwidthEstimator = BandwidthEstimator()

    let agent = MailboxProcessor<RoomMessage>.Start(fun inbox ->
        let rec loop () = async {
            let! msg = inbox.Receive()
            match msg with
            | CreateRoom (roomId, maxParticipants, reply) ->
                let room = Room.create roomId maxParticipants
                rooms.[roomId] <- room
                reply.Reply(room)
                return! loop()

            | GetRoom (roomId, reply) ->
                let room =
                    match rooms.TryGetValue(roomId) with
                    | true, r -> Some r
                    | false, _ -> None
                reply.Reply(room)
                return! loop()

            | DeleteRoom (roomId, reply) ->
                rooms.Remove(roomId) |> ignore
                reply.Reply()
                return! loop()

            | JoinRoom (roomId, displayName, reply) ->
                match rooms.TryGetValue(roomId) with
                | false, _ ->
                    let room = Room.create roomId 5
                    rooms.[roomId] <- room
                    let participant = Participant.create displayName
                    match Room.addParticipant participant room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom
                        reply.Reply(Result.Ok participant)
                    | Result.Error e ->
                        reply.Reply(Result.Error e)
                | true, room ->
                    let participant = Participant.create displayName
                    match Room.addParticipant participant room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom
                        reply.Reply(Result.Ok participant)
                    | Result.Error e ->
                        reply.Reply(Result.Error e)
                return! loop()

            | LeaveRoom (roomId, participantId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    let newRoom = Room.removeParticipant participantId room
                    if newRoom.Participants.IsEmpty then
                        rooms.Remove(roomId) |> ignore
                    else
                        rooms.[roomId] <- newRoom
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | UpdateParticipant (roomId, participantId, updateFn, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    match Room.updateParticipant participantId updateFn room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom
                        reply.Reply(Result.Ok ())
                    | Result.Error e ->
                        reply.Reply(Result.Error e)
                | false, _ ->
                    reply.Reply(Result.Error (RoomNotFound roomId))
                return! loop()

            | AddTrack (roomId, participantId, track, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    match Room.updateParticipant participantId (Participant.addTrack track) room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom
                        reply.Reply(Result.Ok ())
                    | Result.Error e ->
                        reply.Reply(Result.Error e)
                | false, _ ->
                    reply.Reply(Result.Error (RoomNotFound roomId))
                return! loop()

            | RemoveTrack (roomId, trackId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    let newRoom =
                        room.Participants
                        |> Map.map (fun _ p -> Participant.removeTrack trackId p)
                        |> fun participants -> { room with Participants = participants }
                    rooms.[roomId] <- newRoom
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | Subscribe (roomId, participantId, trackId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    let ssrc = Ssrc.Create nextSubscriberSsrc
                    nextSubscriberSsrc <- nextSubscriberSsrc + 1u
                    let subscription = {
                        TrackId = trackId
                        SubscriberSsrc = ssrc
                        RequestedLayer = None
                    }
                    match Room.updateParticipant participantId (Participant.subscribe subscription) room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom

                        // Also register subscription with MediaRouter
                        let routerSub: TrackSubscription = {
                            SourceTrackId = trackId
                            SubscriberId = participantId
                            OutboundSsrc = ssrc
                            PreferredLayer = None
                            TargetRid = None
                        }
                        do! mediaRouter.AddSubscription(routerSub) |> Async.Ignore

                        reply.Reply(Result.Ok subscription)
                    | Result.Error e ->
                        reply.Reply(Result.Error e)
                | false, _ ->
                    reply.Reply(Result.Error (RoomNotFound roomId))
                return! loop()

            | Unsubscribe (roomId, participantId, trackId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    match Room.updateParticipant participantId (Participant.unsubscribe trackId) room with
                    | Result.Ok newRoom ->
                        rooms.[roomId] <- newRoom
                    | Result.Error _ -> ()
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | AutoSubscribeOthers (roomId, publisherPid, trackId, reply) ->
                // Subscribe all OTHER participants in the room to this track
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    for kvp in room.Participants do
                        let participant = kvp.Value
                        if participant.Id <> publisherPid then
                            // Create subscription for this participant
                            let ssrc = Ssrc.Create nextSubscriberSsrc
                            nextSubscriberSsrc <- nextSubscriberSsrc + 1u

                            let routerSub: TrackSubscription = {
                                SourceTrackId = trackId
                                SubscriberId = participant.Id
                                OutboundSsrc = ssrc
                                PreferredLayer = None
                                TargetRid = None
                            }
                            do! mediaRouter.AddSubscription(routerSub) |> Async.Ignore
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | GetAllRooms reply ->
                let list = rooms.Values |> Seq.toList
                reply.Reply(list)
                return! loop()

            | EnableRecording (roomId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    rooms.[roomId] <- Room.enableRecording room
                    reply.Reply(Result.Ok ())
                | false, _ ->
                    reply.Reply(Result.Error (RoomNotFound roomId))
                return! loop()

            | DisableRecording (roomId, reply) ->
                match rooms.TryGetValue(roomId) with
                | true, room ->
                    rooms.[roomId] <- Room.disableRecording room
                | false, _ -> ()
                reply.Reply()
                return! loop()
        }
        loop()
    )

    member _.CreateRoom(roomId: RoomId, maxParticipants: int) =
        agent.PostAndAsyncReply(fun reply -> CreateRoom (roomId, maxParticipants, reply))

    member _.GetRoom(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> GetRoom (roomId, reply))

    member _.DeleteRoom(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> DeleteRoom (roomId, reply))

    member _.JoinRoom(roomId: RoomId, displayName: string) =
        agent.PostAndAsyncReply(fun reply -> JoinRoom (roomId, displayName, reply))

    member _.LeaveRoom(roomId: RoomId, participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> LeaveRoom (roomId, participantId, reply))

    member _.UpdateParticipant(roomId: RoomId, participantId: ParticipantId, updateFn: Participant -> Participant) =
        agent.PostAndAsyncReply(fun reply -> UpdateParticipant (roomId, participantId, updateFn, reply))

    member _.AddTrack(roomId: RoomId, participantId: ParticipantId, track: Rbt.Sfu.Domain.TrackInfo) =
        agent.PostAndAsyncReply(fun reply -> AddTrack (roomId, participantId, track, reply))

    member _.RemoveTrack(roomId: RoomId, trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> RemoveTrack (roomId, trackId, reply))

    member _.Subscribe(roomId: RoomId, participantId: ParticipantId, trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> Subscribe (roomId, participantId, trackId, reply))

    member _.Unsubscribe(roomId: RoomId, participantId: ParticipantId, trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> Unsubscribe (roomId, participantId, trackId, reply))

    member _.AutoSubscribeOthers(roomId: RoomId, publisherPid: ParticipantId, trackId: TrackId) =
        agent.PostAndAsyncReply(fun reply -> AutoSubscribeOthers (roomId, publisherPid, trackId, reply))

    member _.GetAllRooms() =
        agent.PostAndAsyncReply(fun reply -> GetAllRooms reply)

    member _.EnableRecording(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> EnableRecording (roomId, reply))

    member _.DisableRecording(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> DisableRecording (roomId, reply))

    member _.MediaRouter = mediaRouter
    member _.Recorder = recorder
    member _.BandwidthEstimator = bandwidthEstimator
