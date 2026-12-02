namespace Rbt.Sfu.Signaling

open System
open System.IO
open System.Net.WebSockets
open System.Text
open System.Threading
open System.Threading.Tasks
open Microsoft.AspNetCore.Http
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type SignalingConnection = {
    Id: Guid
    WebSocket: WebSocket
    HttpContext: HttpContext
    ParticipantId: ParticipantId option
    RoomId: RoomId option
}

type SignalingEvent =
    | Connected of SignalingConnection
    | Disconnected of Guid
    | MessageReceived of Guid * ClientMessage

type ISignalingCallback =
    abstract member OnJoin: SignalingConnection * JoinMessage -> Task<Result<WelcomeMessage, ErrorMessage>>
    abstract member OnLeave: SignalingConnection -> Task<unit>
    abstract member OnOffer: SignalingConnection * OfferMessage -> Task<Result<AnswerMessage, ErrorMessage>>
    abstract member OnAnswer: SignalingConnection * AnswerMessage -> Task<unit>
    abstract member OnIceCandidate: SignalingConnection * IceCandidateMessage -> Task<unit>
    abstract member OnSubscribe: SignalingConnection * SubscribeMessage -> Task<Result<unit, ErrorMessage>>
    abstract member OnUnsubscribe: SignalingConnection * UnsubscribeMessage -> Task<unit>
    abstract member OnSetLayer: SignalingConnection * SetLayerMessage -> Task<unit>
    abstract member OnStartRecording: SignalingConnection -> Task<Result<unit, ErrorMessage>>
    abstract member OnStopRecording: SignalingConnection -> Task<unit>
    abstract member OnSetSharing: SignalingConnection * SetSharingMessage -> Task<unit>

type SignalingHandler(callback: ISignalingCallback) =
    let connections = System.Collections.Concurrent.ConcurrentDictionary<Guid, SignalingConnection>()

    let sendMessage (conn: SignalingConnection) (msg: ServerMessage) = task {
        if conn.WebSocket.State = WebSocketState.Open then
            let json = MessageCodec.serializeServerMessage msg
            let bytes = Encoding.UTF8.GetBytes(json)
            do! conn.WebSocket.SendAsync(
                ArraySegment(bytes),
                WebSocketMessageType.Text,
                true,
                CancellationToken.None)
    }

    let receiveMessage (conn: SignalingConnection) (ct: CancellationToken) = task {
        let buffer = Array.zeroCreate<byte> 8192
        use payload = new MemoryStream()
        let mutable result: WebSocketReceiveResult = null
        let mutable messageComplete = false

        while not messageComplete && conn.WebSocket.State = WebSocketState.Open do
            let! r = conn.WebSocket.ReceiveAsync(ArraySegment(buffer), ct)
            result <- r
            if r.Count > 0 then
                payload.Write(buffer, 0, r.Count)
            messageComplete <- r.EndOfMessage

        if result <> null && result.MessageType = WebSocketMessageType.Close then
            return None
        elif payload.Length > 0L then
            let json = Encoding.UTF8.GetString(payload.ToArray())
            match MessageCodec.parseClientMessage json with
            | Result.Ok msg -> return Some msg
            | Result.Error _ -> return None
        else
            return None
    }

    member _.HandleConnection(context: HttpContext, webSocket: WebSocket) = task {
        let connId = Guid.NewGuid()
        let mutable conn = {
            Id = connId
            WebSocket = webSocket
            HttpContext = context
            ParticipantId = None
            RoomId = None
        }
        connections.TryAdd(connId, conn) |> ignore

        try
            let ct = context.RequestAborted
            while webSocket.State = WebSocketState.Open && not ct.IsCancellationRequested do
                match! receiveMessage conn ct with
                | None ->
                    if webSocket.State = WebSocketState.Open then
                        do! webSocket.CloseAsync(
                            WebSocketCloseStatus.NormalClosure,
                            "Closing",
                            CancellationToken.None)
                | Some msg ->
                    match msg with
                    | JoinRoom join ->
                        match! callback.OnJoin(conn, join) with
                        | Result.Ok welcome ->
                            conn <- { conn with
                                        ParticipantId = Some (ParticipantId.FromGuid(Guid.Parse(welcome.ParticipantId)))
                                        RoomId = Some (RoomId.Create(welcome.RoomId)) }
                            connections.[connId] <- conn
                            do! sendMessage conn (WelcomeMsg welcome)
                        | Result.Error err ->
                            do! sendMessage conn (ErrorMsg err)

                    | LeaveRoom ->
                        do! callback.OnLeave(conn)

                    | ClientOffer offer ->
                        match! callback.OnOffer(conn, offer) with
                        | Result.Ok answer ->
                            do! sendMessage conn (ServerAnswer answer)
                        | Result.Error err ->
                            do! sendMessage conn (ErrorMsg err)

                    | ClientAnswer answer ->
                        do! callback.OnAnswer(conn, answer)

                    | ClientIceCandidate ice ->
                        do! callback.OnIceCandidate(conn, ice)

                    | SubscribeTrack sub ->
                        match! callback.OnSubscribe(conn, sub) with
                        | Result.Ok () -> ()
                        | Result.Error err ->
                            do! sendMessage conn (ErrorMsg err)

                    | UnsubscribeTrack unsub ->
                        do! callback.OnUnsubscribe(conn, unsub)

                    | SetLayerRequest layer ->
                        do! callback.OnSetLayer(conn, layer)

                    | StartRecordingRequest ->
                        match! callback.OnStartRecording(conn) with
                        | Result.Ok () ->
                            do! sendMessage conn RecordingStartedMsg
                        | Result.Error err ->
                            do! sendMessage conn (ErrorMsg err)

                    | StopRecordingRequest ->
                        do! callback.OnStopRecording(conn)
                        do! sendMessage conn RecordingStoppedMsg

                    | SetSharingRequest req ->
                        do! callback.OnSetSharing(conn, req)

        finally
            callback.OnLeave(conn).Wait()
            connections.TryRemove(connId) |> ignore
    }

    member _.BroadcastToRoom(roomId: RoomId, msg: ServerMessage, except: ParticipantId option) = task {
        for kvp in connections do
            let conn = kvp.Value
            match conn.RoomId, conn.ParticipantId with
            | Some rid, Some pid when rid = roomId ->
                match except with
                | Some exceptId when exceptId = pid -> ()
                | _ -> do! sendMessage conn msg
            | _ -> ()
    }

    member _.SendTo(participantId: ParticipantId, msg: ServerMessage) = task {
        for kvp in connections do
            let conn = kvp.Value
            match conn.ParticipantId with
            | Some pid when pid = participantId ->
                do! sendMessage conn msg
            | _ -> ()
    }

    member _.GetConnection(participantId: ParticipantId) =
        connections
        |> Seq.tryFind (fun kvp -> kvp.Value.ParticipantId = Some participantId)
        |> Option.map (fun kvp -> kvp.Value)
