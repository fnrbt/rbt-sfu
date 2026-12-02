namespace Rbt.Sfu.Hosting

open System
open System.IO
open System.Net
open System.Threading
open System.Threading.Tasks
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Http
open Microsoft.AspNetCore.Routing
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.FileProviders
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain
open Rbt.WebRtc.Peer
open Rbt.WebRtc.Congestion
open Rbt.WebRtc.Sdp
open Rbt.Sfu.Signaling
open Rbt.WebRtc.Transport
open Rbt.Sfu.Media
open Rbt.Sfu.Recording
open Rbt.WebRtc.Dtls
open Rbt.WebRtc.Turn

/// Configuration for hosting the SFU.
///
/// The HTTP listener is the host's responsibility — this module only adds
/// services and maps the signaling endpoint. UDP transport runs alongside
/// in its own listener and uses `UdpPort`; that port must be reachable from
/// peers (typically a routable host port, not behind a strict NAT).
type SfuConfig = {
    /// Local UDP port for SRTP/STUN/DTLS media. Default 10000.
    UdpPort: int
    /// Address advertised in ICE candidates. None = first non-loopback IPv4.
    ServerIp: string option
    /// Directory for recorder output. None = "recordings" under cwd.
    RecordingDir: string option
    /// ICE servers to advertise to clients. Use this for STUN/TURN
    /// fallback when clients are on UDP-blocked networks. The SFU does
    /// not run a TURN server itself — provide an external coturn (or
    /// similar) endpoint here.
    ///
    /// Resolved per call-join so the host can source it from dynamic
    /// config (e.g. an admin-editable setting) without restarting the
    /// SFU. The SFU stays stateless — it just invokes this thunk.
    IceServers: unit -> Rbt.Sfu.Signaling.IceServerInfo list
    /// Additional direct host candidates to advertise for a specific
    /// signaling connection and SFU room key. Embedders can use this for
    /// scoped private-network paths (for example a workspace-gated candidate endpoint).
    ExtraHostCandidates: HttpContext -> string -> Task<(string * int) list>
}

module SfuConfig =
    let defaults : SfuConfig = {
        UdpPort = 10000
        ServerIp = None
        RecordingDir = None
        IceServers = fun () -> []
        ExtraHostCandidates = fun _ _ -> Task.FromResult([])
    }

    /// Parse a single ICE server spec from a string form:
    ///   "stun:host:port"
    ///   "turn:host:port[?transport=udp|tcp][|user|cred]"
    /// Multiple servers are separated by `;`.
    let parseIceServers (spec: string) : Rbt.Sfu.Signaling.IceServerInfo list =
        spec.Split([| ';' |], StringSplitOptions.RemoveEmptyEntries)
        |> Array.map (fun raw ->
            let parts = raw.Trim().Split('|')
            let urls = parts.[0].Split(',') |> Array.map (fun s -> s.Trim()) |> Array.toList
            let username = if parts.Length > 1 && parts.[1] <> "" then Some parts.[1] else None
            let credential = if parts.Length > 2 && parts.[2] <> "" then Some parts.[2] else None
            { Urls = urls; Username = username; Credential = credential })
        |> Array.toList

    /// Reads:
    ///   SFU_UDP_PORT
    ///   SFU_SERVER_IP
    ///   SFU_RECORDING_DIR
    ///   SFU_ICE_SERVERS  (e.g. "stun:stun.l.google.com:19302;turn:turn.example.com:3478|user|pass")
    let fromEnv () : SfuConfig =
        let envOpt name =
            match Environment.GetEnvironmentVariable(name) with
            | null | "" -> None
            | v -> Some v
        let udpPort =
            envOpt "SFU_UDP_PORT"
            |> Option.bind (fun v -> match Int32.TryParse v with true, n -> Some n | _ -> None)
            |> Option.defaultValue defaults.UdpPort
        let iceServers =
            envOpt "SFU_ICE_SERVERS"
            |> Option.map parseIceServers
            |> Option.defaultValue []
        {
            UdpPort = udpPort
            ServerIp = envOpt "SFU_SERVER_IP"
            RecordingDir = envOpt "SFU_RECORDING_DIR"
            IceServers = fun () -> iceServers
            ExtraHostCandidates = defaults.ExtraHostCandidates
        }

/// Picks a usable TURN server out of the ICE-server config: an entry with
/// a username + credential and a `turn:` (UDP-preferred) URL, resolved to
/// an IP endpoint. None when no TURN server is configured.
module private TurnSetup =
    let parseTurnServer (servers: Rbt.Sfu.Signaling.IceServerInfo list) : (IPEndPoint * string * string) option =
        servers
        |> List.tryPick (fun s ->
            match s.Username, s.Credential with
            | Some user, Some cred ->
                let turnUrls = s.Urls |> List.filter (fun u -> u.StartsWith("turn:"))
                let chosen =
                    turnUrls |> List.tryFind (fun u -> u.Contains("transport=udp"))
                    |> Option.orElse (List.tryHead turnUrls)
                match chosen with
                | Some url ->
                    let body = url.Substring(5).Split('?').[0]   // strip "turn:" and "?transport=..."
                    let lastColon = body.LastIndexOf(':')
                    if lastColon > 0 then
                        let host = body.Substring(0, lastColon)
                        match System.Int32.TryParse(body.Substring(lastColon + 1)) with
                        | true, port ->
                            try
                                Dns.GetHostAddresses(host)
                                |> Array.tryFind (fun a -> a.AddressFamily = Sockets.AddressFamily.InterNetwork)
                                |> Option.map (fun ip -> IPEndPoint(ip, port), user, cred)
                            with _ -> None
                        | _ -> None
                    else None
                | None -> None
            | _ -> None)

/// Long-lived SFU runtime objects, owned by the DI container.
///
/// `IDisposable` so that container shutdown tears down the UDP transport
/// and the mux loop cleanly.
type SfuRuntime(
    transport: UdpTransport,
    transportMux: TransportMux,
    mediaRouter: MediaRouter,
    recorder: Recorder,
    roomManager: RoomManager,
    peerConnectionManager: PeerConnectionManager,
    signalingHandler: SignalingHandler,
    certificate: DtlsCertificate,
    iceServers: unit -> Rbt.Sfu.Signaling.IceServerInfo list,
    extraHostCandidates: HttpContext -> string -> Task<(string * int) list>) =

    let mutable turnClient : TurnClient option = None

    member _.Transport = transport
    member _.TransportMux = transportMux
    member _.MediaRouter = mediaRouter
    member _.Recorder = recorder
    member _.RoomManager = roomManager
    member _.PeerConnectionManager = peerConnectionManager
    member _.SignalingHandler = signalingHandler
    member _.Certificate = certificate
    member _.IceServers = iceServers
    member _.ExtraHostCandidates = extraHostCandidates
    member _.TurnClient = turnClient

    /// Set up TURN, if configured. Called after the host has started (so
    /// the IceServers thunk can reach the DB) and after the mux receive
    /// loop is running (so Allocate responses are delivered). Reads the
    /// ICE config once, allocates a relay in the background, and wires
    /// the relay into the transport/mux/peer-manager.
    member _.InitTurn() =
        try
            match TurnSetup.parseTurnServer (iceServers ()) with
            | Some (server, user, pass) ->
                let tc =
                    new TurnClient(server, user, pass,
                                   fun bytes -> transport.SendAsync(bytes, server, CancellationToken.None) |> ignore)
                turnClient <- Some tc
                peerConnectionManager.TurnClient <- Some tc
                transportMux.TurnClient <- Some tc
                transport.TurnRoute <-
                    (fun data ep ->
                        if tc.IsRelayPeer ep then Some (tc.Wrap(ep, data), tc.TurnServer)
                        else None)
                printfn "[Hosting] TURN configured (%A) — allocating relay..." server
                Async.Start(async {
                    let! ok = tc.Start()
                    if not ok then
                        printfn "[Hosting] TURN allocation failed; SFU advertises host candidate only"
                })
            | None ->
                printfn "[Hosting] no TURN server in ICE config; SFU advertises host candidate only"
        with ex ->
            printfn "[Hosting] TURN setup error: %s" ex.Message

    interface IDisposable with
        member _.Dispose() =
            try (match turnClient with Some tc -> (tc :> IDisposable).Dispose() | None -> ()) with _ -> ()
            try (transportMux :> IDisposable).Dispose() with _ -> ()
            try (transport :> IDisposable).Dispose() with _ -> ()

/// Wires room/peer/recording manager events into the signaling handler.
/// Mirrors the standalone server's behavior so any signaling op routes
/// through the same code path embedded or not.
type internal SfuSignalingCallback(
    roomManager: RoomManager,
    peerConnectionManager: PeerConnectionManager,
    getSignalingHandler: unit -> SignalingHandler,
    iceServers: unit -> Rbt.Sfu.Signaling.IceServerInfo list,
    extraHostCandidates: HttpContext -> string -> Task<(string * int) list>) =

    interface ISignalingCallback with
        member _.OnJoin(_, join) = task {
            let roomId = RoomId.Create join.RoomId
            let! result = roomManager.JoinRoom(roomId, join.DisplayName)
            match result with
            | Result.Ok participant ->
                let _ = peerConnectionManager.CreateConnection(participant.Id, roomId)
                let! roomOpt = roomManager.GetRoom(roomId)
                let participants =
                    match roomOpt with
                    | Some room ->
                        room.Participants
                        |> Map.toList
                        |> List.filter (fun (pid, _) -> pid <> participant.Id)
                        |> List.map (fun (_, p) ->
                            {
                                Rbt.Sfu.Signaling.ParticipantInfo.Id = p.Id.Value.ToString()
                                DisplayName = p.DisplayName
                                IsSharing = p.IsSharing
                                Tracks =
                                    p.PublishedTracks
                                    |> Map.toList
                                    |> List.map (fun (_, t) ->
                                        {
                                            Rbt.Sfu.Signaling.TrackInfo.TrackId = t.Id.Value
                                            Kind = match t.Kind with Audio -> "audio" | Video -> "video" | Application -> "application"
                                            ParticipantId = t.ParticipantId.Value.ToString()
                                            Simulcast = t.SimulcastRid.IsSome
                                        })
                            })
                    | None -> []
                do! getSignalingHandler().BroadcastToRoom(
                    roomId,
                    ParticipantJoinedMsg {
                        Participant = {
                            Rbt.Sfu.Signaling.ParticipantInfo.Id = participant.Id.Value.ToString()
                            DisplayName = participant.DisplayName
                            IsSharing = false
                            Tracks = []
                        }
                    },
                    Some participant.Id)
                return Result.Ok {
                    ParticipantId = participant.Id.Value.ToString()
                    RoomId = join.RoomId
                    IceServers = iceServers ()
                    Participants = participants
                }
            | Result.Error e ->
                return Result.Error { Code = 500; Message = $"Failed to join room: {e}" }
        }

        member _.OnLeave(conn) = task {
            match conn.ParticipantId, conn.RoomId with
            | Some pid, Some rid ->
                do! roomManager.LeaveRoom(rid, pid)
                // Drop the participant's media-router state (endpoint, published
                // sources, subscriptions) so the router stops forwarding to a
                // dead endpoint and doesn't accumulate stale state.
                do! roomManager.MediaRouter.RemoveParticipant(pid)
                peerConnectionManager.RemoveConnection(pid)
                do! getSignalingHandler().BroadcastToRoom(
                    rid,
                    ParticipantLeftMsg { ParticipantId = pid.Value.ToString() },
                    None)
            | _ -> ()
        }

        member _.OnOffer(conn, offer) = task {
            match conn.ParticipantId with
            | Some pid ->
                let roomKey =
                    conn.RoomId
                    |> Option.map (fun rid -> rid.Value)
                    |> Option.defaultValue ""
                let! extraCandidates =
                    try extraHostCandidates conn.HttpContext roomKey
                    with _ -> Task.FromResult([])
                match peerConnectionManager.GenerateSdpAnswer(pid, offer.Sdp, extraCandidates) with
                | Some answer ->
                    // After (re)negotiation, nudge publishers for keyframes so this
                    // peer's possibly newly-added recv m-lines decode promptly. Delay
                    // briefly so the client has applied the answer (activated the
                    // transceivers) before the forwarded keyframe arrives.
                    Async.Start(async {
                        do! Async.Sleep 400
                        do! peerConnectionManager.RequestKeyframesForSubscriber(pid) |> Async.AwaitTask
                    })
                    return Result.Ok { Sdp = answer }
                | None -> return Result.Error { Code = 500; Message = "Failed to generate answer" }
            | None ->
                return Result.Error { Code = 400; Message = "Not joined" }
        }

        member _.OnAnswer(_, _) = task { () }

        member _.OnIceCandidate(_, ice) = task {
            // Trickled ICE candidate. Browsers use mDNS host candidates and
            // trickle their real (srflx/relay) candidates after the offer,
            // so the offer SDP alone rarely has a usable peer IP. When a
            // trickled candidate carries a real IPv4 address, install a
            // TURN permission for it — otherwise the TURN server drops this
            // peer's connectivity checks to our relay and ICE never
            // connects.
            match peerConnectionManager.TurnClient with
            | Some tc ->
                let parts = ice.Candidate.Candidate.Split(' ')
                if parts.Length >= 5 then
                    match System.Net.IPAddress.TryParse(parts.[4]) with
                    | true, ip when ip.AddressFamily = Sockets.AddressFamily.InterNetwork ->
                        printfn "[Hosting] trickled candidate %A — permitting on TURN relay" ip
                        tc.PermitPeers [ ip ]
                    | _ -> ()
            | None -> ()
        }

        member _.OnSubscribe(conn, sub) = task {
            match conn.ParticipantId, conn.RoomId with
            | Some pid, Some rid ->
                let trackId = TrackId.Create sub.TrackId
                let! result = roomManager.Subscribe(rid, pid, trackId)
                match result with
                | Result.Ok _ -> return Result.Ok ()
                | Result.Error e -> return Result.Error { Code = 500; Message = $"Failed to subscribe: {e}" }
            | _ ->
                return Result.Error { Code = 400; Message = "Not joined" }
        }

        member _.OnUnsubscribe(conn, unsub) = task {
            match conn.ParticipantId, conn.RoomId with
            | Some pid, Some rid ->
                let trackId = TrackId.Create unsub.TrackId
                do! roomManager.Unsubscribe(rid, pid, trackId)
            | _ -> ()
        }

        member _.OnSetLayer(conn, msg) = task {
            match conn.ParticipantId with
            | Some pid ->
                // Empty / "auto" means follow the highest available layer.
                let rid =
                    if System.String.IsNullOrWhiteSpace msg.Layer || msg.Layer = "auto"
                    then None else Some msg.Layer
                do! roomManager.MediaRouter.SelectLayerForSubscriber(pid, rid)
            | None -> ()
        }

        member _.OnStartRecording(conn) = task {
            match conn.RoomId with
            | Some rid ->
                let! result = roomManager.Recorder.StartRecording(rid, "V_VP8", 1280, 720)
                match result with
                | Result.Ok _ ->
                    do! roomManager.EnableRecording(rid) |> Async.Ignore
                    return Result.Ok ()
                | Result.Error msg -> return Result.Error { Code = 500; Message = msg }
            | None ->
                return Result.Error { Code = 400; Message = "Not joined" }
        }

        member _.OnStopRecording(conn) = task {
            match conn.RoomId with
            | Some rid ->
                do! roomManager.Recorder.StopRecording(rid)
                do! roomManager.DisableRecording(rid)
            | None -> ()
        }

        member _.OnSetSharing(conn, req) = task {
            match conn.ParticipantId, conn.RoomId with
            | Some pid, Some rid ->
                let! _ = roomManager.UpdateParticipant(rid, pid, Participant.setSharing req.IsSharing)
                do! getSignalingHandler().BroadcastToRoom(
                    rid,
                    ParticipantSharingUpdatedMsg {
                        ParticipantId = pid.Value.ToString()
                        IsSharing = req.IsSharing
                    },
                    None)
            | _ -> ()
        }

/// Starts the UDP transport mux alongside the ASP.NET host so packet
/// processing begins when the host starts and stops on shutdown.
type internal SfuTransportLifetime(runtime: SfuRuntime, logger: ILogger<SfuTransportLifetime>) =
    interface IHostedService with
        member _.StartAsync(_: CancellationToken) =
            logger.LogInformation("Starting SFU UDP transport mux")
            runtime.TransportMux.Start()
            runtime.InitTurn()
            Task.CompletedTask
        member _.StopAsync(_: CancellationToken) =
            logger.LogInformation("Stopping SFU UDP transport mux")
            (runtime :> IDisposable).Dispose()
            Task.CompletedTask

module Hosting =
    /// All non-loopback IPv4 unicast addresses on up interfaces. Used to decide
    /// whether the advertised `serverIp` is one of our own interfaces and can
    /// therefore be used as the UDP bind address (see binding rationale in
    /// createRuntime).
    let private localIPv4Addresses () : string list =
        try
            System.Net.NetworkInformation.NetworkInterface.GetAllNetworkInterfaces()
            |> Array.filter (fun ni -> ni.OperationalStatus = System.Net.NetworkInformation.OperationalStatus.Up)
            |> Array.collect (fun ni -> ni.GetIPProperties().UnicastAddresses |> Seq.toArray)
            |> Array.map (fun ua -> ua.Address)
            |> Array.filter (fun a ->
                a.AddressFamily = Sockets.AddressFamily.InterNetwork
                && not (IPAddress.IsLoopback a))
            |> Array.map (fun a -> a.ToString())
            |> Array.distinct
            |> Array.toList
        with _ -> []

    let private firstIPv4 () =
        localIPv4Addresses ()
        |> List.tryHead
        |> Option.defaultValue "127.0.0.1"

    /// Build the long-lived SFU runtime. Caller owns disposal (typically
    /// the DI container, via `addSfu`).
    let createRuntime (config: SfuConfig) : SfuRuntime =
        let serverIp = config.ServerIp |> Option.defaultWith firstIPv4
        let certificate = DtlsCertificate.generateSelfSigned()

        // Bind the media socket to the advertised `serverIp` when it is one of
        // our own interface addresses. On a multi-homed host a 0.0.0.0-bound
        // socket replies to the browser with whatever source IP the OS picks
        // for the route — which can differ from the single advertised
        // candidate. The browser then discards the STUN response (its source
        // doesn't match the address it sent to, RFC 8445 §7.2.5.2.1) and ICE
        // hangs at "checking". Binding to serverIp forces every reply to
        // egress from the advertised address, so all candidate pairs are
        // source-consistent. Falls back to 0.0.0.0 when serverIp is not a
        // local address (e.g. a NAT/public IP configured for a cloud deploy).
        let bindAddress =
            match IPAddress.TryParse serverIp with
            | true, ip when List.contains serverIp (localIPv4Addresses ()) -> ip
            | _ -> IPAddress.Any
        let transport =
            new UdpTransport({ UdpTransportConfig.defaultConfig config.UdpPort with BindAddress = bindAddress })
        let mediaRouter = MediaRouter()
        let recorder = Recorder(config.RecordingDir |> Option.defaultValue "recordings")
        let roomManager = RoomManager(mediaRouter, recorder)

        let signalingHandlerRef : SignalingHandler option ref = ref None
        let peerConnectionManager = PeerConnectionManager(roomManager, transport, certificate, serverIp, config.UdpPort)

        // Let the router request keyframes (PLI) on a layer's inbound SSRC when a
        // subscriber switches to it. Fire-and-forget so the router agent doesn't
        // block on the manager (which posts back to the same agent).
        mediaRouter.SetKeyframeRequester(fun ssrc -> peerConnectionManager.RequestKeyframe(ssrc) |> ignore)

        let muxHandler = {
            OnStun = fun data endpoint -> peerConnectionManager.HandleStunPacket(data, endpoint)
            OnDtls = fun data endpoint -> peerConnectionManager.HandleDtlsPacket(data, endpoint)
            OnSrtp = fun data endpoint -> peerConnectionManager.HandleSrtpPacket(data, endpoint)
            OnSrtcp = fun data endpoint -> peerConnectionManager.HandleSrtcpPacket(data, endpoint)
        }
        let transportMux = new TransportMux(transport, muxHandler)

        let getSignalingHandler () =
            match !signalingHandlerRef with
            | Some h -> h
            | None -> failwith "SignalingHandler not initialized"

        let callback =
            SfuSignalingCallback(roomManager, peerConnectionManager, getSignalingHandler, config.IceServers, config.ExtraHostCandidates)
            :> ISignalingCallback
        let signalingHandler = SignalingHandler(callback)
        signalingHandlerRef := Some signalingHandler

        // Deliver track→participant mappings (which participant owns each
        // forwarded recv m-line) to subscribers so they can label tiles.
        peerConnectionManager.TrackMappingSender <-
            fun subscriberId mid ownerParticipantId kind ->
                getSignalingHandler().SendTo(
                    subscriberId,
                    TrackMappingMsg { Mid = mid; ParticipantId = ownerParticipantId; Kind = kind })
                |> ignore

        // Announce each newly-published source to the rest of the room so every
        // subscriber allocates a recv m-line for it (covers screen-share = a 2nd
        // video from one participant).
        peerConnectionManager.TrackPublishedNotifier <-
            fun roomId ownerParticipantId trackId kind ->
                getSignalingHandler().BroadcastToRoom(
                    roomId,
                    TrackPublishedMsg { Track = { TrackId = trackId; Kind = kind; ParticipantId = ownerParticipantId.Value.ToString(); Simulcast = false } },
                    Some ownerParticipantId)
                |> ignore

        // Periodic REMB feedback to publishers (bandwidth signalling upstream).
        peerConnectionManager.StartFeedbackLoop()

        SfuRuntime(transport, transportMux, mediaRouter, recorder, roomManager,
                   peerConnectionManager, signalingHandler, certificate, config.IceServers, config.ExtraHostCandidates)

    /// Register SFU services in the DI container. The runtime is a
    /// singleton; the transport mux starts/stops with the host.
    let addSfu (services: IServiceCollection) (config: SfuConfig) : IServiceCollection =
        let runtime = createRuntime config
        services.AddSingleton<SfuRuntime>(runtime) |> ignore
        services.AddHostedService<SfuTransportLifetime>() |> ignore
        services

    /// Map the SFU signaling WebSocket endpoint.
    /// `path` is the URL path (e.g. "/ws" or "/sfu/ws").
    /// Host must call `app.UseWebSockets()` separately.
    let mapSfu (app: IEndpointRouteBuilder) (path: string) : unit =
        let handler =
            RequestDelegate(fun (ctx: HttpContext) ->
                task {
                    if ctx.WebSockets.IsWebSocketRequest then
                        let runtime = ctx.RequestServices.GetRequiredService<SfuRuntime>()
                        let! ws = ctx.WebSockets.AcceptWebSocketAsync()
                        do! runtime.SignalingHandler.HandleConnection(ctx, ws)
                    else
                        ctx.Response.StatusCode <- 400
                } :> Task)
        app.Map(path, handler) |> ignore

    /// Map the SFU's bundled demo page (web/index.html, web/app.js) under
    /// a path prefix. Useful for the standalone server; embedders usually
    /// skip this.
    let mapBundledDemo (app: IApplicationBuilder) : unit =
        let webPath = Path.Combine(AppContext.BaseDirectory, "web")
        if Directory.Exists(webPath) then
            app.UseStaticFiles(
                StaticFileOptions(
                    FileProvider = new PhysicalFileProvider(webPath),
                    RequestPath = PathString.Empty
                )) |> ignore
