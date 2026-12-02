namespace Rbt.Sfu.Server

open System
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Hosting
open Microsoft.AspNetCore.Http
open Microsoft.Extensions.Hosting
open Serilog
open Rbt.WebRtc
open Rbt.Sfu.Hosting

module Program =
    let private configureLogging () =
        Log.Logger <-
            LoggerConfiguration()
                .MinimumLevel.Information()
                .WriteTo.Console()
                .CreateLogger()
        // Forward Rbt.WebRtc library logging into Serilog.
        WebRtcLog.sink <- fun level msg ->
            match level with
            | LogLevel.Debug -> Log.Debug("{WebRtc}", msg)
            | LogLevel.Information -> Log.Information("{WebRtc}", msg)
            | LogLevel.Warning -> Log.Warning("{WebRtc}", msg)
            | LogLevel.Error -> Log.Error("{WebRtc}", msg)

    [<EntryPoint>]
    let main args =
        configureLogging()

        let httpPort =
            match Environment.GetEnvironmentVariable("HTTP_PORT") with
            | null | "" -> 8085
            | port -> int port
        let config = SfuConfig.fromEnv()

        Log.Information("Starting SFU server (HTTP {HttpPort}, UDP {UdpPort})", httpPort, config.UdpPort)

        let builder = WebApplication.CreateBuilder(args)
        builder.WebHost.UseUrls($"http://0.0.0.0:{httpPort}") |> ignore
        builder.Host.UseSerilog() |> ignore

        Hosting.addSfu builder.Services config |> ignore

        let app = builder.Build()

        app.UseWebSockets() |> ignore
        Hosting.mapBundledDemo app
        Hosting.mapSfu app "/ws"
        app.MapGet("/", Func<_>(fun () -> Results.Redirect("/index.html"))) |> ignore
        app.MapGet("/health", Func<_>(fun () -> Results.Ok({| status = "ok" |}))) |> ignore

        app.Run()
        0
