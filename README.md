# Rbt.Sfu

A selective forwarding unit in F# (net10.0), built on [`rbt-webrtc`](../rbt-webrtc).
It was split out of the original `sfu` repository; all WebRTC transport code now
lives in `Rbt.WebRtc`.

## Layout

- `src/Rbt.Sfu` (package `Rbt.Sfu`)
  - `Rbt.Sfu.Domain`: rooms, participants, tracks, simulcast types
  - `Rbt.Sfu.Media`: `MediaRouter`, `SimulcastSelector`, per-participant `BandwidthEstimator`/`LayerPolicy`
  - `Rbt.Sfu.Recording`: WebM/IVF writers and recorder
  - `Rbt.Sfu.Signaling`: JSON signaling messages and WebSocket handler
  - `Rbt.Sfu.Hosting`: `RoomManager`, `PeerConnectionManager` (SFU policy over `WebRtcPeer`), ASP.NET Core wiring (`Hosting.addSfu`, `Hosting.mapSfu`)
- `src/Rbt.Sfu.Server`: the executable (Serilog, serves `web/` demo)
- `web/`: browser demo client; `docs/`: design notes (they still mention the old `Sfu.*` project/file names)
- `tests/`: xunit tests (layer policy)

## Dependency on rbt-webrtc

For now `src/Rbt.Sfu/Rbt.Sfu.fsproj` uses a `ProjectReference` to
`../../../rbt-webrtc/Rbt.WebRtc.fsproj`, so the two repos must be checked out side
by side. To switch to the package, replace that item with
`<PackageReference Include="Rbt.WebRtc" Version="0.1.0" />`.

## Run

```sh
dotnet run --project src/Rbt.Sfu.Server -c Release   # HTTP_PORT (default 8085), UDP port via SfuConfig env
dotnet build -c Release && dotnet test -c Release
```

## Gaps

- Not battle-tested at scale; no clustering/cascading, no authentication on signaling.
- Recording is VP8 WebM/IVF only.
- Inherits the limits of Rbt.WebRtc (no media engine, minimal SCTP, BouncyCastle DTLS).
- The original sfu browser/Playwright tests were not part of the source tree and are not carried over.
