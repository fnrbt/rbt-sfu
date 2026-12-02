namespace Rbt.Sfu.Recording

open System
open System.Collections.Generic
open System.IO
open System.Threading
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type RecordingState =
    | Idle
    | Recording
    | Stopped

type RecordingSession = {
    Id: Guid
    RoomId: RoomId
    StartTime: DateTimeOffset
    mutable EndTime: DateTimeOffset option
    mutable State: RecordingState
    OutputPath: string
    mutable Writer: WebmWriter option
}

type RecordingMessage =
    | StartRecording of RoomId * string * int * int * AsyncReplyChannel<Result<Guid, string>>
    | StopRecording of RoomId * AsyncReplyChannel<unit>
    | WriteVideoFrame of RoomId * byte array * int64 * bool * AsyncReplyChannel<unit>
    | WriteAudioFrame of RoomId * byte array * int64 * AsyncReplyChannel<unit>
    | GetSession of RoomId * AsyncReplyChannel<RecordingSession option>
    | ListSessions of AsyncReplyChannel<RecordingSession list>

type Recorder(outputDirectory: string) =
    let sessions = Dictionary<RoomId, RecordingSession>()

    do
        if not (Directory.Exists(outputDirectory)) then
            Directory.CreateDirectory(outputDirectory) |> ignore

    let agent = MailboxProcessor<RecordingMessage>.Start(fun inbox ->
        let rec loop () = async {
            let! msg = inbox.Receive()
            match msg with
            | StartRecording (roomId, codecId, width, height, reply) ->
                if sessions.ContainsKey(roomId) then
                    reply.Reply(Error "Recording already in progress")
                else
                    let sessionId = Guid.NewGuid()
                    let timestamp = DateTimeOffset.UtcNow.ToString("yyyyMMdd_HHmmss")
                    let filename = $"{roomId.Value}_{timestamp}.webm"
                    let outputPath = Path.Combine(outputDirectory, filename)

                    let config = {
                        VideoTrack = Some {
                            Width = width
                            Height = height
                            CodecId = codecId
                        }
                        AudioTrack = Some {
                            SampleRate = 48000.0
                            Channels = 2
                            CodecId = "A_OPUS"
                        }
                        OutputPath = outputPath
                    }

                    let writer = new WebmWriter(config)

                    let session = {
                        Id = sessionId
                        RoomId = roomId
                        StartTime = DateTimeOffset.UtcNow
                        EndTime = None
                        State = Recording
                        OutputPath = outputPath
                        Writer = Some writer
                    }

                    sessions.[roomId] <- session
                    reply.Reply(Ok sessionId)

                return! loop()

            | StopRecording (roomId, reply) ->
                match sessions.TryGetValue(roomId) with
                | true, session ->
                    session.State <- Stopped
                    session.EndTime <- Some DateTimeOffset.UtcNow
                    match session.Writer with
                    | Some writer ->
                        writer.Close()
                        session.Writer <- None
                    | None -> ()
                    sessions.Remove(roomId) |> ignore
                | false, _ -> ()
                reply.Reply()
                return! loop()

            | WriteVideoFrame (roomId, data, timestamp, keyframe, reply) ->
                match sessions.TryGetValue(roomId) with
                | true, session when session.State = Recording ->
                    match session.Writer with
                    | Some writer ->
                        writer.WriteVideoFrame(data, timestamp, keyframe)
                    | None -> ()
                | _ -> ()
                reply.Reply()
                return! loop()

            | WriteAudioFrame (roomId, data, timestamp, reply) ->
                match sessions.TryGetValue(roomId) with
                | true, session when session.State = Recording ->
                    match session.Writer with
                    | Some writer ->
                        writer.WriteAudioFrame(data, timestamp)
                    | None -> ()
                | _ -> ()
                reply.Reply()
                return! loop()

            | GetSession (roomId, reply) ->
                let session =
                    match sessions.TryGetValue(roomId) with
                    | true, s -> Some s
                    | false, _ -> None
                reply.Reply(session)
                return! loop()

            | ListSessions reply ->
                let list = sessions.Values |> Seq.toList
                reply.Reply(list)
                return! loop()
        }
        loop()
    )

    member _.StartRecording(roomId: RoomId, codecId: string, width: int, height: int) =
        agent.PostAndAsyncReply(fun reply -> StartRecording (roomId, codecId, width, height, reply))

    member _.StopRecording(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> StopRecording (roomId, reply))

    member _.WriteVideoFrame(roomId: RoomId, data: byte array, timestamp: int64, keyframe: bool) =
        agent.PostAndAsyncReply(fun reply -> WriteVideoFrame (roomId, data, timestamp, keyframe, reply))

    member _.WriteAudioFrame(roomId: RoomId, data: byte array, timestamp: int64) =
        agent.PostAndAsyncReply(fun reply -> WriteAudioFrame (roomId, data, timestamp, reply))

    member _.GetSession(roomId: RoomId) =
        agent.PostAndAsyncReply(fun reply -> GetSession (roomId, reply))

    member _.ListSessions() =
        agent.PostAndAsyncReply(fun reply -> ListSessions reply)

module IvfWriter =
    type IvfHeader = {
        Signature: byte array
        Version: uint16
        HeaderSize: uint16
        FourCC: byte array
        Width: uint16
        Height: uint16
        FrameRate: uint32
        TimeScale: uint32
        NumFrames: uint32
    }

    let createHeader codec width height =
        let fourcc =
            match codec with
            | VP8 -> "VP80"B
            | VP9 -> "VP90"B
            | _ -> "VP80"B
        {
            Signature = "DKIF"B
            Version = 0us
            HeaderSize = 32us
            FourCC = fourcc
            Width = uint16 width
            Height = uint16 height
            FrameRate = 30u
            TimeScale = 1u
            NumFrames = 0u
        }

    let writeHeader (header: IvfHeader) (stream: Stream) =
        stream.Write(header.Signature, 0, 4)

        let versionBytes = BitConverter.GetBytes(header.Version)
        stream.Write(versionBytes, 0, 2)

        let headerSizeBytes = BitConverter.GetBytes(header.HeaderSize)
        stream.Write(headerSizeBytes, 0, 2)

        stream.Write(header.FourCC, 0, 4)

        let widthBytes = BitConverter.GetBytes(header.Width)
        stream.Write(widthBytes, 0, 2)

        let heightBytes = BitConverter.GetBytes(header.Height)
        stream.Write(heightBytes, 0, 2)

        let frameRateBytes = BitConverter.GetBytes(header.FrameRate)
        stream.Write(frameRateBytes, 0, 4)

        let timeScaleBytes = BitConverter.GetBytes(header.TimeScale)
        stream.Write(timeScaleBytes, 0, 4)

        let numFramesBytes = BitConverter.GetBytes(header.NumFrames)
        stream.Write(numFramesBytes, 0, 4)

        stream.Write(Array.zeroCreate<byte> 4, 0, 4)

    let writeFrame (data: byte array) (timestamp: uint64) (stream: Stream) =
        let sizeBytes = BitConverter.GetBytes(uint32 data.Length)
        stream.Write(sizeBytes, 0, 4)

        let timestampBytes = BitConverter.GetBytes(timestamp)
        stream.Write(timestampBytes, 0, 8)

        stream.Write(data, 0, data.Length)

type IvfRecorder(outputPath: string, codec: Codec, width: int, height: int) =
    let stream = new FileStream(outputPath, FileMode.Create, FileAccess.Write)
    let header = IvfWriter.createHeader codec width height
    let mutable frameCount = 0u

    do
        IvfWriter.writeHeader header stream

    member _.WriteFrame(data: byte array, timestamp: uint64) =
        IvfWriter.writeFrame data timestamp stream
        frameCount <- frameCount + 1u

    member _.Close() =
        stream.Seek(24L, SeekOrigin.Begin) |> ignore
        let numFramesBytes = BitConverter.GetBytes(frameCount)
        stream.Write(numFramesBytes, 0, 4)
        stream.Close()

    interface IDisposable with
        member this.Dispose() = this.Close()
