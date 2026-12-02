namespace Rbt.Sfu.Recording

open System
open System.IO

module Ebml =
    let writeVint (value: uint64) (stream: Stream) =
        if value < 0x80UL then
            stream.WriteByte(byte (value ||| 0x80UL))
        elif value < 0x4000UL then
            stream.WriteByte(byte ((value >>> 8) ||| 0x40UL))
            stream.WriteByte(byte value)
        elif value < 0x200000UL then
            stream.WriteByte(byte ((value >>> 16) ||| 0x20UL))
            stream.WriteByte(byte (value >>> 8))
            stream.WriteByte(byte value)
        elif value < 0x10000000UL then
            stream.WriteByte(byte ((value >>> 24) ||| 0x10UL))
            stream.WriteByte(byte (value >>> 16))
            stream.WriteByte(byte (value >>> 8))
            stream.WriteByte(byte value)
        else
            stream.WriteByte(byte ((value >>> 32) ||| 0x08UL))
            stream.WriteByte(byte (value >>> 24))
            stream.WriteByte(byte (value >>> 16))
            stream.WriteByte(byte (value >>> 8))
            stream.WriteByte(byte value)

    let writeElementId (id: uint32) (stream: Stream) =
        if id < 0x80u then
            stream.WriteByte(byte id)
        elif id < 0x4000u then
            stream.WriteByte(byte (id >>> 8))
            stream.WriteByte(byte id)
        elif id < 0x200000u then
            stream.WriteByte(byte (id >>> 16))
            stream.WriteByte(byte (id >>> 8))
            stream.WriteByte(byte id)
        else
            stream.WriteByte(byte (id >>> 24))
            stream.WriteByte(byte (id >>> 16))
            stream.WriteByte(byte (id >>> 8))
            stream.WriteByte(byte id)

    let writeUint (value: uint64) (size: int) (stream: Stream) =
        for i in (size - 1) .. -1 .. 0 do
            stream.WriteByte(byte (value >>> (i * 8)))

    let writeFloat (value: float) (stream: Stream) =
        let bytes = BitConverter.GetBytes(value)
        if BitConverter.IsLittleEndian then
            Array.Reverse(bytes)
        stream.Write(bytes, 0, 8)

    let writeString (value: string) (stream: Stream) =
        let bytes = System.Text.Encoding.UTF8.GetBytes(value)
        stream.Write(bytes, 0, bytes.Length)

module WebmIds =
    let EBML = 0x1A45DFA3u
    let EBMLVersion = 0x4286u
    let EBMLReadVersion = 0x42F7u
    let EBMLMaxIDLength = 0x42F2u
    let EBMLMaxSizeLength = 0x42F3u
    let DocType = 0x4282u
    let DocTypeVersion = 0x4287u
    let DocTypeReadVersion = 0x4285u

    let Segment = 0x18538067u
    let SeekHead = 0x114D9B74u
    let Info = 0x1549A966u
    let TimecodeScale = 0x2AD7B1u
    let Duration = 0x4489u
    let MuxingApp = 0x4D80u
    let WritingApp = 0x5741u

    let Tracks = 0x1654AE6Bu
    let TrackEntry = 0xAEu
    let TrackNumber = 0xD7u
    let TrackUID = 0x73C5u
    let TrackType = 0x83u
    let CodecID = 0x86u
    let CodecPrivate = 0x63A2u

    let Video = 0xE0u
    let PixelWidth = 0xB0u
    let PixelHeight = 0xBAu

    let Audio = 0xE1u
    let SamplingFrequency = 0xB5u
    let Channels = 0x9Fu
    let BitDepth = 0x6264u

    let Cluster = 0x1F43B675u
    let Timecode = 0xE7u
    let SimpleBlock = 0xA3u

type VideoTrackConfig = {
    Width: int
    Height: int
    CodecId: string
}

type AudioTrackConfig = {
    SampleRate: float
    Channels: int
    CodecId: string
}

type WebmWriterConfig = {
    VideoTrack: VideoTrackConfig option
    AudioTrack: AudioTrackConfig option
    OutputPath: string
}

type WebmWriter(config: WebmWriterConfig) =
    let stream = new FileStream(config.OutputPath, FileMode.Create, FileAccess.Write)
    let mutable clusterStartTime = 0L
    let mutable clusterStartPos = 0L
    let mutable inCluster = false
    let mutable startTime = None

    let writeElement id size =
        Ebml.writeElementId id stream
        Ebml.writeVint (uint64 size) stream

    let writeUintElement id value size =
        writeElement id size
        Ebml.writeUint value size stream

    let writeStringElement id (value: string) =
        let bytes = System.Text.Encoding.UTF8.GetBytes(value)
        writeElement id bytes.Length
        stream.Write(bytes, 0, bytes.Length)

    let writeFloatElement id value =
        writeElement id 8
        Ebml.writeFloat value stream

    let writeBinaryElement id (data: byte array) =
        writeElement id data.Length
        stream.Write(data, 0, data.Length)

    let writeEbmlHeader () =
        use ms = new MemoryStream()
        let tempWrite id size =
            Ebml.writeElementId id ms
            Ebml.writeVint (uint64 size) ms

        tempWrite WebmIds.EBMLVersion 1
        Ebml.writeUint 1UL 1 ms

        tempWrite WebmIds.EBMLReadVersion 1
        Ebml.writeUint 1UL 1 ms

        tempWrite WebmIds.EBMLMaxIDLength 1
        Ebml.writeUint 4UL 1 ms

        tempWrite WebmIds.EBMLMaxSizeLength 1
        Ebml.writeUint 8UL 1 ms

        tempWrite WebmIds.DocType 4
        Ebml.writeString "webm" ms

        tempWrite WebmIds.DocTypeVersion 1
        Ebml.writeUint 4UL 1 ms

        tempWrite WebmIds.DocTypeReadVersion 1
        Ebml.writeUint 2UL 1 ms

        let ebmlData = ms.ToArray()
        writeElement WebmIds.EBML ebmlData.Length
        stream.Write(ebmlData, 0, ebmlData.Length)

    let writeSegmentInfo () =
        use ms = new MemoryStream()
        let tempWriteElement id size =
            Ebml.writeElementId id ms
            Ebml.writeVint (uint64 size) ms

        tempWriteElement WebmIds.TimecodeScale 4
        Ebml.writeUint 1000000UL 4 ms

        tempWriteElement WebmIds.MuxingApp 7
        Ebml.writeString "SFU/1.0" ms

        tempWriteElement WebmIds.WritingApp 7
        Ebml.writeString "SFU/1.0" ms

        let infoData = ms.ToArray()
        writeElement WebmIds.Info infoData.Length
        stream.Write(infoData, 0, infoData.Length)

    let writeTracks () =
        use ms = new MemoryStream()

        let mutable trackNum = 1uy

        match config.VideoTrack with
        | Some video ->
            use trackMs = new MemoryStream()

            Ebml.writeElementId WebmIds.TrackNumber trackMs
            Ebml.writeVint 1UL trackMs
            Ebml.writeUint (uint64 trackNum) 1 trackMs

            Ebml.writeElementId WebmIds.TrackUID trackMs
            Ebml.writeVint 8UL trackMs
            Ebml.writeUint (uint64 trackNum) 8 trackMs

            Ebml.writeElementId WebmIds.TrackType trackMs
            Ebml.writeVint 1UL trackMs
            Ebml.writeUint 1UL 1 trackMs

            let codecBytes = System.Text.Encoding.UTF8.GetBytes(video.CodecId)
            Ebml.writeElementId WebmIds.CodecID trackMs
            Ebml.writeVint (uint64 codecBytes.Length) trackMs
            trackMs.Write(codecBytes, 0, codecBytes.Length)

            use videoMs = new MemoryStream()
            Ebml.writeElementId WebmIds.PixelWidth videoMs
            Ebml.writeVint 2UL videoMs
            Ebml.writeUint (uint64 video.Width) 2 videoMs

            Ebml.writeElementId WebmIds.PixelHeight videoMs
            Ebml.writeVint 2UL videoMs
            Ebml.writeUint (uint64 video.Height) 2 videoMs

            let videoData = videoMs.ToArray()
            Ebml.writeElementId WebmIds.Video trackMs
            Ebml.writeVint (uint64 videoData.Length) trackMs
            trackMs.Write(videoData, 0, videoData.Length)

            let trackData = trackMs.ToArray()
            Ebml.writeElementId WebmIds.TrackEntry ms
            Ebml.writeVint (uint64 trackData.Length) ms
            ms.Write(trackData, 0, trackData.Length)

            trackNum <- trackNum + 1uy
        | None -> ()

        match config.AudioTrack with
        | Some audio ->
            use trackMs = new MemoryStream()

            Ebml.writeElementId WebmIds.TrackNumber trackMs
            Ebml.writeVint 1UL trackMs
            Ebml.writeUint (uint64 trackNum) 1 trackMs

            Ebml.writeElementId WebmIds.TrackUID trackMs
            Ebml.writeVint 8UL trackMs
            Ebml.writeUint (uint64 trackNum) 8 trackMs

            Ebml.writeElementId WebmIds.TrackType trackMs
            Ebml.writeVint 1UL trackMs
            Ebml.writeUint 2UL 1 trackMs

            let codecBytes = System.Text.Encoding.UTF8.GetBytes(audio.CodecId)
            Ebml.writeElementId WebmIds.CodecID trackMs
            Ebml.writeVint (uint64 codecBytes.Length) trackMs
            trackMs.Write(codecBytes, 0, codecBytes.Length)

            use audioMs = new MemoryStream()
            Ebml.writeElementId WebmIds.SamplingFrequency audioMs
            Ebml.writeVint 8UL audioMs
            Ebml.writeFloat audio.SampleRate audioMs

            Ebml.writeElementId WebmIds.Channels audioMs
            Ebml.writeVint 1UL audioMs
            Ebml.writeUint (uint64 audio.Channels) 1 audioMs

            let audioData = audioMs.ToArray()
            Ebml.writeElementId WebmIds.Audio trackMs
            Ebml.writeVint (uint64 audioData.Length) trackMs
            trackMs.Write(audioData, 0, audioData.Length)

            let trackData = trackMs.ToArray()
            Ebml.writeElementId WebmIds.TrackEntry ms
            Ebml.writeVint (uint64 trackData.Length) ms
            ms.Write(trackData, 0, trackData.Length)
        | None -> ()

        let tracksData = ms.ToArray()
        writeElement WebmIds.Tracks tracksData.Length
        stream.Write(tracksData, 0, tracksData.Length)

    let startCluster timestamp =
        if inCluster then
            ()
        else
            clusterStartPos <- stream.Position
            Ebml.writeElementId WebmIds.Cluster stream
            stream.WriteByte(0x01uy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)
            stream.WriteByte(0xFFuy)

            writeUintElement WebmIds.Timecode (uint64 timestamp) 4
            clusterStartTime <- timestamp
            inCluster <- true

    do
        writeEbmlHeader()
        Ebml.writeElementId WebmIds.Segment stream
        stream.WriteByte(0x01uy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)
        stream.WriteByte(0xFFuy)

        writeSegmentInfo()
        writeTracks()

    member _.WriteVideoFrame(data: byte array, timestamp: int64, keyframe: bool) =
        let ts =
            match startTime with
            | None ->
                startTime <- Some timestamp
                0L
            | Some st -> timestamp - st

        if not inCluster || ts - clusterStartTime > 30000L then
            startCluster ts

        let relativeTs = int16 (ts - clusterStartTime)
        let flags = if keyframe then 0x80uy else 0x00uy

        let trackNum = 1uy

        Ebml.writeElementId WebmIds.SimpleBlock stream
        Ebml.writeVint (uint64 (4 + data.Length)) stream
        stream.WriteByte(0x81uy)
        stream.WriteByte(byte (relativeTs >>> 8))
        stream.WriteByte(byte relativeTs)
        stream.WriteByte(flags)
        stream.Write(data, 0, data.Length)

    member _.WriteAudioFrame(data: byte array, timestamp: int64) =
        let ts =
            match startTime with
            | None ->
                startTime <- Some timestamp
                0L
            | Some st -> timestamp - st

        if not inCluster || ts - clusterStartTime > 30000L then
            startCluster ts

        let relativeTs = int16 (ts - clusterStartTime)
        let trackNum = if config.VideoTrack.IsSome then 2uy else 1uy

        Ebml.writeElementId WebmIds.SimpleBlock stream
        Ebml.writeVint (uint64 (4 + data.Length)) stream
        stream.WriteByte(0x80uy ||| trackNum)
        stream.WriteByte(byte (relativeTs >>> 8))
        stream.WriteByte(byte relativeTs)
        stream.WriteByte(0x80uy)
        stream.Write(data, 0, data.Length)

    member _.Close() =
        stream.Flush()
        stream.Close()

    interface IDisposable with
        member this.Dispose() = this.Close()
