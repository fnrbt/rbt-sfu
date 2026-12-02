namespace Rbt.Sfu.Media

open System
open System.Collections.Generic
open Rbt.WebRtc
open Rbt.WebRtc.Rtp
open Rbt.Sfu.Domain

type PacketInfo = {
    SequenceNumber: uint16
    Size: int
    ReceivedAt: DateTimeOffset
    TransportSeq: uint16 option
}

type BandwidthSample = {
    Timestamp: DateTimeOffset
    Bitrate: int64
    PacketLoss: float
    Jitter: float
}

type ParticipantBandwidth = {
    ParticipantId: ParticipantId
    Samples: BandwidthSample list
    CurrentEstimate: int64
    LastRtt: int
    LastPacketLoss: float
}

type BandwidthMessage =
    | RecordPacket of ParticipantId * PacketInfo * AsyncReplyChannel<unit>
    | RecordRtcpFeedback of ParticipantId * int64 * float * int * AsyncReplyChannel<unit>
    | GetEstimate of ParticipantId * AsyncReplyChannel<int64>
    | GetAllEstimates of AsyncReplyChannel<Map<ParticipantId, int64>>
    | Reset of ParticipantId * AsyncReplyChannel<unit>

type BandwidthEstimator() =
    let participants = Dictionary<ParticipantId, ParticipantBandwidth>()
    let packetHistory = Dictionary<ParticipantId, PacketInfo list>()

    let defaultEstimate = 2_500_000L
    let maxHistorySize = 100
    let maxSamples = 20

    let calculateBitrate (packets: PacketInfo list) =
        if packets.Length < 2 then
            defaultEstimate
        else
            let sorted = packets |> List.sortBy (fun p -> p.ReceivedAt)
            let first = sorted.Head
            let last = sorted |> List.last
            let duration = (last.ReceivedAt - first.ReceivedAt).TotalSeconds

            if duration < 0.1 then
                defaultEstimate
            else
                let totalBytes = packets |> List.sumBy (fun p -> p.Size)
                int64 (float totalBytes * 8.0 / duration)

    let calculatePacketLoss (packets: PacketInfo list) =
        if packets.Length < 2 then
            0.0
        else
            let sorted =
                packets
                |> List.sortBy (fun p -> p.SequenceNumber)

            let first = sorted.Head.SequenceNumber
            let last = (sorted |> List.last).SequenceNumber

            let expected =
                if last >= first then
                    int last - int first + 1
                else
                    int last + 65536 - int first + 1

            let received = packets.Length
            let lost = expected - received
            if expected > 0 then float lost / float expected else 0.0

    let agent = MailboxProcessor<BandwidthMessage>.Start(fun inbox ->
        let rec loop () = async {
            let! msg = inbox.Receive()
            match msg with
            | RecordPacket (participantId, packet, reply) ->
                let history =
                    match packetHistory.TryGetValue(participantId) with
                    | true, h -> h
                    | false, _ -> []

                let newHistory =
                    (packet :: history)
                    |> List.truncate maxHistorySize

                packetHistory.[participantId] <- newHistory

                let oneSecondAgo = DateTimeOffset.UtcNow.AddSeconds(-1.0)
                let recentPackets =
                    newHistory
                    |> List.filter (fun p -> p.ReceivedAt > oneSecondAgo)

                let bitrate = calculateBitrate recentPackets
                let loss = calculatePacketLoss recentPackets

                let state =
                    match participants.TryGetValue(participantId) with
                    | true, s -> s
                    | false, _ ->
                        {
                            ParticipantId = participantId
                            Samples = []
                            CurrentEstimate = defaultEstimate
                            LastRtt = 0
                            LastPacketLoss = 0.0
                        }

                let sample = {
                    Timestamp = DateTimeOffset.UtcNow
                    Bitrate = bitrate
                    PacketLoss = loss
                    Jitter = 0.0
                }

                let newSamples =
                    (sample :: state.Samples)
                    |> List.truncate maxSamples

                let avgBitrate =
                    if newSamples.Length > 0 then
                        newSamples |> List.averageBy (fun s -> float s.Bitrate) |> int64
                    else
                        defaultEstimate

                let adjustedEstimate =
                    if loss > 0.05 then
                        int64 (float avgBitrate * 0.9)
                    elif loss < 0.01 && avgBitrate > state.CurrentEstimate then
                        int64 (float state.CurrentEstimate * 1.05)
                    else
                        avgBitrate

                participants.[participantId] <- {
                    state with
                        Samples = newSamples
                        CurrentEstimate = adjustedEstimate
                        LastPacketLoss = loss
                }

                reply.Reply()
                return! loop()

            | RecordRtcpFeedback (participantId, remb, loss, rtt, reply) ->
                let state =
                    match participants.TryGetValue(participantId) with
                    | true, s -> s
                    | false, _ ->
                        {
                            ParticipantId = participantId
                            Samples = []
                            CurrentEstimate = defaultEstimate
                            LastRtt = 0
                            LastPacketLoss = 0.0
                        }

                let estimate =
                    if remb > 0L then
                        min remb (state.CurrentEstimate * 2L)
                    else
                        state.CurrentEstimate

                participants.[participantId] <- {
                    state with
                        CurrentEstimate = estimate
                        LastRtt = rtt
                        LastPacketLoss = loss
                }

                reply.Reply()
                return! loop()

            | GetEstimate (participantId, reply) ->
                let estimate =
                    match participants.TryGetValue(participantId) with
                    | true, s -> s.CurrentEstimate
                    | false, _ -> defaultEstimate
                reply.Reply(estimate)
                return! loop()

            | GetAllEstimates reply ->
                let estimates =
                    participants
                    |> Seq.map (fun kvp -> (kvp.Key, kvp.Value.CurrentEstimate))
                    |> Map.ofSeq
                reply.Reply(estimates)
                return! loop()

            | Reset (participantId, reply) ->
                participants.Remove(participantId) |> ignore
                packetHistory.Remove(participantId) |> ignore
                reply.Reply()
                return! loop()
        }
        loop()
    )

    member _.RecordPacket(participantId: ParticipantId, packet: PacketInfo) =
        agent.PostAndAsyncReply(fun reply -> RecordPacket (participantId, packet, reply))

    member _.RecordRtcpFeedback(participantId: ParticipantId, remb: int64, loss: float, rtt: int) =
        agent.PostAndAsyncReply(fun reply -> RecordRtcpFeedback (participantId, remb, loss, rtt, reply))

    member _.GetEstimate(participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> GetEstimate (participantId, reply))

    member _.GetAllEstimates() =
        agent.PostAndAsyncReply(fun reply -> GetAllEstimates reply)

    member _.Reset(participantId: ParticipantId) =
        agent.PostAndAsyncReply(fun reply -> Reset (participantId, reply))

module BandwidthPolicy =
    let selectLayer (estimate: int64) (availableLayers: LayerInfo list) : SimulcastRid =
        let targetBitrate = int (float estimate * 0.85)

        availableLayers
        |> List.filter (fun l -> l.Active)
        |> List.sortByDescending (fun l -> l.Bitrate)
        |> List.tryFind (fun l -> l.Bitrate <= targetBitrate)
        |> Option.map (fun l -> l.Rid)
        |> Option.defaultWith (fun () ->
            availableLayers
            |> List.filter (fun l -> l.Active)
            |> List.sortBy (fun l -> l.Bitrate)
            |> List.tryHead
            |> Option.map (fun l -> l.Rid)
            |> Option.defaultValue Low)

    let shouldSwitchLayer (currentLayer: SimulcastRid) (targetLayer: SimulcastRid) (estimate: int64) =
        if currentLayer = targetLayer then
            false
        else
            let currentIndex = SimulcastRid.toIndex currentLayer
            let targetIndex = SimulcastRid.toIndex targetLayer

            if targetIndex > currentIndex then
                estimate > 1_500_000L
            else
                estimate < 500_000L || targetIndex < currentIndex
