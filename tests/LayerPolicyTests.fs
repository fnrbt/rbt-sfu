module Rbt.Sfu.Tests.LayerPolicyTests

open Xunit
open Rbt.Sfu.Media

[<Fact>]
let ``LayerPolicy select`` () =
    let check (name: string) (cond: bool) = Assert.True(cond, name)
    let order = [ "h"; "m"; "l" ]
    let br = Map.ofList [ "h", 1_500_000.0; "m", 500_000.0; "l", 150_000.0 ]
    let sel = LayerPolicy.select order br

    // startup (current None): highest affordable
    check "unlimited -> h" (sel infinity None None = Some "h")
    check "600k -> m (h too big)" (sel 600_000.0 None None = Some "m")
    check "200k -> l" (sel 200_000.0 None None = Some "l")
    check "below lowest -> l (floor)" (sel 50_000.0 None None = Some "l")

    // downswitch is immediate when current no longer affordable
    check "on h, est 1.0M -> drop to m" (sel 1_000_000.0 (Some "h") None = Some "m")
    check "on h, est 100k -> drop to l" (sel 100_000.0 (Some "h") None = Some "l")
    check "on m, est 600k -> hold m (affords m, no headroom for h)" (sel 600_000.0 (Some "m") None = Some "m")

    // upswitch needs 1.3x headroom over the higher layer's bitrate
    check "on m, est 1.6M -> hold m (h needs 1.95M)" (sel 1_600_000.0 (Some "m") None = Some "m")
    check "on m, est 2.0M -> up to h" (sel 2_000_000.0 (Some "m") None = Some "h")
    check "on l, est 700k -> up to m only (one step)" (sel 700_000.0 (Some "l") None = Some "m")

    // requested caps the quality (can't exceed request)
    check "unlimited, requested m -> m" (sel infinity None (Some "m") = Some "m")
    check "unlimited, requested l -> l" (sel infinity None (Some "l") = Some "l")
    // request higher than affordable: still capped by affordability
    check "est 600k, requested h -> m (afford caps)" (sel 600_000.0 None (Some "h") = Some "m")
