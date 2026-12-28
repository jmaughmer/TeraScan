# TeraScan

Scripts that control and test TeraScan ground station antennas, and that share satellite passes out between stations.

## Language

### Stations

**Station**:
A TeraScan host with its own antenna and pass schedule. The local station is the one the script runs on; the others are remote.
_Avoid_: target, host

**Chain**:
A station's numbered receiving path for a telemetry type. Stations can number their chains differently.
_Avoid_: channel

**Load**:
Replacing a station's pass schedule with a channel's placed passes: the old schedule is cleared, then each pass is added.
_Avoid_: push

**Station check**:
Confirming that a station can be loaded, without changing its schedule. Every station due a load is checked before any is cleared.
_Avoid_: preflight

### Scheduling

**Pass**:
One satellite's visibility window over a station, with a requested start and duration.
_Avoid_: contact

**Channel**:
One gap-constrained output schedule, normally loaded onto one station.
_Avoid_: chain

**Priority**:
A pass's rank for being placed; lower numbers go first. It does not protect a placed pass from being trimmed or delayed.

**Placed pass**:
A pass that has a slot on a channel. It may be trimmed or delayed, but it is never removed.
_Avoid_: scheduled pass

**Unscheduled pass**:
A pass that no channel could take.
_Avoid_: skipped pass, evicted pass

**Running pass**:
A pass already under way when passes are being placed. Its station's channel stays empty until it ends.

**Append**:
Placing a pass after a channel's last placed pass.

**Insertion**:
Placing a pass before one that is already placed on the channel.

### Limits

**Gap**:
The minimum time between the end of one pass and the start of the next on a channel.

**Start delay**:
How far a pass starts after its requested start.
_Avoid_: shift

**Trim**:
Time removed from the end of a pass.
_Avoid_: cut

**Minimum duration**:
The length below which a pass is never trimmed. A pass requested shorter than this keeps its full length.
