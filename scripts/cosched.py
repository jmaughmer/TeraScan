#!/usr/bin/env python3
"""
Co-scheduler: Read one or more satellite schedule files, deduplicate passes, and build
one or more new schedules maximizing the number of passes while ensuring at least
190 seconds between passes on each schedule. Start times may only move forward
(in 10-second steps) and durations may only be reduced (in 10-second steps).

Scheduling rules:
- Do not delay a pass start by more than --max-start-delay seconds (default: 180).
    If more delay would be required to satisfy the gap to the previous pass, trim the
    previous pass duration (in 10-second steps) to create the gap. If even trimming the
    previous pass within the allowed trim cap cannot create the required gap without
    exceeding the start-delay cap, the pass is skipped. Only a pass that starts before
    the new pass's latest allowed start counts as the previous pass; a pass that starts
    later is never trimmed to make room.
- Do not reduce any pass's duration by more than --max-trim seconds in total
    relative to its original duration (default: 180 seconds).
- Do not trim any pass below --min-duration seconds (default: 180). A pass requested
    shorter than that is scheduled at full length and never trimmed.
- A pass that has been placed is never removed to make room for another. It may still be
    trimmed or delayed within the limits above, even for a lower-priority pass.
- Passes shorter than 10 seconds floor to 0 seconds, so they are treated as unscheduled
    and written to /tmp/cosched_not_scheduled.
- When inserting a pass between two existing passes, the required trailing gap is created
    by splitting the adjustment between trimming the new pass's stop time and delaying the
    first following pass's start, so neither pass bears the full cost. The first following
    pass absorbs as much as its remaining start-delay budget allows; the new pass is
    trimmed for the remainder. If the cascade from delaying the first following pass
    exceeds any later pass's start-delay budget, the algorithm falls back to cascade-
    delaying all following passes without trimming the new pass.
- Passes whose original start time is in the past (by the host's local clock) are skipped.
- Assignment is greedy: passes are processed in priority order (lower number = higher
    priority), then by start time within each priority level. Each pass is placed on the
    channel that allows the earliest adjusted start via greedy append; ties resolved by
    longest duration, then lowest channel index. If append fails on all channels, an
    insertion fallback tries every position within each channel, adjusting surrounding
    passes only when necessary and preferring positions that require no such adjustments.

Input format (space-separated, header lines start with '#'):
#  state  pri  satel    telem       date    day    time    durat  post_process
 1  sched   3  metop-3   ahrpt    2025/08/18 230  19:08:50  12:50

The post_process column is ignored, and lines that do not match this layout are skipped.

Assumptions:
- Duplicate passes are identified by (satellite, telemetry) with start times within 30 seconds
  of each other. The earlier start time is kept; the lower priority value wins on ties.
- All passes (sched/confl/etc.) are candidates for scheduling.
- When adjusting, we adhere to 10-second granularity; times are ceiled, durations are floored.

Usage (file mode):
    cosched.py <input1> [<input2> ...] [--out <path>] [--out <path>] ... \
        [--gap 190] [--max-trim 180] [--min-duration 180] [--max-start-delay 180] \
        [--timeout-secs 120] [--ssh-connect-timeout 30] \
        [--ssh-keepalive-interval 30] [--ssh-keepalive-count-max 3] \
        [--remote-batch-secs-per-pass 10] \
        [--remote-host user@host] [--remote-host user@host2] ... \
        [--exclude-sat SAT] [--local-exclude-sat SAT] [--remote-exclude-sat SAT] ... \
        [--sat-priority SAT=PRIORITY] ... [--dry-run]

Satellite exclusion:
- --exclude-sat SAT        Exclude a satellite from ALL channels (repeat for multiple).
- --local-exclude-sat SAT  Exclude a satellite from the local channel (channel 1) only.
- --remote-exclude-sat SAT Exclude a satellite from all remote channels (channels 2+) only.

Exclusions are case-insensitive and are applied during scheduling so excluded passes on
one channel can still be placed on channels where they are not excluded. In fetch mode,
local/remote exclusions follow the actual source of each successfully fetched channel,
even if earlier fetch failures change the surviving channel order.

Satellite priority overrides:
- --sat-priority SAT=PRIORITY  Override the scheduled priority for a satellite across all
    channels (repeat for multiple; case-insensitive). Applied after scheduling, before
    writing output files and submitting to mansched, so it does not change which passes
    are scheduled or on which channel; it only sets the priority recorded in the outputs
    and passed to mansched. Unscheduled passes keep their input priority.

Usage (fetch mode):
    cosched.py --fetch [--remote-host user@host] [--remote-host user@host2] ...

In fetch mode, listsched is run locally and on each --remote-host. The results are written
to /tmp/local_<hostname>.sched and /tmp/remote_<host>.sched and then used as the channel
inputs automatically. The number of
channels equals the number of successfully fetched schedules that contain at least one
pass entry. Fetches that return only the header are treated as failures.
By default, /opt/terascan/bin/resched is run before listsched during each fetch.
Use --no-resched to skip that pre-step.

In both modes:
- Outputs default to sibling files next to the first input: cosched_out_1 ... cosched_out_N.
- In fetch mode, --out values and default output names follow the source each channel
    was fetched from (first --out / cosched_out_1 = local, then one per --remote-host in
    order), so a failed fetch never shifts another source's output onto the wrong path.
- In file mode, channel 1 is pushed locally via clearsched + mansched.
- In file mode, each additional channel maps to the corresponding --remote-host (in order)
    and is pushed over SSH. If more channels than --remote-host entries, the extra channels
    are written locally but not pushed remotely.
- In fetch mode, each successfully fetched channel is pushed back to the source it was
    fetched from, so partial fetch failures do not remap remote channels onto the wrong
    targets.
- clearsched/mansched failures abort the run immediately so later channels are not
    modified after a failed push step.
- A channel whose schedule ends up empty is never pushed: clearsched and mansched
    are skipped and that station keeps its existing schedule. Use --dry-run to write
    the output files and print the clearsched/mansched plan without touching any
    station (remote chain maps are still attempted best-effort, without aborting).
- Telemetry is mapped to chain numbers per station: the local channel uses the local
    system.config, and each remote channel uses that remote host's own system.config,
    read over SSH before any schedule is changed. If a remote host cannot be reached at
    that point, the run aborts without clearing any station. Hosts whose channel has no
    passes to load are not contacted at all.
- Passes that could not be placed on any channel (past passes, passes blocked by the gap,
    trim, minimum-duration and start-delay limits on all channels, or passes shorter than
    10 seconds) are
    written to /tmp/cosched_not_scheduled in the same
  schedule file format.
- Remote mansched submissions are batched per host into a single SSH session to reduce
    connection overhead and timeout risk. The batch stops before any mansched runs if
    the TeraScan profile cannot be sourced, and stops at the first failing mansched.

All subprocess calls (clearsched, mansched, listsched, remote SSH) use
--timeout-secs (default: 120), except a remote mansched batch: because all of a host's
mansched calls share one SSH session, it gets --timeout-secs plus
--remote-batch-secs-per-pass (default: 10) for each pass in the batch. SSH connection
and keepalive behavior are configurable with --ssh-connect-timeout,
--ssh-keepalive-interval, and --ssh-keepalive-count-max. Remote commands source
/opt/terascan/etc/tscan.bash_profile before executing.

Compatible with Python 3.6+ (RHEL 7).

RHEL 6 Python 3 installation notes:
- Requires Software Collections (SCL) for Python 3.6+.
yum install rh-python36
scl enable rh-python36 bash

Change shebang to: #!/usr/bin/env /opt/rh/rh-python36/root/usr/bin/python3

"""

import argparse
import configparser
import copy
import os
import re
import shlex
import socket
import subprocess
import sys
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Set, Tuple


HEADER = "#  state  pri  satel    telem       date    day    time    durat  post_process"
TIMEOUT_SECS = 120  # per subprocess call
REMOTE_BATCH_SECS_PER_PASS = 10  # extra timeout per pass for a remote mansched batch
SSH_CONNECT_TIMEOUT = 30
SSH_SERVER_ALIVE_INTERVAL = 30
SSH_SERVER_ALIVE_COUNT_MAX = 3
LISTSCHED = "/opt/terascan/bin/listsched"   # listsched binary path
RESCHED = "/opt/terascan/bin/resched"       # resched binary path (fetch pre-step)
SCHED_DIR = "/tmp"                           # directory for fetched .sched files
SYSTEM_CONFIG = "/opt/terascan/pass/config/system.config"  # TeraScan system config
DEFAULT_CHAIN = 1
RUN_RESCHED_BEFORE_LISTSCHED = True

_FALLBACK_CHAIN_MAP = {
    "aquadb": 1,
    "nppdb": 2,
    "jpssdb": 3,
    "jpss2db": 4,
    "ahrpt": 5,
    "rtd": 6,
}


def _chain_map_from_config(cfg):
    # type: (configparser.RawConfigParser) -> Dict[str, int]
    """Return the telemetry-name -> chain-number entries found in a parsed system.config."""
    result = {}  # type: Dict[str, int]
    for section in cfg.sections():
        try:
            chain = int(section)
        except ValueError:
            continue  # skip non-numeric sections (e.g. [antenna-1], [system])
        if cfg.has_option(section, "telemetry.name"):
            telem = cfg.get(section, "telemetry.name").strip().lower()
            if telem:
                result[telem] = chain
    return result


def load_telemetry_chain_map(path=SYSTEM_CONFIG, default=None):
    # type: (str, Optional[Dict[str, int]]) -> Dict[str, int]
    """Build a telemetry-name -> chain-number map from a TeraScan system.config file.

    Reads the INI-format system.config and returns a dict mapping lowercase
    telemetry names to their integer chain numbers derived from numeric section
    headers (e.g. ``[1]``, ``[2]``).  Falls back to *default* when the file
    cannot be read, is missing, or yields no usable entries.

    Args:
        path: Path to the system.config file (default: SYSTEM_CONFIG).
        default: Mapping returned when the file is unavailable or empty.
                 Defaults to _FALLBACK_CHAIN_MAP when not supplied.

    Returns:
        A dict mapping telemetry name (str, lowercase) -> chain number (int).
    """
    if default is None:
        default = _FALLBACK_CHAIN_MAP
    try:
        cfg = configparser.RawConfigParser()
        cfg.read(path)
        result = _chain_map_from_config(cfg)
        return result if result else default
    except Exception as exc:
        print("WARNING: could not load telemetry chain map from {}: {}".format(path, exc),
              file=sys.stderr)
        return default


_TELEMETRY_CHAIN_MAP = None  # type: Optional[Dict[str, int]]


def get_telemetry_chain_map():
    # type: () -> Dict[str, int]
    """Return the local telemetry -> chain map, loading it from system.config on first use.

    Loaded lazily (not at import) so importing this module never touches the
    filesystem; --help and the unit tests stay side-effect free.
    """
    global _TELEMETRY_CHAIN_MAP
    if _TELEMETRY_CHAIN_MAP is None:
        _TELEMETRY_CHAIN_MAP = load_telemetry_chain_map()
    return _TELEMETRY_CHAIN_MAP


class Pass:
    def __init__(
        self,
        idx,               # type: int
        state,             # type: str
        pri,               # type: int
        sat,               # type: str
        telem,             # type: str
        date_str,          # type: str
        doy,               # type: int
        time_str,          # type: str
        dur_str,           # type: str
        start,             # type: datetime
        dur_s,             # type: int
        out_start=None,    # type: Optional[datetime]
        out_dur_s=None,    # type: Optional[int]
    ):
        self.idx = idx
        self.state = state
        self.pri = pri
        self.sat = sat
        self.telem = telem
        self.date_str = date_str  # YYYY/MM/DD
        self.doy = doy
        self.time_str = time_str  # HH:MM:SS
        self.dur_str = dur_str    # MM:SS

        # Derived/parsed
        self.start = start        # type: datetime
        self.dur_s = dur_s        # type: int

        # For output after scheduling
        self.out_start = out_start      # type: Optional[datetime]
        self.out_dur_s = out_dur_s      # type: Optional[int]


_LINE_RE = re.compile(
    r"^\s*(?P<idx>\d+)\s+"
    r"(?P<state>\S+)\s+"
    r"(?P<pri>\d+)\s+"
    r"(?P<sat>\S+)\s+"
    r"(?P<telem>\S+)\s+"
    r"(?P<date>\d{4}/\d{2}/\d{2})\s+"
    r"(?P<doy>\d{1,3})\s+"
    r"(?P<time>\d{2}:\d{2}:\d{2})\s+"
    r"(?P<dur>\d{1,3}:\d{2})"
)


def parse_duration_to_seconds(s: str) -> int:
    """Convert a 'MM:SS' duration string to an integer number of seconds."""
    mm, ss = s.split(":")
    return int(mm) * 60 + int(ss)


def seconds_to_mmss(total_seconds: int) -> str:
    """Convert an integer number of seconds to a 'MM:SS' string. Clamps negative values to 0."""
    if total_seconds < 0:
        total_seconds = 0
    mm = total_seconds // 60
    ss = total_seconds % 60
    return f"{mm:02d}:{ss:02d}"


def ceil_to_next_10s(dt: datetime) -> datetime:
    """Round a datetime up to the nearest 10-second boundary (no-op if already on one)."""
    remainder = dt.second % 10
    if remainder == 0 and dt.microsecond == 0:
        return dt.replace(microsecond=0)
    add = 10 - remainder
    base = dt.replace(microsecond=0)
    return base + timedelta(seconds=add)


def floor_to_10s_seconds(x: int) -> int:
    """Round an integer number of seconds down to the nearest 10-second boundary."""
    return (x // 10) * 10


def ceil_to_10s_seconds(x: int) -> int:
    """Round an integer number of seconds up to the nearest 10-second boundary."""
    return -(-x // 10) * 10


def floor_to_prev_10s(dt: datetime) -> datetime:
    """Round a datetime down to the previous 10-second boundary."""
    base = dt.replace(microsecond=0)
    return base - timedelta(seconds=base.second % 10)


def start_delay_seconds(original_start: datetime, adjusted_start: datetime) -> int:
    """Return the delay in seconds between the original and adjusted start times."""
    return int((adjusted_start - original_start).total_seconds())


def ceil_start_within_delay(
    original_start: datetime,
    earliest_start: datetime,
    max_start_delay: int,
) -> Optional[datetime]:
    """Return the earliest 10-second-aligned start that stays within the delay cap."""
    adjusted_start = ceil_to_next_10s(earliest_start)
    if start_delay_seconds(original_start, adjusted_start) > max_start_delay:
        return None
    return adjusted_start


def latest_start_within_delay(original_start: datetime, max_start_delay: int) -> Optional[datetime]:
    """Return the latest 10-second-aligned start that stays within the delay cap."""
    latest_start = floor_to_prev_10s(original_start + timedelta(seconds=max_start_delay))
    if latest_start < original_start:
        return None
    return latest_start


def parse_schedule(path: str) -> List[Pass]:
    """
    Parse a schedule file into a list of Pass objects.

    Reads the file at the given path line by line, ignoring blank lines and
    comments. Each matching line is parsed using the schedule line regex to
    extract fields such as index, state, priority, satellite, telemetry, date,
    day-of-year, time, and duration. The function computes the start datetime
    and duration in seconds, then constructs a Pass for each valid line.

    Args:
        path: Path to the schedule file.

    Returns:
        A list of Pass instances parsed from the file.
    """
    passes = []  # type: List[Pass]
    skipped = 0
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            m = _LINE_RE.search(line)
            if not m:
                skipped += 1
                continue
            idx = int(m.group("idx"))
            state = m.group("state")
            pri = int(m.group("pri"))
            sat = m.group("sat")
            telem = m.group("telem")
            date_str = m.group("date")
            doy = int(m.group("doy"))
            time_str = m.group("time")
            dur_str = m.group("dur")
            start = datetime.strptime(f"{date_str} {time_str}", "%Y/%m/%d %H:%M:%S")
            dur_s = parse_duration_to_seconds(dur_str)
            passes.append(Pass(idx, state, pri, sat, telem, date_str, doy, time_str, dur_str, start, dur_s))
    if skipped:
        print("WARNING: skipped {} unrecognized line(s) in {}".format(skipped, path), file=sys.stderr)
    return passes


def schedule_content_has_passes(content: str) -> bool:
    """Return True when raw schedule content contains at least one pass entry."""
    for line in content.splitlines():
        if _LINE_RE.search(line):
            return True
    return False


def dedupe_passes(passes: List[Pass]) -> List[Pass]:
    """Deduplicate passes by satellite, telemetry, and approximate start time.

    Two passes are considered duplicates if they share the same satellite and
    telemetry and their start times differ by at most 30 seconds. When
    duplicates are found the pass with the earlier start time is kept; ties
    on start time are broken by lower priority value (higher priority), then
    first encountered.

    Returns the deduplicated passes sorted by start time.
    """
    NEAR_SECONDS = 30
    sorted_passes = sorted(passes, key=lambda x: x.start)
    result = []  # type: List[Pass]

    for p in sorted_passes:
        matched = False
        # Scan backward through already-accepted passes; once the time gap
        # exceeds NEAR_SECONDS all earlier entries are too far away.
        for i in range(len(result) - 1, -1, -1):
            existing = result[i]
            if (p.start - existing.start).total_seconds() > NEAR_SECONDS:
                break
            if existing.sat.lower() == p.sat.lower() and existing.telem.lower() == p.telem.lower():
                # Duplicate: existing has the earlier start (sorted order);
                # exact start-time ties are won by lower priority value.
                if p.start == existing.start and p.pri < existing.pri:
                    # Keep the full winning pass payload (duration, index, etc.),
                    # not just the priority value.
                    result[i] = p
                matched = True
                break
        if not matched:
            result.append(p)

    return sorted(result, key=lambda x: x.start)


def format_output_line(idx: int, state: str, pri: int, sat: str, telem: str, dt: datetime, dur_s: int) -> str:
    """
    Format a single schedule entry as a fixed-width output line.

    Args:
        idx: The entry index for ordering.
        state: The schedule state label.
        pri: The priority value.
        sat: The satellite identifier.
        telem: The telemetry mode/identifier.
        dt: The datetime of the scheduled start.
        dur_s: The duration in seconds.

    Returns:
        A formatted string containing index, state, priority, satellite, telemetry,
        date, day-of-year, time, and duration in mm:ss.
    """
    date_str = dt.strftime("%Y/%m/%d")
    time_str = dt.strftime("%H:%M:%S")
    doy = dt.timetuple().tm_yday
    dur_str = seconds_to_mmss(dur_s)
    return (
        f"{idx:>2}  {state:<6} {pri:>2}  "
        f"{sat:<8} {telem:<7}  "
        f"{date_str} {doy:>3}  {time_str}  {dur_str}  "
    )


class Fit:
    """One way to fit a pass onto a ChannelSchedule, ready to hand to ChannelSchedule.place()."""

    def __init__(
        self,
        position,     # type: int
        start,        # type: datetime
        dur_s,        # type: int
        adjustments,  # type: List[Tuple[int, Optional[datetime], Optional[int]]]
    ):
        self.position = position
        self.start = start
        self.dur_s = dur_s
        # (index, new start or None, new duration or None) for each placed pass that must change
        self.adjustments = adjustments

    @property
    def disturbs(self) -> bool:
        """True when already-placed passes have to be trimmed or delayed for this fit."""
        return bool(self.adjustments)


class ChannelSchedule:
    """The passes placed on one channel, in time order, and the limits they must respect.

    All the rules for fitting a pass around its neighbours live here: the gap, the
    start-delay and trim caps, the minimum duration, and 10-second rounding. A placed
    pass may be trimmed or delayed within those limits but is never removed.
    find_append() and find_insertion() only look; place() makes the change.
    """

    def __init__(self, gap_seconds: int, max_trim_seconds: int, max_start_delay: int, min_duration_seconds: int):
        self.passes = []  # type: List[Pass]
        self._gap = timedelta(seconds=gap_seconds)
        self._max_trim = floor_to_10s_seconds(max_trim_seconds)
        self._max_start_delay = max_start_delay
        # At least one 10-second step, so trimming can never remove a pass entirely.
        self._min_duration = max(10, ceil_to_10s_seconds(min_duration_seconds))

    def find_append(self, p: Pass) -> Optional[Fit]:
        """Return the fit for p after the last placed pass, or None if it cannot go there."""
        return self._fit_at(p, len(self.passes))

    def find_insertion(self, p: Pass) -> Optional[Fit]:
        """Return the best fit for p before an already-placed pass, or None if there is none.

        Fits that leave placed passes alone win, then the earliest start, then the
        longest duration.
        """
        fits = [self._fit_at(p, position) for position in range(len(self.passes))]
        return min(
            (fit for fit in fits if fit is not None),
            key=lambda fit: (fit.disturbs, fit.start, -fit.dur_s),
            default=None,
        )

    def place(self, p: Pass, fit: Fit) -> None:
        """Place p using a fit found for the channel's current state."""
        for index, new_start, new_dur_s in fit.adjustments:
            if new_start is not None:
                self.passes[index].out_start = new_start
            if new_dur_s is not None:
                self.passes[index].out_dur_s = new_dur_s

        placed = copy.copy(p)
        placed.state = "sched"
        placed.out_start = fit.start
        placed.out_dur_s = fit.dur_s
        self.passes.insert(fit.position, placed)

    def _shortest_allowed(self, p: Pass) -> int:
        """Return the shortest duration p may be trimmed to.

        A pass requested shorter than the minimum duration keeps its full length.
        """
        full_dur_s = floor_to_10s_seconds(p.dur_s)
        return max(full_dur_s - self._max_trim, min(full_dur_s, self._min_duration))

    def _fit_at(self, p: Pass, position: int) -> Optional[Fit]:
        """Return the fit for p at one position, or None if the limits rule it out."""
        if floor_to_10s_seconds(p.dur_s) <= 0:
            return None
        leading = self._open_leading_gap(p, position)
        if leading is None:
            return None
        start, trims = leading
        trailing = self._open_trailing_gap(p, start, position)
        if trailing is None:
            return None
        dur_s, delays = trailing
        return Fit(position, start, dur_s, trims + delays)

    def _earliest_start(self, p: Pass, position: int) -> Optional[datetime]:
        """Return p's earliest start after the pass before position, or None past the delay cap."""
        earliest = p.start
        if position > 0:
            prev = self.passes[position - 1]
            earliest = max(earliest, prev.out_start + timedelta(seconds=prev.out_dur_s) + self._gap)
        return ceil_start_within_delay(p.start, earliest, self._max_start_delay)

    def _open_leading_gap(self, p, position):
        # type: (Pass, int) -> Optional[Tuple[datetime, List[Tuple[int, Optional[datetime], Optional[int]]]]]
        """Return (start for p, adjustments), trimming the pass before it only if delay is not enough."""
        start = self._earliest_start(p, position)
        if start is not None:
            return start, []
        if position == 0:
            return None

        start = latest_start_within_delay(p.start, self._max_start_delay)
        prev = self.passes[position - 1]
        if start is None or prev.out_start >= start:
            return None  # prev does not come before p, so trimming it would not help
        room = int((start - self._gap - prev.out_start).total_seconds())
        new_dur_s = floor_to_10s_seconds(room)
        if new_dur_s < self._shortest_allowed(prev):
            return None
        return start, [(position - 1, None, new_dur_s)]

    def _open_trailing_gap(self, p, start, position):
        # type: (Pass, datetime, int) -> Optional[Tuple[int, List[Tuple[int, Optional[datetime], Optional[int]]]]]
        """Return (duration for p, adjustments) that clear the pass at position.

        The following pass is delayed as far as its remaining delay budget allows and
        p is trimmed for the rest. If that breaks a limit, p keeps its duration and the
        following passes absorb the whole shortfall.
        """
        dur_s = floor_to_10s_seconds(p.dur_s)
        if position == len(self.passes):
            return dur_s, []
        following = self.passes[position]
        clear_start = ceil_to_next_10s(start + timedelta(seconds=dur_s) + self._gap)
        shortfall = start_delay_seconds(following.out_start, clear_start)
        if shortfall <= 0:
            return dur_s, []

        budget = max(0, self._max_start_delay - start_delay_seconds(following.start, following.out_start))
        delay = min(shortfall, floor_to_10s_seconds(budget))
        trimmed_dur_s = floor_to_10s_seconds(dur_s - (shortfall - delay))
        if trimmed_dur_s >= self._shortest_allowed(p):
            delays = self._delay_from(position, following.out_start + timedelta(seconds=delay))
            if delays is not None:
                return trimmed_dur_s, delays

        delays = self._delay_from(position, clear_start)
        return None if delays is None else (dur_s, delays)

    def _delay_from(self, position, earliest):
        # type: (int, datetime) -> Optional[List[Tuple[int, Optional[datetime], Optional[int]]]]
        """Return the delays that let the pass at position start no sooner than earliest.

        Each delay cascades into the next pass until a gap absorbs it. Returns None if
        any pass would go over the start-delay cap.
        """
        adjustments = []  # type: List[Tuple[int, Optional[datetime], Optional[int]]]
        for index in range(position, len(self.passes)):
            placed = self.passes[index]
            if placed.out_start >= earliest:
                break
            if start_delay_seconds(placed.start, earliest) > self._max_start_delay:
                return None
            adjustments.append((index, earliest, None))
            earliest = ceil_to_next_10s(earliest + timedelta(seconds=placed.out_dur_s) + self._gap)
        return adjustments


def schedule_n_channels(
    passes: List[Pass],
    n_channels: int,
    gap_seconds: int = 190,
    max_trim_seconds: int = 180,
    max_start_delay: int = 180,
    channel_exclude_sats: Optional[List[set]] = None,
    min_duration_seconds: int = 180,
) -> Tuple[List[List[Pass]], List[Pass]]:
    """Assign passes to N channels while enforcing gaps, start delays, and trim limits.

    Passes are sorted by priority (lower number = higher priority) then start time so
    that higher-priority passes claim channel slots first.  For each pass, every channel
    is evaluated for appending and the one yielding the earliest adjusted start is chosen
    (ties broken by longest adjusted duration, then lowest channel index).  When all
    channels reject the append attempt, a secondary insertion pass tries to slot the pass
    at any earlier position within each channel by trimming the preceding scheduled pass
    and/or forward-shifting following scheduled passes, within their respective trim and
    start-delay budgets.  Passes whose original start time is already in the past are
    silently skipped.

    Args:
        passes: List of Pass objects to schedule.
        n_channels: Number of output channels to fill.
        gap_seconds: Minimum gap between consecutive passes on a channel.
        max_trim_seconds: Maximum total trim allowed on a previous pass duration.
        max_start_delay: Maximum delay allowed to push a pass start later.
        channel_exclude_sats: Optional per-channel exclusion sets. If provided,
            channel_exclude_sats[i] is a set of lowercase satellite names that
            must not be assigned to channel i. A pass excluded from one channel
            may still be placed on a channel where it is not excluded.
        min_duration_seconds: Length below which no pass is trimmed. Passes requested
            shorter than this are scheduled at full length.

    Returns:
        A tuple of (channels, unscheduled) where channels is a list of n_channels
        lists each containing scheduled Pass objects with adjusted out_start and
        out_dur_s fields, and unscheduled is a list of Pass objects that could not
        be placed on any channel (including passes whose start time is in the past).
    """
    channels = [
        ChannelSchedule(gap_seconds, max_trim_seconds, max_start_delay, min_duration_seconds)
        for _ in range(n_channels)
    ]
    unscheduled = []  # type: List[Pass]
    now = datetime.now()

    # Process higher-priority passes first (lower pri number = higher priority);
    # within the same priority level, preserve start-time order.
    for p in sorted(passes, key=lambda p: (p.pri, p.start)):
        # Skip passes whose original start time is already in the past
        if p.start < now:
            unscheduled.append(p)
            continue

        eligible = [
            i for i in range(n_channels)
            if not (channel_exclude_sats and p.sat.lower() in channel_exclude_sats[i])
        ]
        # Append wherever possible: earliest start, then longest duration, then lowest channel.
        fits = [(i, channels[i].find_append(p)) for i in eligible]
        best = min(
            ((i, fit) for i, fit in fits if fit is not None),
            key=lambda c: (c[1].start, -c[1].dur_s, c[0]),
            default=None,
        )
        if best is None:
            # No channel can append p; insert it, disturbing placed passes only if necessary.
            fits = [(i, channels[i].find_insertion(p)) for i in eligible]
            best = min(
                ((i, fit) for i, fit in fits if fit is not None),
                key=lambda c: (c[1].disturbs, c[1].start, -c[1].dur_s, c[0]),
                default=None,
            )
        if best is None:
            unscheduled.append(p)
            continue
        i, fit = best
        channels[i].place(p, fit)

    return [channel.passes for channel in channels], unscheduled


def _open_for_write(path: str):
    """Open path for writing, refusing to follow a pre-existing symlink.

    Several paths this tool writes have predictable names (/tmp/*.sched,
    /tmp/cosched_not_scheduled, default cosched_out_N), so on shared stations
    a pre-created symlink must not be able to redirect a write elsewhere.
    """
    if os.path.islink(path):
        raise RuntimeError("refusing to write through symlink: {}".format(path))
    return open(path, "w", encoding="utf-8")


def write_schedule(path: str, passes: List[Pass]) -> None:
    """Write a scheduling file to the given path.

    Builds a list of output lines starting with the global header, then formats one
    line per pass using `format_output_line`. For each pass, it uses `out_start`
    and `out_dur_s` when available, otherwise falls back to `start` and `dur_s`.
    The file is written as UTF-8 with a trailing newline.

    Args:
        path: Destination file path for the schedule output.
        passes: Iterable of Pass objects to serialize.

    Returns:
        None
    """
    lines = [HEADER, ""]  # type: List[str]
    for i, p in enumerate(passes, start=1):
        dt = p.out_start or p.start
        dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
        lines.append(format_output_line(i, p.state, p.pri, p.sat, p.telem, dt, dur_s))
    with _open_for_write(path) as f:
        f.write("\n".join(lines).rstrip() + "\n")


def clear_tschedule() -> None:
    """Purge the local TeraScan schedule by running clearsched.

    Checks that the clearsched binary exists and is executable before running.
    Prints stdout on success. Raises RuntimeError on failure or timeout.
    """
    cmd = "/opt/terascan/bin/clearsched"
    if not (os.path.isfile(cmd) and os.access(cmd, os.X_OK)):
        raise RuntimeError("Command not found or not executable: {}".format(cmd))
    try:
        print(f"Running: {cmd}")
        result = subprocess.run(
            [cmd],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=TIMEOUT_SECS,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError("Command timed out after {}s: {}".format(TIMEOUT_SECS, cmd))
    except Exception as e:
        raise RuntimeError("Error running command: {}".format(e))

    if result.stdout:
        print(result.stdout.strip())
    if result.returncode != 0:
        err = result.stderr.strip() if result.stderr else ""
        raise RuntimeError(
            "Command exited with status {}{}".format(
                result.returncode,
                ": {}".format(err) if err else "",
            )
        )
    print("Cleared terascan schedule")


def ssh_command(host: str, remote_cmd: str) -> List[str]:
    """Return the ssh argv used for every remote call (batch mode, timeouts, keepalives)."""
    return [
        "ssh",
        "-n",
        "-q",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout={}".format(SSH_CONNECT_TIMEOUT),
        "-o",
        "ServerAliveInterval={}".format(SSH_SERVER_ALIVE_INTERVAL),
        "-o",
        "ServerAliveCountMax={}".format(SSH_SERVER_ALIVE_COUNT_MAX),
        host,
        remote_cmd,
    ]


def clear_remote_tschedule(host: Optional[str] = None) -> None:
    """Purge terascan schedule on a remote host via ssh.

    Raises RuntimeError on failure or timeout.
    """
    if not host:
        raise RuntimeError("Remote host not provided; cannot run remote clearsched.")
    cmd = "/opt/terascan/bin/clearsched"
    try:
        remote_cmd = "bash -lc " + shlex.quote(
            "source /opt/terascan/etc/tscan.bash_profile && " + shlex.quote(cmd)
        )
        ssh_args = ssh_command(host, remote_cmd)
        print("Running:", " ".join(ssh_args))
        result = subprocess.run(
            ssh_args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=TIMEOUT_SECS,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError("Remote clearsched timed out after {}s on {}".format(TIMEOUT_SECS, host))
    except Exception as e:
        raise RuntimeError("Error running remote clearsched: {}".format(e))

    if result.stdout:
        print(result.stdout.strip())
    if result.returncode != 0:
        err = result.stderr.strip() if result.stderr else ""
        raise RuntimeError(
            "remote clearsched exited with status {}{}".format(
                result.returncode,
                ": {}".format(err) if err else "",
            )
        )
    print("Cleared remote terascan schedule")


def telemetry_to_chain(telem: str, chain_map: Optional[Dict[str, int]] = None) -> int:
    """Map telemetry to a TeraScan chain number using chain_map (default: the local map).

    Unknown telemetry falls back to DEFAULT_CHAIN and prints a warning to stderr.
    """
    if chain_map is None:
        chain_map = get_telemetry_chain_map()
    key = (telem or "").strip().lower()
    if key not in chain_map:
        print(
            "WARNING: no chain mapping for telemetry {!r}; using chain {}".format(telem, DEFAULT_CHAIN),
            file=sys.stderr,
        )
        return DEFAULT_CHAIN
    return chain_map[key]


def fetch_remote_telemetry_chain_map(host, default=None):
    # type: (str, Optional[Dict[str, int]]) -> Dict[str, int]
    """Read SYSTEM_CONFIG on a remote host over SSH and return its chain map.

    Remote stations may number their chains differently from the local host, so
    remote mansched submissions must use the remote station's own mapping. Falls
    back to *default* (the built-in map) when the remote file is missing,
    unparseable, or has no usable entries, mirroring load_telemetry_chain_map.

    Raises:
        RuntimeError: If ssh is not on PATH, the call times out, or SSH fails.
    """
    if default is None:
        default = _FALLBACK_CHAIN_MAP
    remote_cmd = "bash -c " + shlex.quote(
        "if [ -r {path} ]; then cat {path}; fi".format(path=shlex.quote(SYSTEM_CONFIG))
    )
    try:
        proc = subprocess.run(
            ssh_command(host, remote_cmd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=TIMEOUT_SECS,
            check=False,
        )
    except FileNotFoundError:
        raise RuntimeError("ssh not found on PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError("ssh to {} timed out after {}s".format(host, TIMEOUT_SECS))
    if proc.returncode != 0:
        raise RuntimeError("ssh to {} failed (exit {}): {}".format(host, proc.returncode, proc.stderr.strip()))

    try:
        cfg = configparser.RawConfigParser()
        cfg.read_string(proc.stdout)
        result = _chain_map_from_config(cfg)
    except configparser.Error as exc:
        print("WARNING: could not parse {} on {}: {}".format(SYSTEM_CONFIG, host, exc), file=sys.stderr)
        return default
    if not result:
        print(
            "WARNING: no telemetry chain map in {} on {}; using built-in defaults".format(SYSTEM_CONFIG, host),
            file=sys.stderr,
        )
        return default
    return result


def build_mansched_args(
    p: Pass,
    overrides: Optional[Dict[str, str]] = None,
    chain_map: Optional[Dict[str, int]] = None,
) -> List[str]:
    """Build mansched k=v args with defaults from pass data, allowing overrides.

    chain_map is the telemetry -> chain mapping of the station the pass is loaded
    on; it defaults to the local station's map.
    """
    overrides = overrides or {}
    start_dt = p.out_start or p.start
    dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s

    telemetry = overrides.get("telemetry", p.telem)
    satellite = overrides.get("satellite", p.sat)
    chain = overrides.get("chain")
    if chain is None:
        chain = telemetry_to_chain(telemetry, chain_map)
    # Ensure chain is str for command assembly
    chain_str = str(chain)

    start_date = overrides.get("start_date", start_dt.strftime("%Y/%m/%d"))
    start_time = overrides.get("start_time", start_dt.strftime("%H:%M:%S"))
    duration = overrides.get("duration", seconds_to_mmss(dur_s))
    priority = overrides.get("priority", str(p.pri))
    orbit_number = overrides.get("orbit_number", "0")

    return [
        f"telemetry={telemetry}",
        f"satellite={satellite}",
        f"chain={chain_str}",
        f"start_date={start_date}",
        f"start_time={start_time}",
        f"duration={duration}",
        f"priority={priority}",
        f"orbit_number={orbit_number}",
    ]


def push_schedule_to_mansched(passes: List[Pass], overrides: Optional[Dict[str, str]] = None) -> None:
    """Invoke mansched once per pass using defaults/overrides.

    Raises RuntimeError if mansched cannot be executed successfully.
    """
    cmd = "/opt/terascan/bin/mansched"
    if not (os.path.isfile(cmd) and os.access(cmd, os.X_OK)):
        raise RuntimeError("Command not found or not executable: {}".format(cmd))

    ordered = sorted(passes, key=lambda x: x.out_start or x.start)
    for p in ordered:
        dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
        if dur_s <= 0:
            continue  # skip zero-length passes
        args = [cmd] + build_mansched_args(p, overrides)
        print("Running:", " ".join(args))
        try:
            result = subprocess.run(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                timeout=TIMEOUT_SECS,
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError("mansched timed out after {}s".format(TIMEOUT_SECS))
        except Exception as e:
            raise RuntimeError("Error running mansched: {}".format(e))

        if result.stdout:
            print(result.stdout.strip())
        if result.returncode != 0:
            err = result.stderr.strip() if result.stderr else ""
            raise RuntimeError(
                "mansched exited with status {}{}".format(
                    result.returncode,
                    ": {}".format(err) if err else "",
                )
            )


def remote_batch_timeout(n_passes: int) -> int:
    """Return the timeout for a remote mansched batch of n_passes.

    The whole batch runs in one SSH session, so a single --timeout-secs budget
    would be shared by every mansched call and a long schedule could time out
    after clearsched had already emptied the host. The batch gets the base
    timeout plus REMOTE_BATCH_SECS_PER_PASS for each pass instead.
    """
    return TIMEOUT_SECS + n_passes * REMOTE_BATCH_SECS_PER_PASS


def push_schedule_to_remote_mansched(
    passes: List[Pass],
    host: str,
    overrides: Optional[Dict[str, str]] = None,
    chain_map: Optional[Dict[str, int]] = None,
) -> None:
    """Invoke mansched over ssh on the given host once per pass using defaults/overrides.

    chain_map should be the remote host's own telemetry -> chain mapping (see
    fetch_remote_telemetry_chain_map); it defaults to the local map.

    Raises RuntimeError if the remote batch cannot be executed successfully.
    """
    if not host:
        raise RuntimeError("Remote host not provided; cannot run remote mansched.")
    cmd = "/opt/terascan/bin/mansched"
    try:
        # Sort by start time to submit in time order, then run in a single SSH session
        # to avoid per-pass connection overhead on high-latency links.
        ordered = sorted(passes, key=lambda x: x.out_start or x.start)
        remote_lines = []
        for p in ordered:
            dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
            if dur_s <= 0:
                continue  # skip zero-length passes
            tokens = [cmd] + build_mansched_args(p, overrides, chain_map)
            remote_lines.append(" ".join(shlex.quote(t) for t in tokens))

        if not remote_lines:
            print("No remote passes to schedule; skipping remote mansched.")
            return

        # Stop before any mansched runs if the profile cannot be sourced, then enable
        # errexit so the batch stops at the first failing mansched. set -e comes after
        # the source so it does not apply to commands inside the TeraScan profile.
        remote_script = (
            "source /opt/terascan/etc/tscan.bash_profile || "
            "{ echo 'failed to source /opt/terascan/etc/tscan.bash_profile' >&2; exit 1; }\n"
            "set -e\n"
        ) + "\n".join(remote_lines)
        remote_cmd = "bash -lc " + shlex.quote(remote_script)
        ssh_args = ssh_command(host, remote_cmd)
        batch_timeout = remote_batch_timeout(len(remote_lines))
        print(
            "Running remote mansched batch for {} pass(es) on {} (timeout {}s)".format(
                len(remote_lines), host, batch_timeout
            )
        )
        result = subprocess.run(
            ssh_args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=batch_timeout,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError("remote mansched timed out after {}s on {}".format(batch_timeout, host))
    except Exception as e:
        raise RuntimeError("Error running remote mansched: {}".format(e))

    if result.stdout:
        print(result.stdout.strip())
    if result.returncode != 0:
        err = result.stderr.strip() if result.stderr else ""
        raise RuntimeError(
            "remote mansched exited with status {}{}".format(
                result.returncode,
                ": {}".format(err) if err else "",
            )
        )


def describe_push_plan(passes: List[Pass], chain_map: Optional[Dict[str, int]] = None) -> List[str]:
    """Return the mansched command lines a push would run, in push order (for --dry-run)."""
    lines = []  # type: List[str]
    ordered = sorted(passes, key=lambda x: x.out_start or x.start)
    for p in ordered:
        dur_s = p.out_dur_s if p.out_dur_s is not None else p.dur_s
        if dur_s <= 0:
            continue
        args = ["/opt/terascan/bin/mansched"] + build_mansched_args(p, None, chain_map)
        lines.append(" ".join(shlex.quote(t) for t in args))
    return lines


def default_output_paths(input1: str, n: int) -> List[str]:
    """Return n default output paths (cosched_out_1 .. cosched_out_N) next to input1."""
    base_dir = os.path.dirname(os.path.abspath(input1))
    return [os.path.join(base_dir, f"cosched_out_{i + 1}") for i in range(n)]


def sanitize_label(label: str) -> str:
    """Return a safe filename label derived from an identifier string.

    Replaces any character outside [A-Za-z0-9_.-] with '_'. The full source
    identifier is preserved as much as possible so labels from different
    sources (for example ``user@host`` vs ``host:2222``) remain distinct.
    """
    return re.sub(r"[^A-Za-z0-9_.-]", "_", label)


def ensure_unique_label(base_label: str, used_labels: Set[str]) -> str:
    """Return a label unique within used_labels by appending a numeric suffix."""
    candidate = base_label
    suffix = 2
    while candidate in used_labels:
        candidate = "{}_{}".format(base_label, suffix)
        suffix += 1
    used_labels.add(candidate)
    return candidate


def fetch_local_schedule() -> str:
    """Run listsched locally, sourcing the TeraScan profile, and return its stdout.

    Raises:
        RuntimeError: If the binary is not found, the call times out, or
            listsched exits with a non-zero status.
    """
    if RUN_RESCHED_BEFORE_LISTSCHED:
        if not (os.path.isfile(RESCHED) and os.access(RESCHED, os.X_OK)):
            raise RuntimeError("resched not found or not executable at {}".format(RESCHED))

    cmd = "source /opt/terascan/etc/tscan.bash_profile && "
    if RUN_RESCHED_BEFORE_LISTSCHED:
        cmd += "{} && {}".format(shlex.quote(RESCHED), shlex.quote(LISTSCHED))
    else:
        cmd += shlex.quote(LISTSCHED)

    try:
        proc = subprocess.run(
            ["bash", "-c", cmd],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=TIMEOUT_SECS,
            check=False,
        )
    except FileNotFoundError:
        raise RuntimeError("listsched not found at {}".format(LISTSCHED))
    except subprocess.TimeoutExpired:
        raise RuntimeError("listsched timed out after {}s".format(TIMEOUT_SECS))
    if proc.returncode != 0:
        raise RuntimeError("listsched failed (exit {}): {}".format(proc.returncode, proc.stderr.strip()))
    return proc.stdout


def fetch_remote_schedule(host: str) -> str:
    """Run listsched on a remote host via SSH and return its stdout.

    The entire remote command is passed as a single string to SSH so the
    remote shell receives both the profile source and the binary invocation
    intact (splitting into separate argv elements causes SSH to join them
    with spaces, breaking shell parsing of the operator between them).

    Args:
        host: SSH target in 'host' or 'user@host' form.

    Raises:
        RuntimeError: If ssh is not on PATH, the call times out, or the
            remote command exits with a non-zero status.
    """
    remote_inner = "source /opt/terascan/etc/tscan.bash_profile && "
    if RUN_RESCHED_BEFORE_LISTSCHED:
        remote_inner += (
            "if [ ! -x {resched} ]; then "
            "echo 'resched not found or not executable at {resched}' >&2; "
            "exit 127; "
            "fi && {resched} && {listsched}"
        ).format(resched=shlex.quote(RESCHED), listsched=shlex.quote(LISTSCHED))
    else:
        remote_inner += shlex.quote(LISTSCHED)

    remote_cmd = "bash -lc " + shlex.quote(remote_inner)
    try:
        proc = subprocess.run(
            ssh_command(host, remote_cmd),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
            timeout=TIMEOUT_SECS,
            check=False,
        )
    except FileNotFoundError:
        raise RuntimeError("ssh not found on PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError("ssh to {} timed out after {}s".format(host, TIMEOUT_SECS))
    if proc.returncode != 0:
        raise RuntimeError("ssh to {} failed (exit {}): {}".format(host, proc.returncode, proc.stderr.strip()))
    return proc.stdout


def write_raw_schedule(label: str, content: str) -> str:
    """Write raw listsched output to SCHED_DIR/<label>.sched and return the path.

    The label is sanitized to [A-Za-z0-9_.-] to prevent path traversal even
    when a pre-sanitized label is passed.

    Args:
        label: A hostname or other identifier used as the filename stem.
        content: Raw text content to write (listsched stdout).

    Returns:
        Absolute path of the written file.

    Raises:
        ValueError: If the sanitized label is empty.
    """
    safe_label = re.sub(r"[^A-Za-z0-9_.-]", "_", label)
    if not safe_label:
        raise ValueError("label must contain at least one valid character")
    path = os.path.join(SCHED_DIR, "{}.sched".format(safe_label))
    with _open_for_write(path) as f:
        f.write(content)
    return path


def main():
    global TIMEOUT_SECS, SSH_CONNECT_TIMEOUT, SSH_SERVER_ALIVE_INTERVAL, SSH_SERVER_ALIVE_COUNT_MAX
    global RUN_RESCHED_BEFORE_LISTSCHED, REMOTE_BATCH_SECS_PER_PASS
    ap = argparse.ArgumentParser(
        description=(
            "Co-schedule satellite pass lists into one or more gap-constrained schedules. "
            "In file mode, channel 1 is pushed locally and additional channels map to "
            "--remote-host entries in order. In fetch mode, each successfully fetched "
            "channel is pushed back to the source it was fetched from. Use --fetch to "
            "retrieve schedules automatically via listsched before scheduling."
        )
    )
    ap.add_argument(
        "inputs",
        nargs="*",
        help="One or more schedule files to merge and co-schedule. Required unless --fetch is used.",
    )
    ap.add_argument(
        "--fetch",
        action="store_true",
        default=False,
        help=(
            "Fetch schedules by running resched + listsched locally and on each --remote-host, "
            "write them to {0}/local_<hostname>.sched and {0}/remote_<host>.sched, "
            "then use those files as inputs.".format(SCHED_DIR)
        ),
    )
    ap.add_argument(
        "--no-resched",
        action="store_true",
        default=False,
        help="In fetch mode, do not run /opt/terascan/bin/resched before listsched.",
    )
    ap.add_argument(
        "--out",
        dest="outputs",
        action="append",
        default=[],
        metavar="PATH",
        help=(
            "Output path for each channel (repeat for each channel; defaults to cosched_out_N next to the "
            "first input). In fetch mode the first --out is the local schedule and each further --out "
            "matches a --remote-host in order, even if some fetches fail."
        ),
    )
    ap.add_argument("--gap", type=int, default=190, help="Minimum gap in seconds between passes on a channel (default: 190)")
    ap.add_argument("--max-trim", type=int, default=180, help="Maximum total duration reduction allowed per pass in seconds (default: 180)")
    ap.add_argument("--min-duration", type=int, default=180, help="Never trim a pass below this many seconds; passes requested shorter keep their full length (default: 180)")
    ap.add_argument("--max-start-delay", type=int, default=180, help="Maximum start delay allowed for a pass in seconds (default: 180; minimum 10 because starts are ceiled to 10-second boundaries)")
    ap.add_argument(
        "--timeout-secs",
        type=int,
        default=TIMEOUT_SECS,
        help=(
            "Subprocess timeout in seconds for clearsched/mansched/listsched/ssh calls (default: 120). "
            "A remote mansched batch also gets --remote-batch-secs-per-pass for each pass."
        ),
    )
    ap.add_argument("--ssh-connect-timeout", type=int, default=SSH_CONNECT_TIMEOUT, help="SSH connection timeout in seconds (default: 30)")
    ap.add_argument("--ssh-keepalive-interval", type=int, default=SSH_SERVER_ALIVE_INTERVAL, help="SSH ServerAliveInterval in seconds (default: 30)")
    ap.add_argument("--ssh-keepalive-count-max", type=int, default=SSH_SERVER_ALIVE_COUNT_MAX, help="SSH ServerAliveCountMax (default: 3)")
    ap.add_argument(
        "--remote-batch-secs-per-pass",
        type=int,
        default=REMOTE_BATCH_SECS_PER_PASS,
        help=(
            "Extra timeout in seconds per pass for each remote mansched batch, added to --timeout-secs "
            "(default: {})".format(REMOTE_BATCH_SECS_PER_PASS)
        ),
    )
    ap.add_argument(
        "--remote-host",
        dest="remote_hosts",
        action="append",
        default=[],
        metavar="HOST",
        help=(
            "Remote station as an SSH target, e.g. user@host (repeat for each station). File mode: push "
            "target for channel 2, 3, ... in order. Fetch mode: also a schedule source."
        ),
    )
    ap.add_argument(
        "--exclude-sat",
        dest="exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from ALL channels (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--local-exclude-sat",
        dest="local_exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from the local channel only (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--remote-exclude-sat",
        dest="remote_exclude_sats",
        action="append",
        default=[],
        metavar="SAT",
        help="Satellite name to exclude from all remote channels (repeat for multiple; case-insensitive)",
    )
    ap.add_argument(
        "--sat-priority",
        dest="sat_priorities",
        action="append",
        default=[],
        metavar="SAT=PRIORITY",
        help=(
            "Override the priority for a specific satellite (e.g. metop-3=2). "
            "Repeat for multiple satellites. Case-insensitive. "
            "Applied to all channels after scheduling: it sets the priority written to the output "
            "files and passed to mansched, but does not change which passes are scheduled."
        ),
    )
    ap.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help=(
            "Write the channel output files and print the clearsched/mansched plan, "
            "but do not run clearsched or mansched on any station."
        ),
    )
    args = ap.parse_args()

    if args.fetch and args.inputs:
        ap.error("positional inputs are not accepted with --fetch (schedules are fetched automatically)")

    # Parse --sat-priority SAT=PRIORITY entries
    sat_priority_map = {}  # type: Dict[str, int]
    for entry in args.sat_priorities:
        if "=" not in entry:
            ap.error("--sat-priority must be in SAT=PRIORITY format, got: {}".format(entry))
        sat_raw, _, pri_str = entry.partition("=")
        try:
            sat_priority_map[sat_raw.strip().lower()] = int(pri_str.strip())
        except ValueError:
            ap.error("--sat-priority priority must be an integer, got: {!r}".format(pri_str.strip()))

    if args.gap < 0:
        ap.error("--gap must be >= 0")
    if args.max_trim < 0:
        ap.error("--max-trim must be >= 0")
    if args.min_duration < 0:
        ap.error("--min-duration must be >= 0")
    if args.max_start_delay < 10:
        ap.error(
            "--max-start-delay must be >= 10: start times are ceiled to 10-second boundaries, "
            "so an unaligned pass always needs up to 9 s of alignment delay"
        )
    if args.timeout_secs <= 0:
        ap.error("--timeout-secs must be > 0")
    if args.ssh_connect_timeout <= 0:
        ap.error("--ssh-connect-timeout must be > 0")
    if args.ssh_keepalive_interval <= 0:
        ap.error("--ssh-keepalive-interval must be > 0")
    if args.ssh_keepalive_count_max <= 0:
        ap.error("--ssh-keepalive-count-max must be > 0")
    if args.remote_batch_secs_per_pass < 0:
        ap.error("--remote-batch-secs-per-pass must be >= 0")

    TIMEOUT_SECS = args.timeout_secs
    SSH_CONNECT_TIMEOUT = args.ssh_connect_timeout
    SSH_SERVER_ALIVE_INTERVAL = args.ssh_keepalive_interval
    SSH_SERVER_ALIVE_COUNT_MAX = args.ssh_keepalive_count_max
    REMOTE_BATCH_SECS_PER_PASS = args.remote_batch_secs_per_pass
    RUN_RESCHED_BEFORE_LISTSCHED = not args.no_resched

    # Station schedules and fetched files can contain operational data; keep
    # new files private to the running user even in world-writable /tmp.
    os.umask(0o077)

    if args.fetch:
        # Fetch mode: run listsched locally and on each remote host, write raw
        # output to SCHED_DIR, then use those paths as inputs for scheduling.
        input_paths = []             # type: List[str]
        channel_targets = []         # type: List[Tuple[str, Optional[str]]]
        channel_slots = []           # type: List[int]  # 0 = local, k = --remote-host #k
        n_slots = 1 + len(args.remote_hosts)
        used_labels = set()          # type: Set[str]
        failures = 0

        # Local
        local_label = ensure_unique_label(
            "local_{}".format(sanitize_label(socket.gethostname())),
            used_labels,
        )
        try:
            content = fetch_local_schedule()
            if not schedule_content_has_passes(content):
                raise RuntimeError("local schedule fetch returned no pass entries")
            path = write_raw_schedule(local_label, content)
            print(f"Fetched local schedule to {path}")
            input_paths.append(path)
            channel_targets.append(("local", None))
            channel_slots.append(0)
        except Exception as e:
            print(f"ERROR fetching local schedule: {e}", file=sys.stderr)
            failures += 1

        # Remotes
        for slot, host in enumerate(args.remote_hosts, start=1):
            label = ensure_unique_label(
                "remote_{}".format(sanitize_label(host)),
                used_labels,
            )
            try:
                content = fetch_remote_schedule(host)
                if not schedule_content_has_passes(content):
                    raise RuntimeError("remote schedule fetch returned no pass entries")
                path = write_raw_schedule(label, content)
                print(f"Fetched remote schedule from {host} to {path}")
                input_paths.append(path)
                channel_targets.append(("remote", host))
                channel_slots.append(slot)
            except Exception as e:
                print(f"ERROR fetching schedule from {host}: {e}", file=sys.stderr)
                failures += 1

        if not input_paths:
            print("ERROR: no schedules could be fetched; aborting.", file=sys.stderr)
            sys.exit(1)
        if failures:
            print(f"WARNING: {failures} fetch(es) failed; continuing with {len(input_paths)} schedule(s).")

    else:
        if not args.inputs:
            ap.error("at least one input file is required (or use --fetch to retrieve schedules automatically)")
        input_paths = args.inputs
        channel_targets = [("local", None)]  # type: List[Tuple[str, Optional[str]]]
        for i in range(1, len(input_paths)):
            host_idx = i - 1
            if host_idx < len(args.remote_hosts):
                channel_targets.append(("remote", args.remote_hosts[host_idx]))
            else:
                channel_targets.append(("unmapped", None))
        channel_slots = list(range(len(input_paths)))
        n_slots = len(input_paths)

    n_channels = len(input_paths)

    if len(args.outputs) > n_slots:
        print(
            "WARNING: {} of the {} --out values have no matching channel and will be ignored".format(
                len(args.outputs) - n_slots, len(args.outputs)
            ),
            file=sys.stderr,
        )

    # Parse and merge all input schedules, then deduplicate
    all_passes = []  # type: List[Pass]
    for path in input_paths:
        try:
            all_passes.extend(parse_schedule(path))
        except OSError as exc:
            print("ERROR: cannot read input file {}: {}".format(path, exc), file=sys.stderr)
            sys.exit(1)
    uniq = dedupe_passes(all_passes)

    # Build per-channel satellite exclusion sets
    global_excl = {s.lower() for s in args.exclude_sats}
    local_excl = {s.lower() for s in args.local_exclude_sats}
    remote_excl = {s.lower() for s in args.remote_exclude_sats}

    channel_exclude_sats = []
    for i in range(n_channels):
        excl = set(global_excl)
        if args.fetch:
            target_kind, _ = channel_targets[i]
            if target_kind == "local":
                excl |= local_excl
            elif target_kind == "remote":
                excl |= remote_excl
        else:
            if i == 0:
                excl |= local_excl
            else:
                excl |= remote_excl
        channel_exclude_sats.append(excl)

    for i, excl in enumerate(channel_exclude_sats, start=1):
        if excl:
            print(f"Channel {i}: excluding satellites: {', '.join(sorted(excl))}")

    if sat_priority_map:
        for sat, pri in sorted(sat_priority_map.items()):
            print("Satellite priority override: {} -> {}".format(sat, pri))

    # Schedule across N channels
    channels, unscheduled = schedule_n_channels(
        uniq,
        n_channels=n_channels,
        gap_seconds=args.gap,
        max_trim_seconds=args.max_trim,
        max_start_delay=args.max_start_delay,
        channel_exclude_sats=channel_exclude_sats,
        min_duration_seconds=args.min_duration,
    )

    # Apply per-satellite priority overrides to all scheduled passes
    if sat_priority_map:
        for ch in channels:
            for p in ch:
                override = sat_priority_map.get(p.sat.lower())
                if override is not None:
                    p.pri = override

    # Resolve output paths (use supplied --out values, fall back to defaults).
    # Both follow each channel's source slot (in fetch mode: local first, then
    # --remote-host order), so a failed fetch never shifts another source's
    # output onto the wrong path.
    defaults = default_output_paths(input_paths[0], n_slots)
    out_paths = [args.outputs[s] if s < len(args.outputs) else defaults[s] for s in channel_slots]

    # Write output files
    for i, (ch, path) in enumerate(zip(channels, out_paths), start=1):
        try:
            write_schedule(path, ch)
        except (OSError, RuntimeError) as exc:
            print("ERROR: writing channel {} output {}: {}".format(i, path, exc), file=sys.stderr)
            sys.exit(1)
        print(f"Wrote {len(ch)} passes to channel {i}: {path}")

    # Write unscheduled passes
    not_sched_path = "/tmp/cosched_not_scheduled"
    try:
        write_schedule(not_sched_path, unscheduled)
    except (OSError, RuntimeError) as exc:
        print("ERROR: writing unscheduled passes to {}: {}".format(not_sched_path, exc), file=sys.stderr)
        sys.exit(1)
    print(f"Wrote {len(unscheduled)} unscheduled passes to {not_sched_path}")

    # Read each remote target's own telemetry -> chain map before modifying any
    # station, so remote passes are loaded on the remote's chain numbers and an
    # unreachable remote aborts the run before anything is cleared. Hosts whose
    # channel has no passes are not contacted: there is nothing to load there.
    remote_chain_maps = {}  # type: Dict[str, Dict[str, int]]
    for (target_kind, target_host), ch in zip(channel_targets, channels):
        if target_kind != "remote" or target_host is None or target_host in remote_chain_maps:
            continue
        if not ch:
            continue
        try:
            remote_chain_maps[target_host] = fetch_remote_telemetry_chain_map(target_host)
        except RuntimeError as exc:
            if args.dry_run:
                print(
                    "WARNING: dry run: could not read {}'s chain map ({}); "
                    "showing its plan with built-in chain defaults".format(target_host, exc),
                    file=sys.stderr,
                )
                remote_chain_maps[target_host] = _FALLBACK_CHAIN_MAP
                continue
            print(
                "ERROR reading telemetry chain map from {}: {}; no schedules were changed.".format(target_host, exc),
                file=sys.stderr,
            )
            sys.exit(1)

    # Push each channel back to its configured target.
    for i, ch in enumerate(channels, start=1):
        target_kind, target_host = channel_targets[i - 1]
        if not ch:
            print("Channel {} has no passes; not pushing (station schedule left untouched).".format(i))
            continue
        try:
            if args.dry_run:
                if target_kind == "unmapped":
                    print(f"No push target configured for channel {i}; skipping push.")
                    continue
                where = "local station" if target_kind == "local" else target_host
                print("DRY RUN channel {}: would clear {} and load:".format(i, where))
                for line in describe_push_plan(ch, None if target_kind == "local" else remote_chain_maps[target_host]):
                    print("  " + line)
                continue
            if target_kind == "local":
                clear_tschedule()
                push_schedule_to_mansched(ch)
            elif target_kind == "remote":
                if target_host is None:
                    raise RuntimeError("No remote host configured for channel {}".format(i))
                clear_remote_tschedule(target_host)
                push_schedule_to_remote_mansched(ch, target_host, chain_map=remote_chain_maps[target_host])
            else:
                print(f"No push target configured for channel {i}; skipping push.")
        except RuntimeError as exc:
            print("ERROR pushing channel {}: {}".format(i, exc), file=sys.stderr)
            sys.exit(1)


if __name__ == "__main__":
    main()
