# cosched.py

Merges one or more TeraScan satellite pass schedule files, deduplicates overlapping passes, and distributes the resulting passes across one or more gap-constrained output channels. In file mode, channel 1 is pushed locally via `clearsched` + `mansched` and additional channels are pushed over SSH according to `--remote-host`. In fetch mode, each successfully fetched channel is pushed back to the source it was fetched from, so partial fetch failures do not remap channels onto the wrong targets. A fetched schedule that contains only the header and no pass entries is treated as a failed fetch and is not scheduled.

A pass that has been placed on a channel is never removed to make room for another, and no pass is trimmed below `--min-duration`. Passes that no channel can take, and passes shorter than 10 seconds, are written to `/tmp/cosched_not_scheduled`.

Each remote station is cleared and loaded in a single SSH session, so no second connection can fail once `clearsched` has emptied the station. The session stops before `clearsched` if the TeraScan profile cannot be sourced, and stops at the first `clearsched` or `mansched` that fails.

## Dependencies

| Command / Module | Purpose |
|-----------------|---------|
| Python 3.6+ | Runtime (compatible with RHEL 7 system Python or SCL `rh-python36`) |
| `resched` | TeraScan binary – refreshes schedule state before fetching (fetch mode; enabled by default) |
| `listsched` | TeraScan binary – reads the current pass schedule (fetch mode only) |
| `clearsched` | TeraScan binary – clears the existing schedule before loading a new one |
| `mansched` | TeraScan binary – loads individual passes into TeraScan |
| `ssh` | OpenSSH client – used to fetch from, check and load remote stations |

All TeraScan binaries are expected at `/opt/terascan/bin/`. `resched` and `listsched` (locally and over SSH) and the remote `clearsched` and `mansched` run through `bash` after sourcing `/opt/terascan/etc/tscan.bash_profile`. The local `clearsched` and `mansched` are run directly, without sourcing the profile.

> **RHEL 6 note:** Python 3 requires Software Collections.  
> `yum install rh-python36 && scl enable rh-python36 bash`  
> Change the shebang to `#!/usr/bin/env /opt/rh/rh-python36/root/usr/bin/python3`.

## Usage

### File mode

Provide one or more pre-existing schedule files as positional arguments. One output channel is created per input file:

```
cosched.py <input1> [<input2> ...] [OPTIONS]
```

> **Tip:** Use `--sat-priority SAT=PRIORITY` to override the scheduled priority for specific satellites (see [Satellite priority overrides](#satellite-priority-overrides)).

### Fetch mode

Automatically retrieve schedules by running `resched` then `listsched` locally and on each `--remote-host`, then schedule the combined result:

```
cosched.py --fetch [--remote-host user@host] [--remote-host user@host2] [OPTIONS]
```

In fetch mode, each fetched schedule is written under `/tmp/` with a source-prefixed label
(`local_<hostname>.sched` for local fetches and `remote_<host>.sched` for remote fetches)
before being used as an input. If labels would collide, a numeric suffix is appended to keep
them unique. All stations are fetched from at the same time, and the results are reported in the order
the stations were given.
Use `--no-resched` to skip running `resched` before `listsched`. If `resched` is missing or not executable on a host, that host's fetch fails and it does not become a channel, so use `--no-resched` on systems without it. On each host, `resched` and `listsched` run in a single call and share one `--timeout-secs` timeout.

Output paths in fetch mode follow the source each channel came from, not the channel's position after failed fetches are dropped: the first `--out` (or default `cosched_out_1`) is always the local schedule, and each further `--out` (or `cosched_out_2`, `cosched_out_3`, …) matches a `--remote-host` in the order given. For example, with one `--remote-host`, if the local fetch fails, the remote schedule is still written to the second `--out` path (or `cosched_out_2`), never to the local one.

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `--fetch` | off | Fetch schedules via `listsched` instead of reading files |
| `--no-resched` | off | In fetch mode, skip running `resched` before `listsched` |
| `--out <path>` | `cosched_out_N` next to first input (`/tmp` in fetch mode) | Output path for channel N (repeat once per channel). In fetch mode, the first is the local schedule and each further one matches a `--remote-host` in order, even if some fetches fail |
| `--gap <int>` | `190` | Minimum gap in seconds between consecutive passes on a channel |
| `--max-trim <int>` | `180` | Maximum total duration reduction (seconds) allowed per pass |
| `--min-duration <int>` | `180` | Length (seconds) below which no pass is trimmed, rounded up to a 10-second step. Passes requested shorter than this are scheduled at full length and never trimmed. With `0`, passes can be trimmed down to 10 seconds, but never removed |
| `--max-start-delay <int>` | `180` | Maximum start delay (seconds) allowed when pushing a pass later. Must be ≥ 10: start times are ceiled to 10-second boundaries, so an unaligned pass always needs up to 9 s of alignment delay |
| `--timeout-secs <int>` | `120` | Timeout in seconds for each subprocess call (`listsched`, `clearsched`, `mansched`, `ssh`); loading a remote station gets more (see [Subprocess timeouts](#subprocess-timeouts)) |
| `--ssh-connect-timeout <int>` | `30` | SSH connection timeout in seconds |
| `--ssh-keepalive-interval <int>` | `30` | SSH `ServerAliveInterval` in seconds |
| `--ssh-keepalive-count-max <int>` | `3` | SSH `ServerAliveCountMax` |
| `--remote-batch-secs-per-pass <int>` | `10` | Extra timeout in seconds per pass when loading a remote station, added to twice `--timeout-secs` (must be ≥ 0) |
| `--remote-host <host>` | — | Remote station as an SSH target (repeat for each station; the same value twice is rejected). File mode: push target for channel 2, 3, … in order. Fetch mode: also a schedule source |
| `--exclude-sat <sat>` | — | Exclude a satellite from **all** channels (repeat for multiple) |
| `--local-exclude-sat <sat>` | — | Exclude a satellite from the local target only (repeat for multiple) |
| `--remote-exclude-sat <sat>` | — | Exclude a satellite from remote targets only (repeat for multiple) |
| `--sat-priority <sat>=<pri>` | — | Override the priority recorded for a satellite across **all** channels (repeat for multiple; case-insensitive). Applied after scheduling; see [Satellite priority overrides](#satellite-priority-overrides) |
| `--dry-run` | off | Write the channel output files and print the `clearsched`/`mansched` plan, but do not run `clearsched` or `mansched` on any station; see [Push failures and dry runs](#push-failures-and-dry-runs) |

### Remote host targets

`--remote-host` accepts any destination `ssh` accepts: `host`, `user@host`, or a `Host` alias from `~/.ssh/config`. `ssh` does not accept `host:port`; to use a non-default port, key or user, define a `Host` alias in `~/.ssh/config` and pass the alias. SSH runs with `BatchMode=yes`, so key-based login must already work without any prompt, and `LogLevel=ERROR`, so an error says why a connection failed.

Give each station once. Repeating a `--remote-host` value is an argument error (exit `2`), because the second load would clear the first. `cosched.py` compares only the text, so it does not notice two different names for the same station. In fetch mode `resched` would then run twice at once there.

## Satellite exclusion

Passes for specific satellites can be excluded from scheduling on a per-channel basis. Exclusions are case-insensitive and are applied during the scheduling phase, so a pass excluded from one channel can still be placed on a channel where it is not excluded.

| Option | Scope |
|--------|-------|
| `--exclude-sat <sat>` | Excluded from all channels |
| `--local-exclude-sat <sat>` | Excluded from the local target only |
| `--remote-exclude-sat <sat>` | Excluded from remote targets only |

All three options may be repeated to exclude multiple satellites.

In file mode, the local target is channel 1 and remote targets are channels 2+. In fetch mode,
the local/remote exclusion scope follows the actual source of each successfully fetched channel,
so a surviving remote channel still gets remote exclusions even if an earlier local fetch failed.

## Satellite priority overrides

Use `--sat-priority SAT=PRIORITY` to override the priority recorded for a specific satellite. Overrides are applied to all channels after scheduling and before writing output files and submitting to `mansched`. Multiple satellites may be overridden by repeating the option.

Because overrides are applied *after* scheduling, they do not change which passes are scheduled or which channel they land on. The scheduler always uses the priorities from the input schedules. An override only changes the priority written to the channel output files and passed to `mansched`, which TeraScan then uses for its own conflict handling. Passes written to `/tmp/cosched_not_scheduled` keep their input priority.

```bash
# Record metop-3 as priority 2 and aqua as priority 1 in the outputs and in mansched
python3 cosched.py --fetch \
  --sat-priority metop-3=2 \
  --sat-priority aqua=1
```

Priority values follow TeraScan conventions (lower number = higher priority). Satellite names are matched case-insensitively.

## Input file format

Space-separated columns; lines beginning with `#` are headers or comments.

```
#  state  pri  satel    telem       date    day    time    durat  post_process
 1  sched   3  metop-3   ahrpt    2025/08/18 230  19:08:50  12:50
```

| Column | Description |
|--------|-------------|
| index | Entry number |
| state | Schedule state (`sched`, `confl`, etc.) – all states are treated as candidates |
| pri | Priority (lower value = higher priority) |
| satel | Satellite name |
| telem | Telemetry type |
| date | `YYYY/MM/DD` |
| day | Day of year |
| time | `HH:MM:SS` |
| durat | Duration as `MM:SS` (1–3 minute digits are accepted, so passes of 100 minutes or more parse correctly) |
| post_process | Ignored; not carried to output files or `mansched` |

Lines that do not match this layout, or that have an impossible date or time (such as `2026/02/30`), are skipped, and a single summary warning (`WARNING: skipped N unrecognized line(s) in <path>`) is printed to stderr so silent drops do not go unnoticed.

Duplicate passes are identified by matching satellite and telemetry with start times within 30 seconds of each other. The pass with the earlier start time is kept; if start times are equal, the lower priority value (higher priority) wins.

## Scheduling algorithm

Passes are assigned to channels using a **priority-first, earliest-start** greedy strategy:

1. Passes whose original start time is in the past are skipped. "Now" is the host's local clock, so the host's time zone must match the time zone of the schedule times. A skipped pass that is still running on a station keeps that station's channel empty until it ends and `--gap` has passed. It is not loaded again, so whether it carries on depends on what `clearsched` does to a running pass. A pass counts as running from the times in that channel's own input, whatever its state.
2. Passes are sorted by priority (lower value = higher priority), then by start time within each priority level, so higher-priority passes claim channel slots first.
3. For each pass, every eligible channel is evaluated for appending after its last scheduled pass:
   - If the required gap is already satisfied, the pass start is used as-is (ceiled to 10 s).
   - If the gap is short by ≤ `--max-start-delay`, the pass start is pushed forward.
   - Otherwise, the previous pass's duration is trimmed (in 10-second steps) to create the gap. If trimming would exceed `--max-trim` or leave the previous pass shorter than `--min-duration`, that channel is skipped.
   - Only a pass that starts before the new pass's latest allowed start (original start + `--max-start-delay`) counts as the previous pass. If the channel's last pass starts later than that, it is never trimmed; the new pass is left to the insertion fallback in step 5.
   - A placed pass is never removed. Priority decides which passes are placed first; a lower-priority pass may still trim or delay a higher-priority one within the limits.
4. The channel that yields the **earliest adjusted start** is chosen; ties are broken by longest adjusted duration, then lowest channel index.
5. If no channel can accept the pass via append, an **insertion fallback** is attempted: every position within every channel is tested, optionally trimming the preceding pass to create the required leading gap (again, only if it starts before the new pass's latest allowed start), and splitting the trailing-gap adjustment between trimming the new pass's stop time and delaying the first following pass's start, so neither pass bears the full cost. The first following pass absorbs as much of the shortfall as its remaining start-delay budget allows; the new pass is trimmed for the remainder, but not below `--min-duration`. If cascading the first following pass's delay into later passes would exceed any later pass's start-delay budget, the algorithm falls back to cascade-delaying all following passes without trimming the new pass. If all channels reject all insertion positions, the pass is unscheduled. Insertion positions that require **no changes to already-scheduled passes** are preferred over those that modify surrounding passes; within each group the earliest adjusted start wins, then longest duration.
6. If no insertion position is feasible on any channel, or if a pass is shorter than 10 seconds and so floors to zero, the pass is written to `/tmp/cosched_not_scheduled`.
7. Start times are rounded up to the nearest 10-second boundary; durations are rounded down to the nearest 10-second boundary.

## Channel-to-host mapping

### File mode

| Channel | Push target |
|---------|------------|
| 1 | Local (`clearsched` + `mansched`) |
| 2 | `--remote-host` \#1 (SSH) |
| 3 | `--remote-host` \#2 (SSH) |
| … | … |

Channels without a corresponding `--remote-host` are written to the output file but not pushed remotely. The number of channels is the number of input files, so any `--remote-host` entries beyond the number of input files minus one are ignored.

A channel that ends up with **no passes is never pushed**: `clearsched` and `mansched` are skipped for its target so the station keeps the schedule it already has, and a message (`Channel N has no passes; not pushing`) is printed.

### Fetch mode

Each successfully fetched schedule keeps the push target it came from.

- A locally fetched schedule is pushed locally.
- A schedule fetched from `--remote-host user@host` is pushed back to `user@host`.
- A fetched schedule with no pass entries is treated as a failed fetch and does not become a channel.
- If a scheduled channel ends up with no passes (for example, every pass was already in the past), that channel is not pushed and its source host keeps its existing schedule; that host is not checked over SSH either.
- If some fetches fail, the remaining channels are still pushed to their original sources rather than being remapped by their compressed channel number.

## Station checks

Before any schedule is changed, `cosched.py` checks every station that has passes to load, the local one included:

- `/opt/terascan/bin/clearsched` and `/opt/terascan/bin/mansched` exist and are executable.
- Its chain numbers are read from `system.config` (see [Telemetry-to-chain mapping](#telemetry-to-chain-mapping)). A missing or unusable file is only a warning.

The stations are checked at the same time. A remote station is checked in one SSH call, so it must also be reachable. If any check fails, the run stops with exit status `1` and no station (local or remote) is cleared. Stations whose channel has no passes to load are not contacted at all.

With `--dry-run`, a failed check only prints a warning and the plan is shown with the built-in chain numbers, so a dry run also works on a machine without TeraScan.

## Telemetry-to-chain mapping

Telemetry chain mapping is loaded from `/opt/terascan/pass/config/system.config`, separately for each station:

- Each channel uses the `system.config` of the station it is loaded onto, read during the [station check](#station-checks), before any schedule is changed. Stations can number their chains differently, so a remote station's passes are never loaded with the local station's chain numbers.
- Numeric section names (for example `[1]`, `[2]`, ...) are treated as chain IDs.
- `telemetry.name` values in those sections are mapped (case-insensitive) to chain IDs.
- If a station's `system.config` is missing or has no usable mapping, `cosched.py` prints a warning naming the station and uses the built-in defaults below for it. This applies to the local station too.

| Telemetry | Chain |
|-----------|-------|
| `aquadb` | 1 |
| `nppdb` | 2 |
| `jpssdb` | 3 |
| `jpss2db` | 4 |
| `ahrpt` | 5 |
| `rtd` | 6 |

Unrecognized telemetry strings default to chain 1, and a warning naming the telemetry is printed to stderr.

## Output file format

Each channel is written as a text file using the same column layout as the input (output files are overwritten on each run):

```
#  state  pri  satel    telem       date    day    time    durat  post_process

 1  sched   3  metop-3  ahrpt    2025/08/18 230  19:08:50  12:50
```

- Entries are renumbered from 1, pass states are normalized to `sched`, and no `post_process` value is written.
- Start times are rounded up and durations rounded down to 10-second boundaries, then any scheduling adjustments are applied. For example, a pass requested at `19:15:05` for `13:12` is written as `19:15:10` for `13:10`.
- Passes shorter than 10 seconds floor to zero, so they are omitted from channel outputs and treated as unscheduled instead.
- Output files (channels, `/tmp/cosched_not_scheduled`, and fetched `/tmp/*.sched` files) are created with a `0o077` umask (owner read/write only; files that already exist keep their previous mode) and are **never written through a pre-existing symlink**: if a target path is already a symlink the write is refused with `refusing to write through symlink: <path>` (a channel/unscheduled write failure exits `1`; a fetched-file write failure counts as that host's fetch failing), so another user on a shared `/tmp` cannot redirect these predictable file names.

### Unscheduled passes

After each run, passes that were not placed on any channel are written to `/tmp/cosched_not_scheduled` in the same format, replacing the previous run's file. A pass ends up in this file when:

- Its original start time is already in the past, even if it is still running, **or**
- Every channel rejects both the append attempt and all insertion positions because the required start delay would exceed `--max-start-delay` and/or trimming on every channel would exceed `--max-trim` or go below `--min-duration`, **or**
- It is shorter than 10 seconds, so its duration floors to zero.

The unscheduled output always preserves the original requested start time and duration.

## Examples

### Single-host fetch and schedule

```bash
python3 cosched.py --fetch
```

Fetches the local schedule, builds one channel, clears the local TeraScan schedule, and loads it.

If the fetched output contains only the header and no pass entries, the fetch is treated as failed and no local channel is scheduled.

### Two-host fetch and co-schedule

```bash
python3 cosched.py --fetch \
  --remote-host user@antenna2.example.com
```

Fetches schedules from the local host and `antenna2`, merges and deduplicates them, builds two channels, loads channel 1 locally, and loads channel 2 on `antenna2` via SSH.

If one fetch fails, only the successfully fetched schedules become channels, and each surviving channel is still pushed back to the source it came from.

The same rule applies when a fetch returns only the header with no pass entries.

### Increase SSH/subprocess timeouts for slow links

```bash
python3 cosched.py --fetch \
  --remote-host user@antenna2.example.com \
  --timeout-secs 300 \
  --ssh-connect-timeout 60 \
  --ssh-keepalive-interval 30 \
  --ssh-keepalive-count-max 5 \
  --remote-batch-secs-per-pass 20
```

### File mode with custom gap

```bash
python3 cosched.py /tmp/host1.sched /tmp/host2.sched \
  --gap 240 \
  --max-trim 120 \
  --max-start-delay 120 \
  --out /tmp/ch1_out \
  --out /tmp/ch2_out \
  --remote-host user@antenna2.example.com
```

### Override output paths in fetch mode

```bash
python3 cosched.py --fetch \
  --remote-host ops@remote-gs \
  --out /opt/schedules/local.sched \
  --out /opt/schedules/remote.sched
```

`local.sched` always receives the local schedule and `remote.sched` the schedule for `ops@remote-gs`. If the local fetch fails, nothing is written to `local.sched`; the remote schedule still goes to `remote.sched`.

### Exclude satellites from specific channels

```bash
# Exclude NOAA-20 from all channels, and metop-3 only from the local channel
python3 cosched.py --fetch \
  --remote-host user@antenna2.example.com \
  --exclude-sat noaa-20 \
  --local-exclude-sat metop-3
```

```bash
# Exclude a satellite from remote channels only (e.g. antenna2 cannot receive it)
python3 cosched.py --fetch \
  --remote-host user@antenna2.example.com \
  --remote-exclude-sat aqua
```

### Override satellite priorities

```bash
python3 cosched.py --fetch \
  --sat-priority metop-3=2 \
  --sat-priority noaa-20=1 \
  --sat-priority aqua=3
```

## Push failures and dry runs

Unreadable input files, unwritable output paths (including paths that are pre-existing symlinks, which are refused), failed fetches, and push-step failures all exit `1` with a one-line `ERROR:` message instead of a traceback. A run that cannot read an input file stops before anything is written or pushed, and a run that fails a [station check](#station-checks) stops before any schedule is changed.

Once loading has started, `clearsched` and `mansched` failures abort the run immediately: channels pushed before the failure keep their new schedules, the failing station may be left partly loaded, and later channels keep their old schedules (see [Subprocess timeouts](#subprocess-timeouts)).

If the SSH connection is lost or times out while a remote station is being loaded, `cosched.py` cannot tell how far the load got. The error then says that the state of the station's schedule is unknown: it may be unchanged, cleared or partly loaded, and commands already running there may still finish. Check it with `listsched` on that station before running again.

`--dry-run` writes the channel output files and `/tmp/cosched_not_scheduled` as usual, then prints the exact `clearsched` + `mansched` commands each channel *would* run, in push order, without changing any station:

```
DRY RUN channel 1: would clear local station and load:
  /opt/terascan/bin/mansched telemetry=ahrpt satellite=metop-3 chain=5 start_date=... ...
```

Passes with zero remaining duration are omitted from the plan (they would not be pushed), and channels with no passes print their usual "not pushing" message.

## Subprocess timeouts

All calls to `listsched`, `clearsched`, `mansched`, and remote SSH commands (including each remote station check) use `--timeout-secs` (default: 120). When a call times out, everything it started on this machine is killed.

The one exception is loading a remote station. `clearsched` and every `mansched` call share one SSH session, so with a single 120-second budget a long schedule could time out after `clearsched` had already emptied that station. The timeout is therefore 2 × `--timeout-secs` (one for `clearsched`, one for the `mansched` calls) + `--remote-batch-secs-per-pass` × number of passes. With the defaults, a 30-pass load gets 2 × 120 + 10 × 30 = 540 seconds. Set `--remote-batch-secs-per-pass 0` for a fixed 2 × `--timeout-secs`.

SSH behavior is additionally controlled by:

- `--ssh-connect-timeout` (default: 30)
- `--ssh-keepalive-interval` (default: 30)
- `--ssh-keepalive-count-max` (default: 3)

Timeouts and subprocess failures are logged to stdout/stderr. If any [station check](#station-checks) fails (just before the push phase), the run aborts without changing any schedule. Once the push phase begins, a `clearsched` or `mansched` failure aborts the run immediately so later channels are not modified after a failed push step.

Channels are pushed one after another and there is no rollback. If a push fails partway, channels pushed before it keep their new schedules, the failing station may be left partly loaded, and later channels keep their old schedules. The output files and, in fetch mode, the fetched `/tmp/*.sched` files remain available for recovery.

## Exit status

| Status | Meaning |
|--------|---------|
| `0` | All channels were written and every push target was updated (channels without a push target are only written) |
| `1` | No schedule could be fetched, a station check failed, a `clearsched`/`mansched` step failed, or another error occurred (for example, an unreadable input file) |
| `2` | Invalid command-line arguments (for example, positional inputs together with `--fetch`, a repeated `--remote-host`, or `--max-start-delay` below 10) |
