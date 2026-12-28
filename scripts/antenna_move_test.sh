#!/bin/bash
set -o errexit
set -o pipefail
set -o nounset

## Variables ##
# Timestamp for log and output files
STAMP=$(date +'%Y%m%d_%H%M%S')

# Default values
DEFAULT_TELEMETRY_CHAIN=3
DEFAULT_TELEMETRY_DATA=npp
DEFAULT_AZ_START=0
DEFAULT_AZ_END=3600
DEFAULT_AZ_STEP=10
DEFAULT_EL_START=0
DEFAULT_EL_END=0
DEFAULT_EL_STEP=0
DEFAULT_POSITION_TIMEOUT=120
MAX_DEFAULT_TOLERANCE=20
DEFAULT_CSV_OUTPUT="${HOME}/antenna_move_test_output_${STAMP}.csv"

# Initialize with defaults (so validation/parsing never sees empty values)
TELEMETRY_CHAIN="$DEFAULT_TELEMETRY_CHAIN"
TELEMETRY_DATA="$DEFAULT_TELEMETRY_DATA"
AZ_START="$DEFAULT_AZ_START"
AZ_END="$DEFAULT_AZ_END"
AZ_STEP="$DEFAULT_AZ_STEP"
EL_START="$DEFAULT_EL_START"
EL_END="$DEFAULT_EL_END"
EL_STEP="$DEFAULT_EL_STEP"
POSITION_TIMEOUT="$DEFAULT_POSITION_TIMEOUT"
TOLERANCE=""  # when not given, set from the step size after validation
CSV_OUTPUT="$DEFAULT_CSV_OUTPUT"

# Set to 1 once stdout/stderr are redirected to the log file (see Logging).
LOG_REDIRECTED=0

# Current step's target position (set before each check_test_position call).
AZ_TEST_START="$AZ_START"
EL_TEST_START="$EL_START"

# Result of the last check_test_position call (1 = antenna settled).
POSITION_SETTLED=0

# Set to 1 by --skip-on-timeout: warn and continue instead of aborting.
SKIP_ON_TIMEOUT=0

die() {
  echo "ERROR: $*" >&2
  # After the logging redirect, stderr only reaches the log file; also write
  # to fd 4 (the terminal's original stderr) so the operator sees the error.
  if (( LOG_REDIRECTED )); then
    echo "ERROR: $*" >&4
  fi
  exit 1
}

require_arg() {
  local opt="$1"
  local val="${2-}"
  if [[ -z "$val" ]]; then
    die "Missing value for $opt (run with --help)"
  fi
}

is_uint () {
  # Plain non-negative decimal integer. Leading zeros are rejected on purpose:
  # bash reads 08 as an invalid octal literal inside $(( )), which makes
  # validation conditions evaluate silently false and later arithmetic abort
  # the script with no operator-visible message (stderr goes to the log).
  # The digit cap keeps values inside 64-bit arithmetic.
  [[ "${1-}" =~ ^(0|[1-9][0-9]*)$ ]] && (( ${#1} <= 18 ))
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
  case $1 in
    -c|--telemetry-chain)
      require_arg "$1" "${2-}"
      TELEMETRY_CHAIN="$2"
      shift 2
      ;;
    -o|--csv-output)
      require_arg "$1" "${2-}"
      CSV_OUTPUT="$2"
      shift 2
      ;;
    -t|--telemetry-data)
      require_arg "$1" "${2-}"
      TELEMETRY_DATA="$2"
      shift 2
      ;;
    --az-start)
      require_arg "$1" "${2-}"
      AZ_START="$2"
      shift 2
      ;;
    --az-end)
      require_arg "$1" "${2-}"
      AZ_END="$2"
      shift 2
      ;;
    --az-step)
      require_arg "$1" "${2-}"
      AZ_STEP="$2"
      shift 2
      ;;
    --el-start)
      require_arg "$1" "${2-}"
      EL_START="$2"
      shift 2
      ;;
    --el-end)
      require_arg "$1" "${2-}"
      EL_END="$2"
      shift 2
      ;;
    --el-step)
      require_arg "$1" "${2-}"
      EL_STEP="$2"
      shift 2
      ;;
    --position-timeout)
      require_arg "$1" "${2-}"
      POSITION_TIMEOUT="$2"
      shift 2
      ;;
    --tolerance)
      require_arg "$1" "${2-}"
      TOLERANCE="$2"
      shift 2
      ;;
    --skip-on-timeout)
      SKIP_ON_TIMEOUT=1
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [OPTIONS]"
      echo "Options:"
      echo "  -c, --telemetry-chain  Telemetry chain (default: $DEFAULT_TELEMETRY_CHAIN)"
      echo "  -o, --csv-output       CSV output file (default: $DEFAULT_CSV_OUTPUT)"
      echo "  -t, --telemetry-data   Telemetry data (default: $DEFAULT_TELEMETRY_DATA)"
      echo "      --az-start         Azimuth start, 0-3600 (default: $DEFAULT_AZ_START)"
      echo "      --az-end           Azimuth end, 0-3600 (default: $DEFAULT_AZ_END)"
      echo "      --az-step          Azimuth step, > 0 (default: $DEFAULT_AZ_STEP)"
      echo "      --el-start         Elevation start, 0-900 (default: $DEFAULT_EL_START)"
      echo "      --el-end           Elevation end, 0-900 (default: $DEFAULT_EL_END)"
      echo "      --el-step          Elevation step, > 0 if start != end (default: $DEFAULT_EL_STEP)"
      echo "      --position-timeout Seconds to wait for each position (default: $DEFAULT_POSITION_TIMEOUT)"
      echo "      --tolerance        Settling tolerance in tenths of a degree, both axes (default: just under the step size, at most $MAX_DEFAULT_TOLERANCE)"
      echo "      --skip-on-timeout  Warn and continue instead of aborting when a position is not reached"
      echo "  -h, --help             Show this help message"
      echo "Azimuth and elevation values are in tenths of a degree (900 = 90.0 degrees)."
      exit 0
      ;;
    *)
      die "Unknown option: $1 (run with --help)"
      ;;
  esac
done
## End Variables ##

## Logging ##
mkdir -p "${HOME}/logs" || die "cannot create log directory ${HOME}/logs"
LOG="antenna_move_test-${STAMP}.log"
MAINLOG="${HOME}/logs/${LOG}"

# Check the log file is openable while stderr is still the terminal: if the
# exec redirect below failed, errexit would abort before any operator-visible
# message could be produced (fd 4 does not exist yet).
if ! ( : >>"$MAINLOG" ) 2>/dev/null; then
  die "cannot open log file ${MAINLOG} for writing"
fi

# send all output to the log file; fd 3 and fd 4 keep the terminal's
# stdout and stderr for f_log and die
exec 3>&1 4>&2 1>>"$MAINLOG" 2>&1
LOG_REDIRECTED=1

# Copy stdin to the log file and the terminal. Writes to fd 3 itself: opening
# /dev/fd/3 again would empty the file each time when output is redirected to one.
# A closed terminal pipe must not kill a multi-hour sweep or cut the log short, so
# SIGPIPE is ignored and the terminal copy is best-effort.
to_log_and_terminal () {
  ( trap '' PIPE; exec tee -a "$MAINLOG" >&3 2>/dev/null ) || true
}

# logging function
f_log () {
  local NOW
  NOW=$(date +'%Y-%m-%d %H:%M:%S.%3N %Z')
  echo "${NOW} - ${1-}" | to_log_and_terminal
}
## End Logging ##

## Input Validation ##
command -v ac >/dev/null 2>&1 || die "'ac' command not found in PATH"
command -v bc >/dev/null 2>&1 || die "'bc' command not found in PATH"
command -v setqdc >/dev/null 2>&1 || die "'setqdc' command not found in PATH"

is_uint "$TELEMETRY_CHAIN" || die "TELEMETRY_CHAIN must be an integer (decimal, no leading zeros)"
[[ -n "${TELEMETRY_DATA:-}" ]] || die "TELEMETRY_DATA must be a non-empty string"
is_uint "$AZ_START" || die "AZ_START must be an integer (decimal, no leading zeros)"
is_uint "$AZ_END" || die "AZ_END must be an integer (decimal, no leading zeros)"
is_uint "$AZ_STEP" || die "AZ_STEP must be an integer (decimal, no leading zeros)"
is_uint "$EL_START" || die "EL_START must be an integer (decimal, no leading zeros)"
is_uint "$EL_END" || die "EL_END must be an integer (decimal, no leading zeros)"
is_uint "$EL_STEP" || die "EL_STEP must be an integer (decimal, no leading zeros)"

if (( AZ_START > 3600 )); then
  die "AZ_START must be between 0 and 3600"
fi
if (( AZ_END > 3600 )); then
  die "AZ_END must be between 0 and 3600"
fi
if (( AZ_START == AZ_END )); then
  die "AZ_START and AZ_END must be different"
fi
if (( AZ_STEP <= 0 )); then
  die "AZ_STEP must be greater than 0"
fi

if (( EL_START > 900 )); then
  die "EL_START must be between 0 and 900"
fi
if (( EL_END > 900 )); then
  die "EL_END must be between 0 and 900"
fi

# Only require a non-zero EL_STEP when we actually intend to move elevation
if (( EL_START != EL_END && EL_STEP <= 0 )); then
  die "EL_STEP must be greater than 0 when EL_START and EL_END differ"
fi

is_uint "$POSITION_TIMEOUT" || die "POSITION_TIMEOUT must be an integer (decimal, no leading zeros)"
if (( POSITION_TIMEOUT <= 0 )); then
  die "POSITION_TIMEOUT must be greater than 0"
fi

# Smallest move between two positions, on the axes that move.
SMALLEST_STEP=$AZ_STEP
if (( EL_START != EL_END && EL_STEP < SMALLEST_STEP )); then
  SMALLEST_STEP=$EL_STEP
fi
if [[ -z "$TOLERANCE" ]]; then
  # A tolerance as large as the step would accept an antenna that never left the
  # previous position.
  TOLERANCE=$(( SMALLEST_STEP - 1 ))
  if (( TOLERANCE > MAX_DEFAULT_TOLERANCE )); then
    TOLERANCE=$MAX_DEFAULT_TOLERANCE
  fi
fi
is_uint "$TOLERANCE" || die "TOLERANCE must be an integer (decimal, no leading zeros)"
## End Input Validation ##

## Functions ##
to_tenths() {
  # Convert a possibly-decimal degree value (e.g. "123.4") to integer tenths (1234).
  local val="${1-}"
  echo "scale=0; ($val*10)/1" | bc
}

abs_i() {
  local n="$1"
  if (( n < 0 )); then
    echo $(( -n ))
  else
    echo "$n"
  fi
}

# check_current_position sets three implicit globals used by callers:
#   CUR_AZ    – current azimuth reading (empty string if unparseable)
#   CUR_EL    – current elevation reading (empty string if unparseable)
#   AGC_LEVEL – current AGC level (empty string if unparseable)
check_current_position () {
  local AGC POS
  POS=$(ac "$TELEMETRY_CHAIN" P || true)
  AGC=$(ac "$TELEMETRY_CHAIN" % || true)
  CUR_AZ=$(echo "$POS" | grep -oE 'Az:[[:space:]]*-?[0-9.]*' | grep -oE -- '-?[0-9.]+' || true)
  CUR_EL=$(echo "$POS" | grep -oE 'El:[[:space:]]*-?[0-9.]*' | grep -oE -- '-?[0-9.]+' || true)
  AGC_LEVEL=$(echo "$AGC" | grep -o 'Reply:L[0-9]*' | grep -o '[0-9]*' || true)
  # Treat malformed readings like missing ones so callers skip the CSV row
  # instead of writing fields that arithmetic would later read as 0.
  [[ "${CUR_AZ:-}" =~ ^-?[0-9]+([.][0-9]+)?$ ]] || CUR_AZ=""
  [[ "${CUR_EL:-}" =~ ^-?[0-9]+([.][0-9]+)?$ ]] || CUR_EL=""
  # Same magnitude cap as check_test_position: more than 11 integer digits
  # would push the tenths conversion past bash's 64-bit range (and bc even
  # line-wraps its output that long), so treat them as unparseable too.
  local az_int=${CUR_AZ%%.*} el_int=${CUR_EL%%.*}
  if [[ -n "$az_int" ]] && (( ${#az_int} > 11 )); then CUR_AZ=""; fi
  if [[ -n "$el_int" ]] && (( ${#el_int} > 11 )); then CUR_EL=""; fi
  f_log "Current Position: Az: ${CUR_AZ:-N/A} El: ${CUR_EL:-N/A} AGC: ${AGC_LEVEL:-N/A}"
}

check_test_position () {
  # Waits until the antenna is within TOLERANCE tenths of the target position
  # (AZ_TEST_START / EL_TEST_START). POSITION_SETTLED is set to 1 on success.
  # On timeout the script aborts, or warns and continues with --skip-on-timeout.
  POSITION_SETTLED=0
  local deadline=$(( SECONDS + POSITION_TIMEOUT ))
  while (( SECONDS < deadline )); do
    sleep 1

    local POS AZ EL
    POS=$(ac "$TELEMETRY_CHAIN" P || true)
    AZ=$(echo "$POS" | grep -oE 'Az:[[:space:]]*-?[0-9.]*' | grep -oE -- '-?[0-9.]+' || true)
    EL=$(echo "$POS" | grep -oE 'El:[[:space:]]*-?[0-9.]*' | grep -oE -- '-?[0-9.]+' || true)

    if [[ -z "${AZ:-}" || -z "${EL:-}" ]]; then
      f_log "Could not parse position from telemetry output; retrying"
      continue
    fi

    # Strict numeric format: an empty or malformed value reaching $(( )) is
    # silently treated as 0, which could pass the tolerance check on a bogus
    # reading. Only accept plain decimal degrees here.
    if [[ ! "$AZ" =~ ^-?[0-9]+([.][0-9]+)?$ || ! "$EL" =~ ^-?[0-9]+([.][0-9]+)?$ ]]; then
      f_log "Could not parse position from telemetry output; retrying"
      continue
    fi

    local AZ_TENTHS EL_TENTHS
    AZ_TENTHS=$(to_tenths "$AZ")
    EL_TENTHS=$(to_tenths "$EL")
    if [[ ! "${AZ_TENTHS:-}" =~ ^-?[0-9]+$ || ! "${EL_TENTHS:-}" =~ ^-?[0-9]+$ ]]; then
      f_log "Position conversion to tenths failed; retrying"
      continue
    fi

    # Cap the magnitude before any bash arithmetic: readings above 12 digits
    # of tenths overflow bash's signed 64-bit math, which wraps silently, and
    # bash's % keeps the dividend's sign — a wrapped negative remainder would
    # break the wrap-around diff below exactly like the Az: 3605.0 bug did.
    # (A numeric (( value > bound )) guard cannot work here: the comparison
    # itself wraps.) No real controller reports angles this large.
    if (( ${#AZ_TENTHS} > 12 || ${#EL_TENTHS} > 12 )); then
      f_log "Telemetry magnitude out of range (Az: $AZ, El: $EL); retrying"
      continue
    fi

    # Normalize out-of-range telemetry (e.g. Az: 3605.0 or -0.1) into 0-3599 so
    # the wrap-around math below cannot produce a negative difference. bash's %
    # keeps the sign, hence the second step. With the magnitude cap above, the
    # modulo operand is far inside 64-bit range.
    AZ_TENTHS=$(( (AZ_TENTHS % 3600 + 3600) % 3600 ))

    # Calculate azimuth difference considering circular nature (0-3600 tenths)
    local AZ_DIFF_RAW AZ_DIFF_ABS AZ_DIFF_WRAP AZ_DIFF
    AZ_DIFF_RAW=$(( AZ_TENTHS - AZ_TEST_START ))
    AZ_DIFF_ABS=$(abs_i "$AZ_DIFF_RAW")
    AZ_DIFF_WRAP=$(( 3600 - AZ_DIFF_ABS ))
    if (( AZ_DIFF_WRAP < AZ_DIFF_ABS )); then
      AZ_DIFF="$AZ_DIFF_WRAP"
    else
      AZ_DIFF="$AZ_DIFF_ABS"
    fi

    # Calculate elevation difference
    local EL_DIFF_RAW EL_DIFF
    EL_DIFF_RAW=$(( EL_TENTHS - EL_TEST_START ))
    EL_DIFF=$(abs_i "$EL_DIFF_RAW")

    f_log "Current position - Az: $AZ (${AZ_TENTHS} tenths), El: $EL (${EL_TENTHS} tenths)"
    f_log "Differences - Az: $AZ_DIFF tenths, El: $EL_DIFF tenths"

    # Check if within tolerance
    if (( AZ_DIFF <= TOLERANCE && EL_DIFF <= TOLERANCE )); then
      f_log "Antenna is in position within tolerance"
      POSITION_SETTLED=1
      return 0
    fi
  done
  local MSG="Antenna did not reach target position within ${POSITION_TIMEOUT}s (Az diff: ${AZ_DIFF:-?} tenths, El diff: ${EL_DIFF:-?} tenths, tolerance: $TOLERANCE tenths)"
  if (( SKIP_ON_TIMEOUT )); then
    f_log "WARNING: $MSG; continuing (--skip-on-timeout)"
    return 0
  fi
  die "$MSG"
}

configure_downconverter () {
  f_log "Configuring downconverter on chain $TELEMETRY_CHAIN for data type ${TELEMETRY_DATA}"
  # Route failures through die: with errexit+pipefail a bare `setqdc | tee`
  # would abort with the error only in the log file, invisible on screen.
  if ! setqdc "$TELEMETRY_CHAIN" "$TELEMETRY_DATA" | to_log_and_terminal; then
    die "setqdc failed; downconverter not configured"
  fi
}

init_csv_output () {
  f_log "Creating CSV output file: $CSV_OUTPUT"
  echo "Timestamp,Configured Azimuth,Configured Elevation,Actual Azimuth,Actual Elevation,AGC" > "$CSV_OUTPUT" ||
    die "cannot write CSV output file $CSV_OUTPUT"
}

test_azimuth_movement () {
  local i
  if (( AZ_START < AZ_END )); then
    f_log "Moving azimuth clockwise"
    i=$AZ_START
    while (( i <= AZ_END )); do
      AZ_TEST_START="$i"
      f_log "Setting azimuth: $i"
      # Transient command failures warn and continue: the settle check still
      # decides whether the position was reached and whether the CSV row is
      # written, and die/timeout semantics stay unchanged.
      if ! ac "$TELEMETRY_CHAIN" "A$i" | to_log_and_terminal; then
        f_log "WARNING: azimuth movement command failed for azimuth $i; relying on the position check"
      fi
      f_log "Waiting for antenna to settle"
      check_test_position
      if (( ! POSITION_SETTLED )); then
        f_log "WARNING: position not reached; skipping CSV row for azimuth $i"
      else
        check_current_position
        if [[ -z "${CUR_AZ:-}" || -z "${CUR_EL:-}" ]]; then
          f_log "WARNING: Could not parse position; skipping CSV row for azimuth $i"
        else
          echo "$(date -u +'%FT%TZ'),$i,$EL_TEST_START,$(to_tenths "$CUR_AZ"),$(to_tenths "$CUR_EL"),${AGC_LEVEL:-}" >> "$CSV_OUTPUT" ||
            die "cannot write CSV output file $CSV_OUTPUT"
        fi
      fi
      i=$(( i + AZ_STEP ))
    done
  else
    f_log "Moving azimuth counterclockwise"
    i=$AZ_START
    while (( i >= AZ_END )); do
      AZ_TEST_START="$i"
      f_log "Setting azimuth: $i"
      # Transient command failures warn and continue: the settle check still
      # decides whether the position was reached and whether the CSV row is
      # written, and die/timeout semantics stay unchanged.
      if ! ac "$TELEMETRY_CHAIN" "A$i" | to_log_and_terminal; then
        f_log "WARNING: azimuth movement command failed for azimuth $i; relying on the position check"
      fi
      f_log "Waiting for antenna to settle"
      check_test_position
      if (( ! POSITION_SETTLED )); then
        f_log "WARNING: position not reached; skipping CSV row for azimuth $i"
      else
        check_current_position
        if [[ -z "${CUR_AZ:-}" || -z "${CUR_EL:-}" ]]; then
          f_log "WARNING: Could not parse position; skipping CSV row for azimuth $i"
        else
          echo "$(date -u +'%FT%TZ'),$i,$EL_TEST_START,$(to_tenths "$CUR_AZ"),$(to_tenths "$CUR_EL"),${AGC_LEVEL:-}" >> "$CSV_OUTPUT" ||
            die "cannot write CSV output file $CSV_OUTPUT"
        fi
      fi
      i=$(( i - AZ_STEP ))
    done
  fi
}

## End Functions ##

## Main ##
f_log "Logging to $MAINLOG"
f_log ""
f_log "Begin antenna movement test with the following parameters"
f_log "Telemetry Chain = $TELEMETRY_CHAIN"
f_log "Telemetry Data = $TELEMETRY_DATA"
f_log "Azimuth Start = $AZ_START"
f_log "Azimuth End = $AZ_END"
f_log "Azimuth Movement = $AZ_STEP"
f_log "Elevation Start = $EL_START"
f_log "Elevation End = $EL_END"
f_log "Elevation Movement = $EL_STEP"
f_log "Tolerance = $TOLERANCE"
if (( TOLERANCE >= SMALLEST_STEP )); then
  f_log "WARNING: the tolerance is not smaller than the step, so an antenna that does not move can still pass the position check"
fi
f_log ""
f_log "Checking current position"
check_current_position
f_log "Configuring downconverter for telemetry chain $TELEMETRY_CHAIN and data type $TELEMETRY_DATA"
configure_downconverter
# Before anything moves, so that an unwritable path stops the run here.
init_csv_output
f_log "Setting starting azimuth, AZ=$AZ_START"
if ! ac "$TELEMETRY_CHAIN" "A$AZ_START"; then
  f_log "WARNING: initial azimuth positioning failed; relying on the position check"
fi
f_log "Setting starting elevation, EL=$EL_START"
if ! ac "$TELEMETRY_CHAIN" "E$EL_START"; then
  f_log "WARNING: initial elevation positioning failed; relying on the position check"
fi
f_log "Starting movement test and checking background AGC signal levels."
AZ_TEST_START=$AZ_START
EL_TEST_START=$EL_START
check_test_position

if (( EL_START < EL_END )); then
  i=$EL_START
  while (( i <= EL_END )); do
    f_log "Moving elevation to $i (stepping up towards $EL_END)"
    if ! ac "$TELEMETRY_CHAIN" "E$i" | to_log_and_terminal; then
      f_log "WARNING: elevation movement command failed for elevation $i; relying on the position check"
    fi
    EL_TEST_START="$i"
    f_log "Getting current position"
    check_test_position
    test_azimuth_movement
    i=$(( i + EL_STEP ))
  done
elif (( EL_START > EL_END )); then
  i=$EL_START
  while (( i >= EL_END )); do
    f_log "Moving elevation to $i (stepping down towards $EL_END)"
    if ! ac "$TELEMETRY_CHAIN" "E$i" | to_log_and_terminal; then
      f_log "WARNING: elevation movement command failed for elevation $i; relying on the position check"
    fi
    EL_TEST_START="$i"
    f_log "Getting current position"
    check_test_position
    test_azimuth_movement
    i=$(( i - EL_STEP ))
  done
else
  f_log "Elevation start and end are the same; skipping elevation movement."
  test_azimuth_movement
fi

f_log "Antenna movement test complete."
## End Main ##
