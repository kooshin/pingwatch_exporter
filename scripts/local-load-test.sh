#!/usr/bin/env bash
set -Eeuo pipefail

readonly SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
readonly REPO_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
readonly NETNS="pingwatch-lt"
readonly HOST_IF="pwlt-host"
readonly NS_IF="pwlt-peer"
readonly LINK_HOST="198.18.0.1/30"
readonly LINK_NS="198.18.0.2/30"
readonly LINK_GATEWAY="198.18.0.2"
readonly TARGET_CIDR="198.19.0.0/19"

ENDPOINTS=5000
DURATION="10m"
LOSS="0%"
DELAY="0"
PORT=19427
BINARY="${REPO_DIR}/bin/pingwatch_exporter"
CLEANUP_ONLY=false
WORK_DIR=""
EXPORTER_PID=""
LATEST_SAMPLE=""
NEXT_PROGRESS_SECONDS=60

usage() {
  cat <<'EOF'
Usage:
  sudo ./scripts/local-load-test.sh [options]
  sudo ./scripts/local-load-test.sh --cleanup

Create a private network namespace with virtual ICMP responders, run
pingwatch_exporter against them, and record a CSV of runtime metrics.

Options:
  --endpoints N     Number of virtual endpoints (1..8000, default: 5000)
  --duration TIME   Test duration using s, m, or h (default: 10m)
  --loss PERCENT    Reply loss injected with tc netem (default: 0%)
  --delay TIME      Reply delay such as 10ms or 1s (default: 0)
  --port PORT       Exporter HTTP port (default: 19427)
  --binary PATH     Exporter binary (default: bin/pingwatch_exporter)
  --cleanup         Remove stale network resources and exit
  -h, --help        Show this help

Examples:
  make build
  sudo ./scripts/local-load-test.sh
  sudo ./scripts/local-load-test.sh --duration 24h
  sudo ./scripts/local-load-test.sh --duration 30m --loss 1% --delay 10ms
EOF
}

die() {
  echo "error: $*" >&2
  exit 1
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

duration_seconds() {
  local value=$1
  if [[ $value =~ ^([1-9][0-9]*)([smh])$ ]]; then
    case "${BASH_REMATCH[2]}" in
      s) echo "${BASH_REMATCH[1]}" ;;
      m) echo "$((BASH_REMATCH[1] * 60))" ;;
      h) echo "$((BASH_REMATCH[1] * 3600))" ;;
    esac
    return
  fi
  die "invalid duration '${value}'; use a positive integer followed by s, m, or h"
}

metric_sum() {
  local metric=$1
  local file=$2
  awk -v metric="$metric" '
    $1 == metric || index($1, metric "{") == 1 { sum += $2 }
    END { print sum + 0 }
  ' "$file"
}

remove_network() {
  ip route del "$TARGET_CIDR" via "$LINK_GATEWAY" dev "$HOST_IF" \
    >/dev/null 2>&1 || true
  ip link del "$HOST_IF" >/dev/null 2>&1 || true
  ip netns del "$NETNS" >/dev/null 2>&1 || true
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ -n $EXPORTER_PID ]] && kill -0 "$EXPORTER_PID" 2>/dev/null; then
    kill -TERM "$EXPORTER_PID" 2>/dev/null || true
    wait "$EXPORTER_PID" 2>/dev/null || true
  fi
  remove_network
  if [[ -n $WORK_DIR && -n ${SUDO_UID:-} && -n ${SUDO_GID:-} ]]; then
    chown -R "$SUDO_UID:$SUDO_GID" "$WORK_DIR" 2>/dev/null || true
  fi
  if [[ -n $WORK_DIR ]]; then
    if ((status != 0)) && [[ -s ${LOG_FILE:-} ]]; then
      echo "exporter log (last 200 lines):" >&2
      tail -n 200 "$LOG_FILE" >&2 || true
    fi
    echo "results: ${WORK_DIR}"
  fi
  exit "$status"
}

while (($# > 0)); do
  case "$1" in
    --endpoints)
      (($# >= 2)) || die "--endpoints requires a value"
      ENDPOINTS=$2
      shift 2
      ;;
    --duration)
      (($# >= 2)) || die "--duration requires a value"
      DURATION=$2
      shift 2
      ;;
    --loss)
      (($# >= 2)) || die "--loss requires a value"
      LOSS=$2
      shift 2
      ;;
    --delay)
      (($# >= 2)) || die "--delay requires a value"
      DELAY=$2
      shift 2
      ;;
    --port)
      (($# >= 2)) || die "--port requires a value"
      PORT=$2
      shift 2
      ;;
    --binary)
      (($# >= 2)) || die "--binary requires a value"
      BINARY=$2
      shift 2
      ;;
    --cleanup)
      CLEANUP_ONLY=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      die "unknown option: $1"
      ;;
  esac
done

[[ $EUID -eq 0 ]] || die "run this script with sudo (network namespace setup requires root)"
require_command ip
require_command tc

if $CLEANUP_ONLY; then
  remove_network
  echo "removed local load-test network resources"
  exit 0
fi

require_command awk
require_command curl
require_command date

[[ $ENDPOINTS =~ ^[0-9]+$ ]] || die "--endpoints must be an integer"
((ENDPOINTS >= 1 && ENDPOINTS <= 8000)) ||
  die "--endpoints must be between 1 and 8000"
[[ $PORT =~ ^[0-9]+$ ]] || die "--port must be an integer"
((PORT >= 1 && PORT <= 65535)) || die "--port must be between 1 and 65535"
[[ $LOSS =~ ^([0-9]+([.][0-9]+)?)%$ ]] ||
  die "--loss must be a percentage such as 1% or 0.5%"
awk -v loss="${LOSS%\%}" 'BEGIN { exit !(loss >= 0 && loss <= 100) }' ||
  die "--loss must be between 0% and 100%"
[[ $DELAY == "0" || $DELAY =~ ^[0-9]+([.][0-9]+)?(us|ms|s)$ ]] ||
  die "--delay must be 0 or a duration such as 10ms or 1s"
readonly DURATION_SECONDS="$(duration_seconds "$DURATION")"
[[ -x $BINARY ]] ||
  die "exporter binary not found or not executable: ${BINARY}; run 'make build' first"

if ip netns list | awk '{print $1}' | grep -Fxq "$NETNS" ||
  ip link show "$HOST_IF" >/dev/null 2>&1; then
  die "stale load-test network exists; run this script with --cleanup first"
fi
if ip route show "$TARGET_CIDR" | grep -q .; then
  die "route ${TARGET_CIDR} already exists; choose a host without that route"
fi

WORK_DIR="$(mktemp -d /tmp/pingwatch-load-test.XXXXXXXX)"
readonly TARGET_FILE="${WORK_DIR}/targets.csv"
readonly CONFIG_FILE="${WORK_DIR}/pingwatch.yaml"
readonly LOG_FILE="${WORK_DIR}/exporter.log"
readonly METRICS_FILE="${WORK_DIR}/metrics.latest"
readonly SAMPLES_FILE="${WORK_DIR}/runtime-samples.csv"
trap cleanup EXIT INT TERM

awk -v endpoints="$ENDPOINTS" 'BEGIN {
  print "enabled,hostname,target"
  for (i = 0; i < endpoints; i++) {
    third = int(i / 250)
    fourth = (i % 250) + 1
    printf "true,load-%04d,198.19.%d.%d\n", i + 1, third, fourth
  }
}' >"$TARGET_FILE"

cat >"$CONFIG_FILE" <<EOF
version: 1
server:
  listen: "127.0.0.1:${PORT}"
  read_header_timeout: 5s
  write_timeout: 15s
  idle_timeout: 60s
  shutdown_timeout: 15s
  max_concurrent_scrapes: 2
probe:
  interval: 1s
  timeout: 2000ms
  payload_size: 56
  address_family: ipv4
icmp:
  socket_mode: datagram
  ipv6_enabled: false
source:
  interface: ""
  ipv4: ""
  ipv6: ""
dns:
  refresh: 5m
  retry: 30s
  timeout: 3s
  stale: 1h
  jitter: 10%
  multiple: all
  max_concurrent: 50
reload:
  interval: 5s
scheduler:
  max_send_lag: 100ms
  send_queue_size: 1024
tracker:
  event_queue_size: 16384
limits:
  max_targets: 10000
  max_endpoints: 10000
  max_groups: 100
  max_target_file_size: 1MiB
  max_label_value_length: 256
groups:
  - name: local-load-test
    targets_file: ${TARGET_FILE}
    labels:
      scenario: local
EOF

echo "creating isolated responder network"
ip netns add "$NETNS"
ip link add "$HOST_IF" type veth peer name "$NS_IF"
ip addr add "$LINK_HOST" dev "$HOST_IF"
ip link set "$HOST_IF" up
ip link set "$NS_IF" netns "$NETNS"
ip netns exec "$NETNS" ip link set lo up
ip netns exec "$NETNS" ip addr add "$LINK_NS" dev "$NS_IF"
ip netns exec "$NETNS" ip link set "$NS_IF" up
ip netns exec "$NETNS" ip route add local "$TARGET_CIDR" dev lo
ip route add "$TARGET_CIDR" via "$LINK_GATEWAY" dev "$HOST_IF"

if [[ $LOSS != "0%" || $DELAY != "0" ]]; then
  netem=(tc qdisc replace dev "$NS_IF" root netem)
  [[ $LOSS == "0%" ]] || netem+=(loss "$LOSS")
  [[ $DELAY == "0" ]] || netem+=(delay "$DELAY")
  ip netns exec "$NETNS" "${netem[@]}"
fi

echo "validating generated configuration and ICMP socket"
"$BINARY" \
  --config.file="$CONFIG_FILE" \
  --config.check \
  --config.check-sockets \
  --log.format=text >>"$LOG_FILE" 2>&1

echo "starting ${ENDPOINTS}-endpoint test for ${DURATION} (loss=${LOSS}, delay=${DELAY})"
"$BINARY" \
  --config.file="$CONFIG_FILE" \
  --log.format=text >>"$LOG_FILE" 2>&1 &
EXPORTER_PID=$!

readonly METRICS_URL="http://127.0.0.1:${PORT}/metrics"
readonly READY_URL="http://127.0.0.1:${PORT}/readyz"
ready=false
for ((attempt = 1; attempt <= 60; attempt++)); do
  if curl -fsS "$READY_URL" >/dev/null 2>&1; then
    ready=true
    break
  fi
  if ! kill -0 "$EXPORTER_PID" 2>/dev/null; then
    wait "$EXPORTER_PID" || true
    die "exporter exited before becoming ready; see ${LOG_FILE}"
  fi
  sleep 1
done
$ready || die "exporter did not become ready within 60 seconds"

echo "timestamp,ready,endpoints,pending,tracker_queue,result_queue,window_start,sched_missed,send_errors,unknown,rss_bytes,cpu_seconds,goroutines" \
  >"$SAMPLES_FILE"

record_sample() {
  curl -fsS "$METRICS_URL" -o "$METRICS_FILE"
  local timestamp
  timestamp="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  LATEST_SAMPLE="$(awk -v timestamp="$timestamp" '
    function matches(name) {
      return $1 == name || index($1, name "{") == 1
    }
    matches("pingwatch_ready") { ready += $2 }
    matches("pingwatch_endpoints") { endpoints += $2 }
    matches("pingwatch_pending") { pending += $2 }
    matches("pingwatch_queue_depth") && $1 ~ /queue="tracker"/ { tracker_queue += $2 }
    matches("pingwatch_queue_depth") && $1 ~ /queue="result"/ { result_queue += $2 }
    matches("pingwatch_window_start_seconds") { window = $2 }
    matches("pingwatch_sched_missed_total") { missed += $2 }
    matches("pingwatch_send_errors_total") { send_errors += $2 }
    matches("pingwatch_recv_total") && $1 ~ /outcome="unknown"/ { unknown += $2 }
    matches("process_resident_memory_bytes") { rss += $2 }
    matches("process_cpu_seconds_total") { cpu += $2 }
    matches("go_goroutines") { goroutines += $2 }
    END {
      printf "%s,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.0f,%.3f,%.0f\n",
        timestamp, ready, endpoints, pending, tracker_queue, result_queue, window, missed, send_errors,
        unknown, rss, cpu, goroutines
    }
  ' "$METRICS_FILE")"
  echo "$LATEST_SAMPLE" >>"$SAMPLES_FILE"
}

report_progress() {
  local elapsed=$1
  ((elapsed >= NEXT_PROGRESS_SECONDS)) || return 0

  local timestamp ready_count endpoint_count pending_count tracker_queue result_queue window_start
  local missed_count send_error_count unknown_count rss_bytes cpu_seconds goroutines
  IFS=, read -r timestamp ready_count endpoint_count pending_count tracker_queue result_queue window_start \
    missed_count send_error_count unknown_count rss_bytes cpu_seconds goroutines \
    <<<"$LATEST_SAMPLE"

  local elapsed_text rss_mib window_lag
  printf -v elapsed_text '%02d:%02d:%02d' \
    "$((elapsed / 3600))" "$(((elapsed % 3600) / 60))" "$((elapsed % 60))"
  rss_mib="$(awk -v bytes="$rss_bytes" 'BEGIN { printf "%.1f", bytes / 1024 / 1024 }')"
  if [[ $window_start == "0" ]]; then
    window_lag="n/a"
  else
    window_lag="$(( $(date +%s) - window_start ))s"
  fi

  echo "progress elapsed=${elapsed_text}/${DURATION} ready=${ready_count}" \
    "endpoints=${endpoint_count} pending=${pending_count}" \
    "queues=tracker:${tracker_queue}/result:${result_queue}" \
    "window_lag=${window_lag} sched_missed=${missed_count}" \
    "send_errors=${send_error_count} unknown=${unknown_count} rss=${rss_mib}MiB" \
    "cpu=${cpu_seconds}s goroutines=${goroutines}"

  while ((NEXT_PROGRESS_SECONDS <= elapsed)); do
    NEXT_PROGRESS_SECONDS=$((NEXT_PROGRESS_SECONDS + 60))
  done
}

START_SECONDS=$SECONDS
while ((SECONDS - START_SECONDS < DURATION_SECONDS)); do
  if ! kill -0 "$EXPORTER_PID" 2>/dev/null; then
    wait "$EXPORTER_PID" || true
    die "exporter exited during the test; see ${LOG_FILE}"
  fi
  record_sample || die "failed to scrape exporter metrics"
  elapsed=$((SECONDS - START_SECONDS))
  report_progress "$elapsed"
  remaining=$((DURATION_SECONDS - elapsed))
  ((remaining <= 0)) && break
  ((remaining < 30)) && sleep "$remaining" || sleep 30
done
record_sample || die "failed to scrape final exporter metrics"
report_progress "$((SECONDS - START_SECONDS))"

ready_value="$(metric_sum pingwatch_ready "$METRICS_FILE")"
endpoint_value="$(metric_sum pingwatch_endpoints "$METRICS_FILE")"
initialized_value="$(metric_sum pingwatch_initialized "$METRICS_FILE")"
missed_value="$(metric_sum pingwatch_sched_missed_total "$METRICS_FILE")"
send_error_value="$(metric_sum pingwatch_send_errors_total "$METRICS_FILE")"
missing_value="$(awk '
  index($1, "pingwatch_probes{") == 1 && $1 ~ /result="missing"/ { sum += $2 }
  END { print sum + 0 }
' "$METRICS_FILE")"
success_value="$(awk '
  index($1, "pingwatch_probes{") == 1 && $1 ~ /result="success"/ { sum += $2 }
  END { print sum + 0 }
' "$METRICS_FILE")"
timeout_value="$(awk '
  index($1, "pingwatch_probes{") == 1 && $1 ~ /result="timeout"/ { sum += $2 }
  END { print sum + 0 }
' "$METRICS_FILE")"
unknown_value="$(awk '
  index($1, "pingwatch_recv_total{") == 1 && $1 ~ /outcome="unknown"/ { sum += $2 }
  END { print sum + 0 }
' "$METRICS_FILE")"
read -r window_endpoint_value invalid_endpoint_value < <(awk '
  index($1, "pingwatch_probes{") == 1 {
    key = $1
    sub(/,result="[^"]+"/, "", key)
    if (!(key in totals)) {
      endpoint_count++
    }
    totals[key] += $2
  }
  END {
    for (key in totals) {
      if (totals[key] < 59 || totals[key] > 61) {
        invalid_count++
      }
    }
    print endpoint_count + 0, invalid_count + 0
  }
' "$METRICS_FILE")
window_value="$(metric_sum pingwatch_window_start_seconds "$METRICS_FILE")"

result=PASS
[[ $ready_value == "1" ]] || result=FAIL
[[ $endpoint_value == "$ENDPOINTS" ]] || result=FAIL
[[ $initialized_value == "$ENDPOINTS" ]] || result=FAIL
[[ $missed_value == "0" ]] || result=FAIL
[[ $send_error_value == "0" ]] || result=FAIL
[[ $missing_value == "0" ]] || result=FAIL
[[ $unknown_value == "0" ]] || result=FAIL

valid_value=$((success_value + timeout_value))
total_value=$((valid_value + missing_value))
nominal_value=$((ENDPOINTS * 60))
delta_value=$((total_value - nominal_value))
if [[ $window_value != "0" ]]; then
  [[ $window_endpoint_value == "$ENDPOINTS" ]] || result=FAIL
  [[ $invalid_endpoint_value == "0" ]] || result=FAIL
  if [[ $LOSS == "0%" && $DELAY == "0" ]]; then
    [[ $timeout_value == "0" ]] || result=FAIL
  fi
fi
loss_ratio="n/a"
if ((valid_value > 0)); then
  loss_ratio="$(awk -v timeout="$timeout_value" -v valid="$valid_value" \
    'BEGIN { printf "%.6f", timeout / valid }')"
fi

echo
echo "result=${result}"
echo "ready=${ready_value} endpoints=${endpoint_value} initialized=${initialized_value}"
echo "sched_missed=${missed_value} send_errors=${send_error_value} unknown=${unknown_value}"
echo "latest_window_start=${window_value} success=${success_value} timeout=${timeout_value}" \
  "missing=${missing_value} total=${total_value} nominal=${nominal_value}" \
  "delta=${delta_value} window_endpoints=${window_endpoint_value}" \
  "invalid_endpoint_counts=${invalid_endpoint_value} loss_ratio=${loss_ratio}"

if [[ $window_value == "0" ]]; then
  echo "note: no complete UTC minute was published; use a longer duration for minute aggregation checks"
fi
[[ $result == "PASS" ]] || exit 1
