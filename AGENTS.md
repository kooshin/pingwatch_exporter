# PingWatch Exporter implementation guide

This file is the source of truth for implementing `pingwatch_exporter`.
It applies to the entire repository. When code, tests, examples, and other
documentation disagree with this file, follow this file unless the user has
explicitly changed the design.

## 1. Product goal

Build a Linux-only Prometheus exporter that continuously probes IPv4/IPv6
endpoints with ICMP at a one-second interval and makes the following visible:

- whether packet loss occurred in each exact UTC minute;
- how much packet loss occurred in that minute;
- the average successful round-trip time in that minute;
- whether the exporter itself failed to schedule, send, receive, resolve, or
  aggregate probes correctly.

The primary use case is determining the minute in which a network impact
occurred. Second-level incident timing is out of scope for the initial release.

The supported and tested performance baseline is 5,000 expanded endpoints.
The default configuration safety limit is 10,000 expanded endpoints so an
operator can deliberately run a larger installation, but performance above
5,000 endpoints is not guaranteed by the initial release. A target is one
enabled CSV row; an endpoint is one concrete IP address after DNS expansion.

The project and binary name are `pingwatch_exporter`. The systemd service name
is `pingwatch-exporter.service`.

## 2. Non-negotiable design decisions

- Initial release supports Linux only.
- Use Go and `log/slog`.
- Parse YAML with `go.yaml.in/yaml/v3`.
- Use datagram ICMP sockets through `golang.org/x/net/icmp`; do not use one
  process or socket per target.
- Use the default routing table only.
- VRFs, network namespaces, and IPv6 link-local targets are out of scope.
- IPv4 capability is always enabled and cannot be disabled globally. Open the
  required default IPv4 datagram socket at startup even when the current target
  set contains no IPv4 endpoint; failure is fatal.
- IPv6 is configurable and disabled by default.
- When IPv6 is enabled, open the required default IPv6 datagram socket at
  startup even when the current target set contains no IPv6 endpoint; failure
  is fatal.
- Allow an optional source interface and source address per address family.
  Let the OS select them when omitted.
- Use Linux `SO_BINDTODEVICE` when a source interface is configured.
- Reload configuration automatically and transactionally.
- Do not log normal successful or timed-out probe results.
- Keep missing observations separate from network packet loss.
- Do not count probes left unfinished during shutdown as packet loss.
- Prometheus is expected to scrape every 30 seconds.
- The performance acceptance baseline is 5,000 endpoints, one probe per second,
  continuously for 24 hours.

Do not replace fixed-minute exporter aggregation with a sliding window or a
PromQL-only `increase()` design.

## 3. Recommended package boundaries

Keep components independently testable. Prefer a structure equivalent to:

```text
cmd/pingwatch_exporter/    CLI, process lifecycle, signal handling
internal/config/           YAML/JSON/CSV parsing, normalization, validation
internal/dns/              FQDN resolution and refresh
internal/icmp/             socket pool, sender, receiver, packet codec
internal/scheduler/        phase assignment and probe scheduling
internal/tracker/          pending probes, deadlines, reply matching
internal/aggregate/        UTC minute buckets and published snapshots
internal/metrics/          Prometheus collectors
internal/server/           metrics, health, and readiness HTTP endpoints
internal/reload/           polling, hashing, transactional config changes
internal/model/            shared immutable domain types, if needed
```

Package names may differ when a simpler layout is demonstrably clearer. Avoid
cycles and large packages that combine networking, aggregation, and exposition.
Do not expose internal implementation types without a concrete need.

## 4. Probe lifecycle and result semantics

During normal active operation, every scheduled probe ends in exactly one
exported outcome:

| Outcome | Meaning | Included in packet-loss denominator |
| --- | --- | --- |
| `success` | A valid matching ICMP reply arrived before the deadline | Yes |
| `timeout` | A probe was successfully sent, but no valid reply arrived before the deadline | Yes |
| `missing` | No valid network observation was made because of exporter-side conditions | No |

The internal lifecycle also has a terminal `canceled` state. Use it when a
probe is intentionally abandoned because of graceful shutdown, endpoint
removal, DNS address removal, configuration replacement, or process-wide
cancellation. `canceled` is not an exported probe result, is not aggregated,
and must not increment `pingwatch_probes`. A probe must transition to exactly
one of `success`, `timeout`, `missing`, or `canceled`.

Examples of `missing` include excessive scheduler lag, full send queue, send
failure, and other local failures that prevent a valid observation for a known
scheduled probe opportunity. A malformed, foreign, unknown, or late reply does
not turn a probe into success. Late replies must not revise an already finalized
timeout.

Use a default timeout of 2 seconds and default payload size of 56 bytes.
`payload_size` is the ICMP Echo data portion and excludes the ICMP header,
equivalent to the meaning of `ping -s 56`. Record `SentAt` only after a
successful send.

Attribute results to UTC minutes as follows:

- `success` and `timeout`: the minute containing the actual `SentAt`;
- pre-send `missing`, including send lag, queue full, and send error: the minute
  containing the intended `ScheduledAt`;
- skipped wall-clock minutes caused by a forward clock jump: publish no
  endpoint-minute samples; record the jump only in exporter-internal metrics.

Never attribute a timeout to the minute in which its deadline was processed.
Store both `ScheduledAt` and `SentAt` where applicable.

On graceful shutdown, stop new scheduling and sending, then cancel unfinished
pending probes. Do not classify them as timeout or missing.

## 5. ICMP identity and reply matching

Use this version 1 ICMP Echo data format:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | ASCII magic `PWAT` |
| 4 | 1 | Version, currently `1` |
| 5 | 3 | Reserved, all zero |
| 8 | 8 | Per-process instance ID |
| 16 | 8 | Probe ID |
| 24 | Remaining | Zero-filled, reserved for future versions |

Encode integers in network byte order. Generate the unsigned 64-bit instance ID
with `crypto/rand` at process start and reject zero. Start the unsigned 64-bit
probe ID at 1 and increment it for every scheduled probe opportunity. The
minimum valid configured payload size is 24 bytes.

Match replies primarily by payload instance ID and probe ID, then verify source
address and address family. ICMP identifier and sequence number are supplemental
checks only. Sequence wraparound is normal and must not cause ambiguity.
Unsigned 64-bit counter wraparound does not require special operational
handling, but code must not incorrectly assume signed values.

Only a valid Echo Reply can produce `success`. Handle receive classifications
as follows:

| Receive classification | Behavior |
| --- | --- |
| `matched` | First valid Echo Reply; complete the pending probe as success |
| `duplicate` | Valid Reply for a probe already completed successfully |
| `late` | Valid Reply received after its logical deadline, whether timeout decision has occurred yet or not |
| `unknown` | Structurally valid payload with an unknown probe ID |
| `malformed` | Too short, bad magic/version, or otherwise invalid payload |
| `foreign` | Valid PingWatch payload for another process instance or wrong source/family |
| `icmp_error` | Destination Unreachable, Time Exceeded, Packet Too Big, or another non-Echo ICMP error |

Do not complete a probe early from an ICMP error in the initial release. Record
the receive classification and let the probe wait until its normal deadline; it
becomes `timeout` if no valid Echo Reply arrives. Keep a small bounded
recent-completion cache through at least `probe.timeout` so duplicate and late
Replies can be distinguished from unknown packets.

Classify in this order: packet structure and version, process instance, probe
lookup/recent cache, expected source/family, and logical deadline. A valid Reply
for a still-pending probe with `ReceivedAt > deadline` is `late`, does not
complete it as success, and leaves it to reach timeout decision normally.

Retain recent completions for
`maximum effective timeout + 400ms`. Bound the cache to:

```text
limits.max_endpoints
* (ceil(maximum effective timeout / probe.interval) + 2)
```

Evict by completion time. If the defensive capacity is reached, evict the
oldest entry; this may classify an unusually late duplicate as `unknown` but
must not change any probe result.

## 6. Sockets and asynchronous pipeline

Pool sockets by:

```text
address family + source interface + source address
```

Groups with the same key share one socket. For each socket, use a bounded send
queue and a dedicated sender. Use a receiver per socket and send received
packets to the central tracker. The intended flow is:

```text
scheduler -> bounded socket queue -> socket sender -> ICMP socket
                                                  -> receiver -> tracker
tracker -> success/timeout result -> aggregator
```

The scheduler must never block on network I/O. Queue saturation produces a
`missing` result and an internal metric; it must not block the central
scheduler.

Use a bounded send queue of 1,024 entries per socket and one bounded central
tracker event queue of 16,384 entries. Sender queue saturation is a per-probe
`missing` result with reason `queue_full`.

Never silently drop a decoded receive event or tracker/aggregator result. The
receiver may use a non-blocking enqueue to the tracker queue, but if that queue
is full it must signal a fatal internal-overload error immediately. Set
readiness to 0, cancel all pending and queued probes as `canceled`, and terminate
the process non-zero before publishing further timeout results. Treat any
downstream queue saturation that could lose a valid Reply the same way. This
fail-closed behavior prevents exporter overload from being reported as network
packet loss.

Before each `WriteTo`, the sender must check
`now - ScheduledAt <= max_send_lag`. If it is too late, do not send and complete
the probe as `missing` with reason `send_lag`. Set the socket write deadline no
later than `ScheduledAt + max_send_lag`; write deadline and other local write
failures are `missing`. Clear or replace the deadline before the next send.

Treat socket sender, receiver, scheduler, tracker, aggregator, reloader, and
HTTP server goroutines as supervised critical components. Use structured
concurrency, such as `errgroup`, so an unexpected critical goroutine exit
terminates the process with a non-zero status.

Required socket creation failure at startup is fatal. An unrecoverable runtime
socket or receiver failure is also fatal so systemd can restart the process.
During reload, failure to create a newly required socket rejects the entire new
configuration and leaves the old generation active.

`SO_BINDTODEVICE` can require `CAP_NET_RAW` depending on the environment.
Document this and provide an appropriate systemd capability configuration.

## 7. Scheduler

Use one central min-heap scheduler. Do not create one ticker or one long-lived
goroutine per target.

Assign deterministic, stable phases across each one-second interval, using a
stable hash of the logical endpoint identity. With 5,000 endpoints, the
distribution should be approximately five sends per millisecond rather than a
burst at the second boundary.

Construct the phase key as UTF-8 fields separated by one NUL byte:

```text
group
normalized target
concrete address
family
socket key
```

Use standard-library FNV-1a 64-bit and calculate:

```text
phase = hash(phase_key) mod 1 second
```

CSV row order, YAML ordering, and DNS answer ordering must not affect the
phase. Use the next UTC second boundary plus the phase for the first schedule,
then advance deadlines from a monotonic-time anchor. Do not repeatedly schedule
from `time.Now()`, which would accumulate drift. After a detected wall-clock
jump, rebuild the wall/monotonic anchor without catch-up sends and apply the
clock-jump rules below.

Default values:

```yaml
probe:
  interval: 1s

scheduler:
  max_send_lag: 100ms
```

Do not perform catch-up bursts. When a scheduled send is more than
`max_send_lag` late, emit `missing`, increment the appropriate internal metric,
and schedule the next regular occurrence.

The initial release accepts only `probe.interval: 1s`. Keep the field in the
schema for future compatibility, but reject any other value.

## 8. Pending-probe tracker and timeouts

Use one central tracker with:

- a map keyed by probe identity for reply lookup;
- a deadline min-heap;
- one timer adjusted to the next deadline.

Do not create one timeout timer or goroutine per probe. Ensure every probe can
be completed at most once despite reply/timeout races.

Capture `ReceivedAt` from monotonic time immediately after the socket read.
Define the logical deadline as `SentAt + effective timeout`. A Reply is timely
when `ReceivedAt <= deadline`, even if the tracker processes its queued event
slightly later. Keep a probe pending until `deadline + 400ms` to allow bounded
in-process delivery, then decide timeout if no timely Reply was observed. Key
the deadline heap by this decision time while retaining the logical deadline
for Reply classification and metrics.

RTT calculations must use Go monotonic time. UTC wall time is used only for
minute-window placement and Prometheus timestamps.

## 9. DNS and endpoint expansion

Resolve FQDNs:

- during startup validation/loading;
- when an enabled FQDN is added or changed by reload;
- periodically according to `dns.refresh`;
- after failures according to `dns.retry`.

Defaults:

```yaml
dns:
  refresh: 5m
  retry: 30s
  timeout: 3s
  stale: 1h
  jitter: 10%
  multiple: all
  max_concurrent: 50
```

Probe all usable addresses returned for a target when `multiple: all`.
The logical CSV row may therefore expand into several endpoints. The
`max_endpoints` limit applies after expansion.

Address-family behavior:

- IPv4 literals are used directly.
- IPv6 literals require `icmp.ipv6_enabled: true`.
- With IPv6 disabled, do not open an IPv6 socket and do not use AAAA results.
- With IPv6 enabled, both usable A and AAAA results may be monitored.
- IPv6 link-local addresses are rejected in the initial release.
- If one family has no usable DNS result, continue monitoring usable addresses
  in the other enabled family.
- Retain the last usable resolution only up to `dns.stale`; expose unresolved
  state separately.

Normal process startup must continue when one or more enabled FQDNs cannot be
resolved. Such targets have no active endpoint, are not scheduled, and are
counted by `pingwatch_unresolved`. Do not generate one `missing` probe per
second for an unresolved target.

Measure `dns.stale` from the most recent successful resolution that returned at
least one usable address. On lookup error or zero usable addresses, keep the
last usable address set until it becomes stale. At the stale deadline, remove
those endpoints, cancel their pending probes, and continue retrying DNS. A
subsequent usable resolution creates new endpoints and follows the complete
minute rules.

The initial release accepts only `dns.multiple: all`. Apply jitter independently
per target using a random value uniformly distributed within plus or minus the
configured percentage. DNS answer ordering is not semantically significant.

Newly resolved addresses begin scheduling immediately but do not publish a
partial minute. Removed addresses stop receiving new probes; unfinished probes
for them are canceled and are not counted as network loss.

Apply DNS refreshes transactionally per complete runtime generation. If a
refresh would exceed `limits.max_endpoints`, reject that resolution update,
retain the previous usable resolution, and expose/log the bounded failure
reason. Do not activate only a subset of newly returned addresses.

## 10. Fixed UTC minute aggregation

Use UTC tumbling windows:

```text
[12:00:00, 12:01:00)
```

Do not use a sliding window. Maintain enough current/previous buckets to accept
results until their deadlines. For each window, calculate:

```text
FinalizeAt =
  max(
    window end + max_send_lag,
    maximum deadline of every successfully sent probe in the window
  )
  + 400ms safety margin
```

For the default 2-second timeout, a window ending at `12:01:00` finalizes at
approximately `12:01:02.4`. A group timeout override can delay publication up
to the configured 30-second maximum. Store the calculated `FinalizeAt` with the
window and test boundary behavior. Results received after `FinalizeAt` cannot
change the immutable published snapshot.

Track the number of unfinished scheduled opportunities per endpoint/window.
Finalize only when wall time has reached `FinalizeAt` and that unfinished count
is zero. Every success, timeout, missing, or canceled transition decrements the
count exactly once. A window made partial by cancellation is omitted. Never
publish a partial snapshot merely because the wall-clock finalization timer
fired while tracker events remained queued.

Publish only complete minutes:

- omit the startup partial minute;
- omit the partial minute for a newly added or newly enabled target;
- omit the partial minute for a newly resolved endpoint;
- after restart, omit the partial restart minute;
- do not persist aggregation state in the initial release.

An endpoint has a complete minute only when the same runtime endpoint identity
was active at or before the UTC minute boundary and remained active through the
window end. A change to group, hostname, normalized target, concrete address,
family, source/socket key, timeout, payload size, or any exported label creates
a new runtime endpoint identity and makes that transition minute partial for
both identities.

Create an immutable snapshot for the most recently finalized minute and replace
it atomically. A value at an already published timestamp must never change.
The metrics endpoint reads only the precomputed snapshot and must not aggregate
or resolve targets during a scrape.

The loss ratio is:

```text
timeout / (success + timeout)
```

If `success + timeout == 0`, omit `pingwatch_loss_ratio` for that endpoint and
minute. If `success == 0`, omit `pingwatch_rtt_avg_seconds`. Still publish the
per-result counts needed to distinguish timeout and missing conditions.

For every endpoint with a complete minute, always emit all three
`pingwatch_probes` result series. Emit zero for outcomes that did not occur. If
the endpoint did not have a complete minute, emit none of its completed-minute
series.

## 11. Clock jumps

Use monotonic time for RTT and wall-clock UTC for window selection.

- Never publish a timestamp less than or equal to the last published minute.
- On a backward wall-clock jump, discard affected windows until wall time has
  caught up to the last published minute.
- On a forward wall-clock jump, do not synthesize loss for skipped minutes;
  publish no endpoint-minute samples for those skipped wall-clock minutes.
- Detect a jump by comparing elapsed wall time with elapsed monotonic time. A
  difference whose absolute value exceeds one second is a jump; smaller NTP
  slews are not.
- Increment `pingwatch_clock_jumps_total{direction="forward|backward"}`.

Document chrony or another NTP implementation as an operational prerequisite.

## 12. Prometheus metrics

### 12.1 Standard endpoint labels

Use these labels on per-endpoint metrics:

```text
group, hostname, target, address, family
```

- `group`: YAML group name.
- `hostname`: required CSV hostname.
- `target`: normalized original CSV IP address or FQDN.
- `address`: concrete probed IP address.
- `family`: `ipv4` or `ipv6`.

Add merged custom labels after the standard labels. The `pingwatch_probes`
metric additionally has a `result` label.

Keep label cardinality bounded. Never use error strings, timestamps, probe IDs,
resolved failure text, or other unbounded values as labels.

### 12.2 Completed-minute endpoint metrics

| Metric | Type | Semantics |
| --- | --- | --- |
| `pingwatch_loss_ratio` | Gauge | `timeout / (success + timeout)` for the last completed minute; omit when denominator is zero |
| `pingwatch_probes{result="success|timeout|missing"}` | Gauge | Outcome counts for the last completed minute |
| `pingwatch_rtt_avg_seconds` | Gauge | Average RTT of successful probes; omit when there are no successes |

Use a custom collector and `prometheus.NewMetricWithTimestamp` so these metrics
carry the UTC window-start timestamp. Never add explicit timestamps to current
state or exporter-internal metrics.

### 12.3 Current endpoint state

| Metric | Type | Semantics |
| --- | --- | --- |
| `pingwatch_target_up` | Gauge | Last valid result: 1 for success, 0 for timeout; `missing` does not change it |
| `pingwatch_initialized` | Gauge | 1 after the target has completed its first valid success or timeout |

These metrics use the scrape timestamp. Before the first valid result,
`pingwatch_initialized` is 0. Avoid presenting an uninitialized target as
confirmed down. Despite the metric name, these are concrete endpoint metrics
and use the full standard label set including `address` and `family`. Removing
an endpoint removes both series from subsequent scrapes. Re-adding the same
endpoint starts it uninitialized unless its state remains continuously owned by
the unchanged active runtime generation.

### 12.4 Published-window marker

Expose exactly one unlabeled series:

```text
pingwatch_window_start_seconds
```

Its value is the Unix timestamp of the currently published minute start, while
the sample itself uses the normal scrape timestamp. It allows dashboards and
alerts to detect stalled aggregation:

```promql
time() - pingwatch_window_start_seconds > 180
```

The exporter retains and exposes only the most recently finalized minute.
Minute-history durability therefore depends on Prometheus successfully scraping
each published snapshot. At a 30-second scrape interval there are normally two
opportunities to collect a minute, but consecutive failed scrapes can
permanently miss an intermediate minute. The initial release does not provide a
backfill API or persist finalized windows.

### 12.5 Exporter-internal metrics

Implement at least:

```text
pingwatch_ready
pingwatch_ipv6_enabled
pingwatch_targets{group}
pingwatch_endpoints{group,family}
pingwatch_unresolved{group}
pingwatch_pending
pingwatch_socket_up{family,interface,source}
pingwatch_sched_missed_total{reason="queue_full|send_lag"}
pingwatch_sched_lag_seconds
pingwatch_send_errors_total{family,reason}
pingwatch_recv_total{family,outcome="matched|duplicate|late|unknown|malformed|foreign|icmp_error"}
pingwatch_dns_total{result="success|error|no_usable_address"}
pingwatch_config_generation
pingwatch_config_last_reload_seconds
pingwatch_reload_ok
pingwatch_reloads_total{result}
pingwatch_clock_jumps_total{direction="forward|backward"}
pingwatch_build_info
```

Use bounded, enumerated `reason`, `outcome`, and `result` values. For an
automatically selected socket interface or source address, use the stable value
`auto`. Enable the standard Go runtime and process collectors.

Histogram buckets for scheduler lag must focus on sub-second scheduling
accuracy and remain fixed. Do not add target labels to internal aggregate
metrics unless listed above.

Use these exact internal metric semantics:

| Metric | Semantics |
| --- | --- |
| `pingwatch_targets{group}` | Enabled CSV row count, including currently unresolved FQDNs |
| `pingwatch_endpoints{group,family}` | Concrete IP endpoints currently scheduled |
| `pingwatch_unresolved{group}` | Enabled FQDN targets with no currently usable, non-stale address |
| `pingwatch_pending` | Successfully sent probes awaiting Reply or deadline |
| `pingwatch_ipv6_enabled` | 1 when configured true, otherwise 0 |
| `pingwatch_ready` | 1 exactly when the scheduler is running and all sockets required by the active configuration are healthy |
| `pingwatch_socket_up{family,interface,source}` | 1 for each open required socket key; set to 0 when failure is detected before process termination |
| `pingwatch_sched_missed_total{reason}` | Pre-send missing opportunities, with `reason="queue_full|send_lag"` |
| `pingwatch_send_errors_total{family,reason}` | Failed socket writes classified into the fixed reasons below |
| `pingwatch_recv_total{family,outcome}` | Received packets classified exactly by the receive table above |
| `pingwatch_dns_total{result}` | Completed lookups: `success` means at least one usable address, `no_usable_address` means a successful query with none, and `error` means lookup failure |
| `pingwatch_config_generation` | Starts at 1 after initial config activation; increments only after a semantically changed successful config reload, never for DNS-only changes |
| `pingwatch_config_last_reload_seconds` | Unix time of initial config activation or the most recent semantically changed successful config reload; no-op and DNS-only changes do not update it |
| `pingwatch_reload_ok` | 1 after successful initial load or last config reload attempt, otherwise 0; DNS refresh does not change it |
| `pingwatch_reloads_total{result}` | Config reload attempts after startup with `result="success|failure|noop"`; initial load and DNS refreshes are excluded |
| `pingwatch_sched_lag_seconds` | Unlabeled Histogram of non-negative actual send-attempt time minus ScheduledAt |
| `pingwatch_build_info` | Constant 1 with `version`, `revision`, and `goversion` labels |

Use only these `pingwatch_send_errors_total` reason values:

```text
write_timeout
network_unreachable
permission
invalid_argument
closed
other
```

Map errors with `errors.Is` and typed syscall errors. Never put raw error text in
a label. `pingwatch_window_start_seconds` is absent before the first finalized
full UTC minute. Once aggregation has started, advance it every complete UTC
minute even when there are zero active endpoints or every FQDN is unresolved.

Use these fixed buckets for `pingwatch_sched_lag_seconds`:

```text
0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
0.05, 0.1, 0.25, 0.5, 1.0
```

## 13. Main YAML configuration

The configuration must support this shape:

```yaml
version: 1

server:
  listen: ":9427"
  read_header_timeout: 5s
  write_timeout: 15s
  idle_timeout: 60s
  shutdown_timeout: 15s
  max_concurrent_scrapes: 2

probe:
  interval: 1s
  timeout: 2000ms
  payload_size: 56
  address_family: all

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
  max_targets: 6000
  max_endpoints: 10000
  max_groups: 100
  max_target_file_size: 1MiB
  max_label_value_length: 256

groups:
  - name: core-routers
    targets_file: targets/core-routers.csv
    probe:
      timeout: 2000ms
      address_family: all
    source:
      interface: ""
      ipv4: ""
      ipv6: ""
    labels:
      role: core
      environment: production
```

Treat the sample as the canonical schema baseline. A group may override only
`probe.timeout`, `probe.address_family`, and the three documented `source`
fields. `probe.interval` and `probe.payload_size` are global-only in the initial
release. Omitted group fields inherit the corresponding global value. Apply the
same validation to inherited and overridden values. Do not silently accept
arbitrary YAML fields.

For group `source` fields, omission means inherit the global field. An explicit
empty string means override the global field with OS automatic selection. This
distinction allows one group to opt out of a globally configured interface or
source address.

The only valid `probe.address_family` values are:

| Value | Meaning |
| --- | --- |
| `ipv4` | Use only IPv4 addresses |
| `ipv6` | Use only IPv6 addresses; invalid when `icmp.ipv6_enabled` is false |
| `all` | Use every globally enabled family |

`all` does not enable IPv6 by itself. IPv4 capability and its default socket
remain enabled even if every group selects `ipv6`; `address_family` controls
target expansion and scheduling, not global socket capability.

Apply these validation ranges:

| Field | Initial-release rule |
| --- | --- |
| `probe.interval` | Exactly `1s` |
| `probe.timeout` | `100ms` through `30s`, inclusive |
| `probe.payload_size` | 24 through 1200 bytes, inclusive |
| `scheduler.max_send_lag` | `1ms` through `probe.interval`, inclusive |
| `scheduler.send_queue_size` | 1 through 1,000,000 |
| `tracker.event_queue_size` | 1 through 1,000,000 |
| `dns.timeout` | Greater than zero and less than or equal to `dns.retry` |
| `dns.refresh` and `dns.retry` | Greater than zero |
| `dns.stale` | Greater than or equal to `dns.refresh` |
| `dns.jitter` | 0% through 50%, inclusive |
| `server.shutdown_timeout` | Greater than zero and less than 30s |

Parse byte-size fields as either a positive YAML integer meaning bytes or a
case-sensitive string with `KiB`, `MiB`, or `GiB`. Thus `1MiB` is valid.

## 14. Target files

Use one target file per YAML group. The YAML entry determines the group.
Select the format case-insensitively by the `.csv`, `.yaml`, `.yml`, or `.json`
extension; reject other extensions. CSV files must not contain a `group` column.

YAML and JSON files use a top-level array. Each item requires string
`hostname` and `target` fields, accepts an optional boolean `enabled` field
that defaults to true, and accepts custom labels in an optional
`labels` string-to-string mapping. Reject unknown fields, duplicate mapping
keys, non-string label names or values, null items, multiple YAML documents,
and trailing JSON values.

Required header columns are:

```csv
enabled,hostname,target
```

Example:

```csv
enabled,hostname,target,site,role,environment
true,rt-tokyo-01,192.0.2.1,tokyo,core,production
true,rt-tokyo-02,router02.example.jp,tokyo,core,production
true,rt-tokyo-03,2001:db8::3,tokyo,core,production
false,rt-old-01,192.0.2.100,tokyo,core,production
```

Rules:

- Parse fields with Go's `encoding/csv` and RFC 4180 quoting behavior for
  commas and escaped double quotes.
- Accept UTF-8, an optional UTF-8 BOM, LF, and CRLF.
- Field values containing physical newlines are forbidden in the initial
  release, including quoted multiline fields. The input scanner must track CSV
  quote state and reject a physical newline while a quoted field is open.
- After that quote-aware check, ignore blank physical lines and physical lines
  whose first non-space character is `#`, then pass the remaining input to
  `encoding/csv`. Never strip a `#` line from inside an open quoted field.
- Require a header.
- Require `enabled`, `hostname`, and `target`.
- Reject duplicate header names and rows with the wrong field count.
- Accept only case-insensitive `true` and `false` for `enabled`; reject
  `yes`, `no`, `1`, and `0`.
- Require a non-empty `hostname`.
- Require `target` to be a valid IPv4 address, IPv6 address, or FQDN.
- Normalize FQDN case and trailing dot consistently before duplicate checks.
- Reject duplicate normalized targets within a group file.
- Duplicate hostnames are allowed, for example separate IPv4 and IPv6 rows for
  one device.
- A disabled row is not resolved, scheduled, exposed as a target metric, or
  counted toward enabled target/endpoint limits.
- Still validate all fields of a disabled row so enabling it later cannot
  activate invalid configuration.
- Measure `limits.max_label_value_length` in UTF-8 bytes after CSV decoding and
  before Prometheus exposition.

CSV headers are case-sensitive exact names and must not contain surrounding
whitespace. Trim surrounding ASCII whitespace from `enabled`, `hostname`, and
`target` before validation. Preserve custom label values exactly, including
leading/trailing whitespace.

Accept FQDNs only in ASCII LDH form: total normalized length at most 253 bytes,
each label 1 through 63 bytes, letters/digits/hyphens only, and no leading or
trailing hyphen. Accept one trailing dot, then remove it and lowercase the
normalized target. Reject underscores, wildcards, empty interior labels, IP
zone identifiers, and IPv4-mapped IPv6 input. Use `net/netip` canonical text for
IP normalization.

Every column other than the three required columns is a custom Prometheus
label. A non-empty CSV value overrides a YAML group label with the same name.
An empty CSV value inherits the YAML group value. If neither has a value, omit
the label.

Custom header names must match:

```regexp
[A-Za-z_][A-Za-z0-9_]*
```

Reject these reserved columns/custom label names:

```text
enabled
hostname
target
group
address
family
result
reason
outcome
direction
interface
source
job
instance
le
quantile
```

Also reject names beginning with `__`. In particular, a `group` CSV header is a
configuration error because the YAML file owns group membership.

## 15. Strict validation

Decode YAML with `yaml.Decoder.KnownFields(true)`. Accumulate independent
validation failures when practical and report file, line, and field or CSV row
and column.

Validate at least:

- schema version and unknown fields;
- all duration/range relationships;
- unique, valid group names;
- existence, size, and uniqueness of target files;
- CSV syntax and all rules above;
- IP/FQDN syntax and normalized duplicates;
- IPv6 literals, IPv6 source configuration, and IPv6-only group settings when
  IPv6 is disabled;
- source address family and source-interface compatibility;
- label names, reserved names, standard-label collisions, and value length;
- target, endpoint, group, and file-size limits;
- feasibility of DNS resolution and socket creation when requested by CLI
  validation options.

Resolve relative `targets_file` paths against the directory containing the main
YAML file, not the process working directory. Compare cleaned absolute paths
when enforcing target-file uniqueness. Symlinks are allowed, but resolve them
for uniqueness and file-size checks. YAML group label values must be strings
and are subject to the same UTF-8 byte length limit as CSV label values.

Source addresses must be IP literals, not FQDNs. When an interface is specified,
it must exist, be administratively up, support the requested family, and own
the configured source address. When a source address is specified without an
interface, it must be assigned to a local interface. Failure is a startup error
or reload rejection. An empty source address means OS selection.

Startup validation failure terminates with a non-zero status. Reload validation
failure logs the errors, increments reload failure metrics, and keeps the last
known-good generation.

Implement:

```text
--config.file PATH
--config.check
--config.resolve
--config.check-sockets
--log.level LEVEL
--log.format json|text
--version
```

`--config.check` must not start the HTTP server or scheduler.
`--config.resolve` requires `--config.check`, resolves enabled FQDNs, prints all
failures, and exits 2 if any enabled FQDN has no usable address. This stricter
diagnostic does not define normal startup behavior. `--config.check-sockets`
also requires `--config.check`, opens and closes every required socket, and
reports environmental failures as exit 2. Exit codes:

| Code | Meaning |
| --- | --- |
| 0 | Valid |
| 1 | Configuration or validation error |
| 2 | Environmental/read failure |

The successful check output should summarize configuration and target files, total rows,
enabled/disabled rows, IPv4/IPv6/FQDN targets, expanded endpoints when
resolution is requested, and custom label names. Never print secrets or
unbounded raw error data.

A custom label appearing in both YAML group labels and a CSV extra column is
not a validation conflict: a non-empty CSV cell overrides YAML and an empty
cell inherits YAML. Duplicate YAML mapping keys, duplicate CSV headers, and any
custom label colliding with a standard or reserved label are validation errors.

## 16. Automatic reload

Poll every five seconds by default. Hash the main YAML content and all referenced
target file contents; do not rely solely on modification times. `SIGHUP` triggers
the same reload path immediately.

Reload is transactional:

1. Read every candidate file into a coherent candidate generation.
2. Parse, normalize, and strictly validate it.
3. Resolve newly required names as necessary.
4. Create all newly required sockets.
5. Build the complete immutable runtime generation.
6. Atomically switch to it only after every step succeeds.
7. Retire removed runtime objects without classifying unfinished probes as
   packet loss.

On failure, keep the old generation unchanged. Never apply only the valid
groups from an invalid reload.

Serialize polling reloads, `SIGHUP`, and DNS-driven endpoint-set commits through
one generation coordinator. Coalesce overlapping triggers into one subsequent
attempt. Read the main YAML into bytes, read exactly the referenced target files,
then re-read and re-hash the main YAML and every referenced target file before
activation. If any source file changed during the candidate read, discard the
candidate and retry at the next configured reload interval.

Maintain an internal monotonically increasing runtime generation for every
successful config or DNS endpoint-set commit. This runtime generation is not a
Prometheus metric. The exported `pingwatch_config_generation` changes only for
semantic configuration reloads as defined above.

Define runtime endpoint identity from:

```text
group
hostname
normalized target
concrete address
family
socket key
effective timeout
payload size
sorted complete exported label set
```

Diff candidate and active endpoint identities. Reuse scheduler state,
`target_up`, `initialized`, complete-minute eligibility, and pending probes for
unchanged identities. Cancel only removed or changed identities. Preserve an
unchanged address when DNS answer order changes. A semantic no-op does not
increment config generation and records `result="noop"`.

Every pending probe stores its creation runtime generation, immutable runtime
endpoint identity, immutable exported label set, ScheduledAt, SentAt, and
deadline.
Never rebuild labels from the current configuration when processing a Reply or
timeout after a reload.

For `enabled: false -> true`, begin probing but wait for the first complete
minute before publishing completed-minute metrics. For `true -> false`, stop
new probes, cancel unfinished probes, and remove target series from future
snapshots so Prometheus staleness handling can remove them.

## 17. HTTP health, readiness, and scrape behavior

Expose:

- `/metrics`: Prometheus metrics;
- `/healthz`: process/HTTP server liveness;
- `/readyz`: scheduler readiness.

Readiness becomes healthy when the scheduler is running and every socket
required by the active configuration exists. With IPv6 disabled, an IPv6 socket
is not required. Do not mark the exporter ready before scheduling begins.

`/healthz` returns HTTP 200 while the HTTP process is alive, independent of
readiness. `/readyz` returns HTTP 200 when ready and HTTP 503 otherwise. Reject
an excess concurrent `/metrics` request immediately with HTTP 503 rather than
queueing it.

Use these default HTTP protections:

```text
read header timeout: 5s
write timeout:       15s
idle timeout:        60s
shutdown timeout:    15s
max concurrent scrapes: 2
```

Return `/metrics` from precomputed snapshots and current atomic state. Under the
acceptance workload it should normally complete in less than one second.

## 18. Logging

Use standard `log/slog`. Default to structured JSON. Include stable fields such
as component, group, family, socket key, configuration generation, and bounded
reason where useful.

Log:

- startup and shutdown;
- configuration generation activation/rejection;
- socket and critical goroutine failures;
- DNS state transitions and rate-limited recurring errors;
- scheduler/send degradation summaries;
- clock jumps;
- validation errors.

Do not log ordinary successful probes or ordinary timeout results. Rate-limit
or aggregate repetitive operational errors. Do not make logs the only place an
operator can detect exporter-side missing observations.

## 19. Graceful shutdown

On `SIGTERM` or `SIGINT`:

1. Set readiness to 0.
2. Stop the scheduler from creating new probes.
3. Close send queues to new work.
4. Cancel queued unsent probes.
5. Cancel pending sent probes.
6. Close sockets to interrupt blocked I/O.
7. Stop receiver, tracker, and aggregator workers.
8. Gracefully stop the HTTP server within `server.shutdown_timeout`.
9. Exit 0.

Unexpected critical component termination or shutdown timeout exits non-zero.

## 20. Prometheus and Grafana examples

Ship a Prometheus scrape example equivalent to:

```yaml
scrape_configs:
  - job_name: pingwatch
    scrape_interval: 30s
    scrape_timeout: 10s
    honor_timestamps: true
    track_timestamps_staleness: true
    static_configs:
      - targets: [pingwatch-exporter:9427]
```

The 30-second interval provides two normal scrape opportunities per finalized
minute. Do not recommend 60 seconds as the default because one missed scrape
would create a larger visibility gap.

Ship Grafana dashboard examples using:

```promql
pingwatch_loss_ratio{group="$group",target="$target"}
sum by (group) (pingwatch_loss_ratio > bool 0)
sum by (group) (pingwatch_loss_ratio == bool 1)
max by (group) (pingwatch_loss_ratio)
topk(20, pingwatch_loss_ratio)
time() - pingwatch_window_start_seconds > 180
```

Aggregation-staleness alerts must also detect the startup/absence case:

```promql
absent(pingwatch_window_start_seconds)
or
time() - pingwatch_window_start_seconds > 180
```

For loss time series, use bars, unit percent from 0 to 1, minimum interval one
minute, and do not connect null values. Display
`pingwatch_window_start_seconds * 1000` as a date/time stat when useful.

Provide alert examples for:

- exporter not ready or absent;
- aggregation window stale;
- non-zero packet loss;
- high packet loss or complete outage;
- missing probes or scheduler/send errors;
- unresolved targets;
- socket down/reload failure/clock jump.

Alerts must distinguish network timeout from exporter-side missing data.

### 20.1 Grafana provisioning

Provision Grafana automatically; do not require manual dashboard creation for
the verification environment. Commit:

```text
examples/grafana/provisioning/datasources/prometheus.yml
examples/grafana/provisioning/dashboards/pingwatch.yml
examples/grafana/dashboards/pingwatch-overview.json
```

Use the stable datasource UID `prometheus` and dashboard UID
`pingwatch-overview`. The datasource provisioning file must be equivalent to:

```yaml
apiVersion: 1
prune: true

datasources:
  - name: Prometheus
    uid: prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: false
    jsonData:
      timeInterval: 30s
```

The dashboard provider must be equivalent to:

```yaml
apiVersion: 1

providers:
  - name: pingwatch
    orgId: 1
    folder: PingWatch
    type: file
    disableDeletion: false
    allowUiUpdates: true
    updateIntervalSeconds: 10
    options:
      path: /etc/grafana/dashboards
      foldersFromFilesStructure: false
```

The JSON dashboard must reference datasource UID `prometheus`, use browser
timezone, default to the last six hours, refresh every 30 seconds, and have a
minimum query interval of one minute for completed-minute panels. Give panels
stable numeric IDs so later revisions do not recreate panels.

### 20.2 Dashboard variables

Create chained, multi-value variables with an `All` option. Use regex matching
in panel selectors so both one and multiple values work:

| Variable | Source |
| --- | --- |
| `$group` | Label values of `group` from `pingwatch_targets` |
| `$hostname` | Label values of `hostname` from `pingwatch_initialized{group=~"$group"}` |
| `$target` | Label values of `target` from `pingwatch_initialized{group=~"$group",hostname=~"$hostname"}` |
| `$address` | Label values of `address` from `pingwatch_initialized{group=~"$group",hostname=~"$hostname",target=~"$target"}` |
| `$family` | Label values of `family` from `pingwatch_initialized` constrained by the preceding variables |

Sort values alphabetically. Set the `All` value to `.*`. Refresh variable
options when the dashboard loads and when its time range changes. Use this
selector consistently:

```promql
{
  group=~"$group",
  hostname=~"$hostname",
  target=~"$target",
  address=~"$address",
  family=~"$family"
}
```

Render it on one line in actual PromQL.

### 20.3 Required dashboard panels

The example dashboard must contain at least:

| Row/panel | Visualization | Query or behavior |
| --- | --- | --- |
| Exporter ready | Stat | `min(pingwatch_ready)`; green 1, red 0 or absent |
| Published window age | Stat | `time() - pingwatch_window_start_seconds`; green below 120s, yellow at 120s, red at 180s |
| Enabled targets | Stat | `sum(pingwatch_targets{group=~"$group"})` |
| Active endpoints | Stat | `sum(pingwatch_endpoints{group=~"$group",family=~"$family"})` |
| Unresolved targets | Stat | `sum(pingwatch_unresolved{group=~"$group"})`; green 0, red above 0 |
| Pending probes | Stat | `pingwatch_pending` |
| Packet loss by endpoint | Time series with bars | `pingwatch_loss_ratio` with the full variable selector |
| Affected endpoint count | Time series | `sum(pingwatch_loss_ratio<selector> > bool 0)` |
| Complete outage count | Time series | `sum(pingwatch_loss_ratio<selector> == bool 1)` |
| Probe outcomes | Stacked time series | `sum by (result) (pingwatch_probes<selector>)` |
| Missing probes | Time series with bars | `sum(pingwatch_probes{result="missing",...})` |
| Average RTT | Time series | `pingwatch_rtt_avg_seconds<selector> * 1000`, unit milliseconds |
| Current endpoint state | Table | `pingwatch_initialized<selector>` and `pingwatch_target_up<selector>` as instant queries |
| Scheduler lag p99 | Time series | `histogram_quantile(0.99, sum by (le) (rate(pingwatch_sched_lag_seconds_bucket[5m])))` |
| Scheduler misses | Time series | `sum by (reason) (rate(pingwatch_sched_missed_total[5m]))` |
| Send errors | Time series | `sum by (family, reason) (rate(pingwatch_send_errors_total[5m]))` |
| DNS results | Time series | `sum by (result) (rate(pingwatch_dns_total[5m]))` |
| Socket health | State timeline or table | `pingwatch_socket_up` |
| Reload status | Stat/table | `pingwatch_reload_ok`, `pingwatch_config_generation`, and reload age |
| Clock jumps | Time series | `increase(pingwatch_clock_jumps_total[1h])` |

Replace `<selector>` with the full label selector, not literal text. For
`pingwatch_probes`, merge `result="missing"` into that selector without
duplicating braces.

For the packet-loss panel:

- use unit `percentunit` because values are 0 through 1;
- set minimum 0 and maximum 1;
- draw bars aligned to one-minute timestamps;
- do not connect nulls;
- use threshold base green, `0.000000000001` yellow, and `0.05` red so exactly
  zero remains green and any representable positive loss becomes yellow;
- use legend
  `{{group}} / {{hostname}} / {{target}} / {{address}} / {{family}}`;
- show tooltip values sorted descending.

For the current endpoint table, hide endpoints where
`pingwatch_initialized == 0` from an "up/down" summary or show them explicitly
as `Initializing`; never interpret them as down. Add value mappings:

```text
initialized=0 -> Initializing
initialized=1 and target_up=1 -> Up
initialized=1 and target_up=0 -> Down
```

Validate the committed JSON by starting the pinned Grafana image and checking
`GET /api/dashboards/uid/pingwatch-overview`. Do not hand-edit generated
dashboard JSON without also testing provisioning on a clean Grafana data
volume.

## 21. systemd deployment

Provide a hardened `pingwatch-exporter.service` with:

- a dedicated `pingwatch` user and group;
- `ExecStartPre` using config and socket checks, but not `--config.resolve`;
- `ExecStart` with explicit config and log flags;
- `ExecReload` sending `SIGHUP`;
- `Restart=on-failure` and `RestartSec=5s`;
- graceful `SIGTERM` and bounded start/stop timeouts;
- `AmbientCapabilities=CAP_NET_RAW` and
  `CapabilityBoundingSet=CAP_NET_RAW` where needed;
- `NoNewPrivileges=true`;
- appropriate `ProtectSystem`, `ProtectHome`, `PrivateTmp`,
  `PrivateDevices`, kernel protection, personality locking,
  `MemoryDenyWriteExecute`, realtime/SUID/SGID restrictions, syscall
  architecture filtering, and address-family restrictions.

Grant read access only to the configuration and target file paths. Do not make
the service writable beyond a concrete runtime need.

## 22. Docker Compose verification environment

Docker Compose is a functional verification environment, not the production
deployment recommendation and not the 5,000-endpoint/24-hour performance
acceptance environment. Support it on Linux Docker Engine. Docker Desktop runs
inside a Linux VM and is useful for UI/API smoke tests, but its ICMP timing and
network path must not be used for performance claims.

Commit a root-level `docker-compose.yml`, a production-capable multi-stage
`Dockerfile`, and the provisioning files referenced below. Pin Prometheus and
Grafana to concrete stable image versions selected when implementing the file;
do not commit `latest`, floating major tags, or unresolved placeholders.

The `Dockerfile` must:

- use a pinned Go builder compatible with `go.mod`;
- download modules before copying frequently changed source where practical;
- build with `CGO_ENABLED=0`, `-trimpath`, and release `-ldflags` for version,
  revision, and build time;
- copy only the static `pingwatch_exporter` binary into a `scratch` final
  image;
- default to numeric non-root user/group `65532:65532`;
- expose port 9427 and use an exec-form `ENTRYPOINT`;
- contain no shell, package manager, compiler, or configuration file in the
  final image.

The Compose verification service deliberately overrides that image user to
root while retaining only `NET_RAW`, as explained below.

The committed `docker-compose.yml` must be functionally equivalent to this
template after replacing the two image placeholders with pinned versions:

```yaml
name: pingwatch-dev

services:
  pingwatch-exporter:
    build:
      context: .
      dockerfile: Dockerfile
    image: pingwatch_exporter:dev
    command:
      - --config.file=/etc/pingwatch/pingwatch.yaml
      - --log.level=info
      - --log.format=json
    user: "0:0"
    cap_drop:
      - ALL
    cap_add:
      - NET_RAW
    security_opt:
      - no-new-privileges:true
    read_only: true
    tmpfs:
      - /tmp:size=16m,mode=1777
    volumes:
      - ./examples/docker/pingwatch.yaml:/etc/pingwatch/pingwatch.yaml:ro
      - ./examples/docker/targets:/etc/pingwatch/targets:ro
    ports:
      - "9427:9427"
    restart: unless-stopped
    networks:
      - monitoring
    logging:
      options:
        max-size: "10m"
        max-file: "3"

  prometheus:
    image: prom/prometheus:<PINNED_PROMETHEUS_VERSION>
    command:
      - --config.file=/etc/prometheus/prometheus.yml
      - --storage.tsdb.path=/prometheus
      - --storage.tsdb.retention.time=7d
    volumes:
      - ./examples/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - ./examples/prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro
      - prometheus-data:/prometheus
    ports:
      - "9090:9090"
    depends_on:
      - pingwatch-exporter
    restart: unless-stopped
    networks:
      - monitoring

  grafana:
    image: grafana/grafana:<PINNED_GRAFANA_VERSION>
    environment:
      GF_SECURITY_ADMIN_USER: "${GRAFANA_ADMIN_USER:-admin}"
      GF_SECURITY_ADMIN_PASSWORD: "${GRAFANA_ADMIN_PASSWORD:-admin}"
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - ./examples/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./examples/grafana/dashboards:/etc/grafana/dashboards:ro
      - grafana-data:/var/lib/grafana
    ports:
      - "3000:3000"
    depends_on:
      - prometheus
    restart: unless-stopped
    networks:
      - monitoring

networks:
  monitoring:
    driver: bridge

volumes:
  prometheus-data:
  grafana-data:
```

Short-form `depends_on` controls startup order only. It does not imply service
readiness. This is acceptable because PingWatch tolerates initially unresolved
Docker service names, Prometheus retries scrapes, and Grafana retries datasource
connections. The smoke-test script below must perform bounded readiness retries.

`user: "0:0"` is allowed only in this verification Compose file to make
capability behavior predictable across supported Linux Docker Engine versions.
Keep all other capabilities dropped, add only `NET_RAW`, retain
`no-new-privileges`, and never use `privileged: true` or `NET_ADMIN`.
Production systemd deployment continues to use the dedicated non-root user.

The standard Compose example is IPv4-only:

```yaml
icmp:
  ipv6_enabled: false
```

It probes Docker-network service names from
`examples/docker/targets/smoke.csv`, for example:

```csv
enabled,hostname,target,role
true,prometheus,prometheus,smoke
true,grafana,grafana,smoke
```

The Compose-specific PingWatch configuration must use automatic source
selection and reference `targets/smoke.csv` relative to its own directory.
Do not configure a host interface name such as `ens192`, because interface and
source validation occur inside the container network namespace.

Do not enable IPv6 in the default Compose file. IPv6 verification requires a
separate documented override, an IPv6-enabled Docker daemon/network, and an
environment check; lack of host/Docker IPv6 must not make the default smoke
test fail. Do not use `network_mode: host` in the standard example.

The Prometheus file mounted by Compose must:

- load `/etc/prometheus/alerts.yml`;
- scrape `pingwatch-exporter:9427` every 30 seconds;
- set `scrape_timeout: 10s`;
- set `honor_timestamps: true`;
- set `track_timestamps_staleness: true`.

The Grafana datasource must use `http://prometheus:9090`, never
`http://localhost:9090`, because Grafana runs in a separate container.
Document that the default `admin` password is for local verification only and
can be overridden with `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD`.

Provide these verification commands in the README and Makefile:

```text
docker compose config
docker compose build
docker compose up -d
./scripts/compose-smoke.sh
curl -fsS http://localhost:9427/healthz
curl -fsS http://localhost:9427/readyz
curl -fsS http://localhost:9090/-/ready
curl -fsS http://localhost:3000/api/health
curl -fsS http://localhost:9090/api/v1/targets
curl -fsS --get --data-urlencode 'query=pingwatch_ready' \
  http://localhost:9090/api/v1/query
curl -fsS -u "${GRAFANA_ADMIN_USER:-admin}:${GRAFANA_ADMIN_PASSWORD:-admin}" \
  http://localhost:3000/api/datasources/uid/prometheus/health
curl -fsS -u "${GRAFANA_ADMIN_USER:-admin}:${GRAFANA_ADMIN_PASSWORD:-admin}" \
  http://localhost:3000/api/dashboards/uid/pingwatch-overview
docker compose down
```

`scripts/compose-smoke.sh` must retry each readiness/API assertion for up to
120 seconds with a short bounded interval, print the failing component, and
exit non-zero on timeout. Do not use a fixed sleep as the only readiness
mechanism.

Do not use `docker compose down -v` in the ordinary stop target because it
deletes Prometheus and Grafana data. Provide a separately named
`compose-clean` target for intentional volume deletion.

The smoke test passes only when:

- all three containers are running;
- `/healthz` and `/readyz` return 200;
- Prometheus reports the `pingwatch` target as up;
- `pingwatch_ready` and `pingwatch_ipv6_enabled` are queryable;
- after the first full finalized minute, `pingwatch_window_start_seconds` is
  queryable;
- Grafana reports a healthy Prometheus datasource;
- dashboard UID `pingwatch-overview` is provisioned;
- the dashboard JSON contains no unresolved datasource placeholder.

## 23. Tests and acceptance criteria

Write unit tests for:

- YAML strict decoding and every validation rule;
- CSV BOM/comments/quoting/CRLF/headers/disabled rows/custom labels;
- label merge and CSV-over-YAML precedence;
- FQDN/IP normalization and duplicates;
- startup with partially unresolved FQDNs, DNS stale expiry, and recovery;
- phase stability and distribution;
- send-lag and queue-full missing outcomes;
- `ScheduledAt` attribution for pre-send missing outcomes and `SentAt`
  attribution for success/timeout;
- canceled probes on shutdown, reload, and DNS removal;
- fatal receive/tracker queue saturation without false timeout publication;
- tracker reply/timeout races and late/foreign/malformed packets;
- duplicate Replies, ICMP errors, and exact version 1 payload encoding;
- probe ID and sequence wrap behavior;
- minute boundaries, dynamic FinalizeAt, unfinished-count barriers, delayed
  timeout attribution, and omission rules;
- zero-valid-probe loss omission and zero-success RTT omission;
- all-zero result-series emission and window advancement with zero endpoints;
- startup/reload/new-address partial-minute suppression;
- forward/backward clock jumps;
- transactional reload;
- state reuse for semantically unchanged endpoints and immutable labels for
  pending probes across reload;
- config-versus-runtime generation semantics and serialized DNS/reload commits;
- exact configuration ranges, path resolution, source/interface validation,
  and CLI exit codes;
- graceful shutdown with pending probes;
- explicit timestamps on minute metrics and scrape timestamps elsewhere.

Use integration tests for IPv4 and IPv6 datagram ICMP where the test
environment permits it. Tests requiring privileges or IPv6 must skip with a
clear reason, not silently pass.

Run race detection on concurrency-sensitive packages. Add fuzz tests for the
ICMP payload decoder and CSV/config parsing where useful.

The release acceptance test is:

- 5,000 endpoints;
- one-second interval;
- 24-hour continuous run;
- IPv4-only, IPv6-only when enabled, and mixed-family scenarios;
- 100% success and 100% timeout scenarios;
- zero scheduler-induced missing probes under a healthy test environment;
- scheduler timing error p99 at or below 50ms;
- stable goroutine count and memory usage after warm-up;
- no panic, deadlock, or unexpected process exit;
- `/metrics` normally served in less than one second.

Record CPU, RSS, heap, goroutine count, GC behavior, send lag, queue depth,
pending probes, scrape latency, and result counts during the performance run.
The default `max_endpoints: 10000` is a protective configuration ceiling, not a
claim that the initial release has passed the 24-hour acceptance test at 10,000
endpoints.

## 24. Repository deliverables

The initial repository should include:

```text
README.md
AGENTS.md
LICENSE
go.mod
go.sum
Makefile
Dockerfile
docker-compose.yml
.dockerignore
cmd/
internal/
scripts/compose-smoke.sh
examples/pingwatch.yaml
examples/targets/core-routers.csv
examples/docker/pingwatch.yaml
examples/docker/targets/smoke.csv
examples/prometheus/prometheus.yml
examples/prometheus/alerts.yml
examples/grafana/provisioning/datasources/prometheus.yml
examples/grafana/provisioning/dashboards/pingwatch.yml
examples/grafana/dashboards/pingwatch-overview.json
examples/systemd/pingwatch-exporter.service
```

Provide common developer targets such as format, lint/vet, unit test, race
test, build, config check, and performance test. Keep generated artifacts out
of source control unless they are intentional release assets.

## 25. Implementation discipline for Codex

Before changing code:

1. Read this file, the current configuration examples, and relevant tests.
2. Inspect the working tree and preserve unrelated user changes.
3. State any design assumption that is not already resolved here.

While changing code:

- Prefer the standard library unless a listed dependency or a compelling,
  documented need exists.
- Keep hot paths allocation-conscious but choose correctness and observability
  before premature micro-optimization.
- Use bounded queues and bounded label values everywhere.
- Pass `context.Context` through lifecycle boundaries.
- Make ownership of channels, sockets, timers, and goroutines explicit.
- Avoid global mutable state.
- Do not hide errors or silently fall back to a different address family,
  socket mode, source address, or configuration.
- Add or update tests with each behavior change.
- Keep public metric names and labels backward compatible once released.

Before declaring work complete:

1. Run formatting.
2. Run unit tests and relevant integration tests.
3. Run `go test -race` on changed concurrency-sensitive packages.
4. Run `go vet` and the repository linter if configured.
5. Run the built-in config checker against all examples.
6. Verify `/metrics`, `/healthz`, and `/readyz` behavior.
7. Report commands run, results, and any skipped privileged tests.

Do not claim the 5,000-endpoint/24-hour acceptance criterion has passed unless
that full test was actually run.

## 26. Explicitly deferred scope

Do not add these to the initial release unless the user changes scope:

- non-Linux support;
- raw ICMP socket mode;
- VRFs or policy-routing table selection;
- network namespace support;
- IPv6 link-local scope/interface-zone probing;
- second-level incident history;
- persistent minute buckets across restarts;
- per-packet event export or normal per-probe logging;
- a goroutine/ticker per endpoint;
- sliding-window loss metrics;
- unbounded dynamic Prometheus labels.
